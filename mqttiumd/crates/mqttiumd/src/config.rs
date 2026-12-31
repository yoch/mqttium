//! Strict native `mosquitto.conf` subset reader (ADR 0054).
//!
//! Satisfies CFG-001, CFG-002, CFG-006, and SEC-005:
//! - Every encountered directive receives an explicit classification
//!   (`Equivalent`, `Translated`, `RestartRequired`, or `Blocking`).
//! - Unknown or security-weakening directives are never silently ignored; any
//!   `Blocking` directive prevents startup before any socket or database is
//!   opened.
//! - File reads and `include_dir` traversal are strictly bounded.

mod access;
mod file;
mod limits;
mod listeners;
mod operation;
mod storage;
#[cfg(test)]
mod tests;

use access::{directive_acl, directive_auth, directive_clientid, directive_plugin, resolve_auth};
#[cfg(test)]
use file::{COMMENT_ALLOWED, SECURITY_RULES};
use file::{Line, parse_file};
use limits::{directive_bounded, directive_limits};
use listeners::{
    ListenerAcc, directive_listener, directive_websocket, resolve_connections, resolve_listeners,
    resolve_security,
};
pub use listeners::{names_no_listener, on_ports};
use operation::{directive_native, directive_ops, directive_without_setting, resolve_warnings};
use std::collections::BTreeSet;
use std::fs;
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
pub use storage::{StoreFileModes, tighten_store_files};
use storage::{directive_storage, readable_by_others, resolve_storage};

use serde_json::{Value, json};

use crate::capacities::Capacities;
use crate::codec::{ANNOUNCED_PACKET_BYTES, Versions};
use crate::events::Level;
use crate::events::sink::{FACILITY_DAEMON, FACILITY_LOCAL0, Target};
use crate::security::{
    BindTo, DEFAULT_AUTO_ID_PREFIX, Family, ListenerTransport, ParsedListener, SecurityScope,
    TlsFiles, TlsFloor, WebSocket,
};
use crate::settings::Settings;
use crate::stored_memory::{SizeSetting, StorageMode};

/// Per-directive compatibility classification (CFG-001).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DirectiveStatus {
    /// Identical semantics in `mqttiumd`.
    Equivalent,
    /// Supported with explicitly documented semantic or cost differences.
    Translated,
    /// Recognized option whose change requires restarting the broker.
    RestartRequired,
    /// Unsupported, ambiguous, unknown, or security-weakening: blocks startup.
    Blocking,
}

impl DirectiveStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Equivalent => "equivalent",
            Self::Translated => "translated",
            Self::RestartRequired => "restart_required",
            Self::Blocking => "blocking",
        }
    }
}

/// Decision recorded for one directive in a configuration file.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DirectiveReport {
    pub file: PathBuf,
    pub line: usize,
    pub directive: String,
    pub status: DirectiveStatus,
    pub reason: String,
}

/// Complete static analysis of a configuration file (and its `include_dir`s).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ConfigReport {
    pub ok: bool,
    pub reports: Vec<DirectiveReport>,
    pub errors: Vec<String>,
    /// What a launch with this file alone still lacks, as the options of
    /// the command line that give it. A valid file can leave the event
    /// journal or the database to the command line.
    pub launch_requires: Vec<&'static str>,
    /// What a start with this file reports without refusing: a Mosquitto
    /// database found and not read, a credentials file others can read.
    pub warnings: Vec<String>,
}

impl ConfigReport {
    /// Why a start or a reload does not take the file, in the words of both:
    /// `FILE:LINE: `DIRECTIVE`: REASON` of each refused directive, then the
    /// errors of the file as a whole.
    #[must_use]
    pub fn refusals(self) -> Vec<String> {
        let blocking = |r: &DirectiveReport| r.status == DirectiveStatus::Blocking;
        let directives = self.reports.into_iter().filter(blocking).map(|r| {
            let (file, line) = (r.file.display(), r.line);
            format!("{file}:{line}: `{}`: {}", r.directive, r.reason)
        });
        directives.chain(self.errors).collect()
    }

    /// Adds what the start would refuse and warn of in the files of the TLS
    /// listeners of `parsed`, which it loads as the start does. A reload does
    /// not ask: a pair that cannot be taken leaves the rest of the file valid.
    pub fn try_certificates(&mut self, parsed: &ParsedConfig) {
        let (refusals, warnings) =
            crate::security::try_listeners(&parsed.listeners, &parsed.settings);
        self.ok &= refusals.is_empty();
        self.errors.extend(refusals);
        self.warnings.extend(warnings);
    }

    #[must_use]
    pub fn to_json(&self) -> Value {
        let directives: Vec<Value> = self
            .reports
            .iter()
            .map(|r| {
                json!({
                    "file": r.file.display().to_string(),
                    "line": r.line,
                    "directive": r.directive,
                    "status": r.status.as_str(),
                    "reason": r.reason,
                })
            })
            .collect();
        json!({
            "ok": self.ok,
            "directives": directives,
            "errors": self.errors,
            "launch_requires": self.launch_requires,
            "warnings": self.warnings,
        })
    }
}

/// Validated configuration, ready to be run.
#[derive(Clone)]
pub struct ParsedConfig {
    pub db: Option<PathBuf>,
    pub require_existing_db: bool,
    pub storage_mode: StorageMode,
    /// The file chose the store by its `persistence` line alone, or not at
    /// all (no `mqttiumd_storage_mode`, `mqttiumd_db` or
    /// `mqttiumd_existing_db`). A store the command line names (`--db`,
    /// `--existing-db`) is then the durable one and takes precedence, as
    /// without a file, whatever `persistence` says.
    pub storage_by_persistence: bool,
    pub events: Option<PathBuf>,
    /// The journal's outputs besides its file (`log_dest stdout|stderr|syslog`).
    pub sinks: Vec<Target>,
    pub event_level: Level,
    /// The most connections of all the listeners, no more than the sessions;
    /// `None`: as many as sessions.
    pub connections: Option<usize>,
    /// `user`: the account the broker drops to when started as root.
    pub user: Option<String>,
    pub io_threads: Option<usize>,
    pub settings: Settings,
    /// The listeners, in the order of the file, each with its effective
    /// security scope.
    pub listeners: Vec<ParsedListener>,
    pub reports: Vec<DirectiveReport>,
    /// The authentication settings of each listener, by listener index.
    pub auth: Vec<crate::auth::gate::ListenerAuth>,
}

impl ParsedConfig {
    /// Disk storage or snapshotting needs a database path.
    pub(crate) fn needs_db(&self) -> bool {
        self.storage_mode.on_disk() || self.require_existing_db
    }

    /// The options a launch must still be given, because this file names
    /// neither the path they give. The start refuses without them.
    #[must_use]
    pub fn launch_requires(&self) -> Vec<&'static str> {
        let mut missing = Vec::new();
        if self.needs_db() && self.db.is_none() {
            missing.push("--db");
        }
        missing
    }

    /// The journal file: the one named, or one beside the store
    /// (`<db>` with the extension `events.jsonl`) unless `log_dest none`.
    /// Neither: the journal goes to its sinks, standard error by default.
    #[must_use]
    pub fn journal_file(&self) -> Option<PathBuf> {
        self.events.clone().or_else(|| {
            (self.needs_db() && !self.settings.log_dest_none)
                .then(|| self.db.as_ref().map(|db| db.with_extension("events.jsonl")))
                .flatten()
        })
    }
}

#[derive(Default)]
struct Accumulator {
    /// The default listener, then one per `listener` line.
    listeners: Vec<ListenerAcc>,
    /// The listener that the lines read now are about: the last one that
    /// this file names, by `listener`, or by `port` or `bind_address` (the
    /// default one). Each file begins without one, and an included file
    /// leaves that of the file which includes it.
    current: Option<usize>,
    /// The last `plugin` line of this file while it waits for its file: its
    /// report, the directive that its option is read as, and the listener it
    /// stands under (`security_listener`).
    plugin: Option<(usize, &'static str, Option<usize>)>,
    /// The password and access files that a plugin gave, with their listener.
    plugin_files: Vec<(Option<usize>, &'static str)>,
    /// `user`: the account root drops to.
    user: Option<String>,
    /// `per_listener_settings`: the security settings belong to the
    /// listener they follow, not to the broker.
    per_listener_settings: bool,
    /// Whether a security setting was read: `per_listener_settings true`
    /// must precede them, or their scope would change after they were read.
    security_set: bool,
    /// The broker's security settings, in force with
    /// `per_listener_settings false`.
    security: SecurityScope,
    persistence: Option<bool>,
    persistence_location: Option<PathBuf>,
    persistence_file: Option<String>,
    autosave_interval: Option<u64>,
    explicit_db: Option<PathBuf>,
    require_existing_db: bool,
    explicit_storage_mode: Option<String>,
    explicit_snapshot_interval: Option<u64>,
    events: Option<PathBuf>,
    sinks: Vec<Target>,
    log_facility: Option<u8>,
    settings: Settings,
    warnings: Vec<String>,
    event_level: Option<Level>,
    io_threads: Option<usize>,
    /// `packet_buffer_size`, or its other name `websockets_headers_size`: its
    /// value and its line.
    request_bytes: Option<(usize, String)>,
    reports: Vec<DirectiveReport>,
    /// Each `allow_anonymous false` and `listener_allow_anonymous false`
    /// line: its report, and the listener it is about (`None`: the broker's
    /// scope, for the listeners without a line of their own). Its reason
    /// says who can connect once the listeners are resolved
    /// (`resolve_listeners`).
    anonymous_off: Vec<(usize, Option<usize>)>,
    errors: Vec<String>,
    total_lines: usize,
    included_files: usize,
    seen_files: BTreeSet<PathBuf>,
}

impl Accumulator {
    /// The default listener (created first).
    fn default_listener(&mut self) -> &mut ListenerAcc {
        if self.listeners.is_empty() {
            self.listeners.push(ListenerAcc::default());
        }
        &mut self.listeners[0]
    }

    /// The listener the directives read now apply to: the current one, or
    /// the default listener where the file has named none.
    fn listener(&mut self) -> &mut ListenerAcc {
        self.default_listener();
        &mut self.listeners[self.current.unwrap_or(0)]
    }

    /// The listener whose security scope the directives read now apply to:
    /// none with `per_listener_settings false`, where it is the broker's.
    fn security_listener(&self) -> Option<usize> {
        self.per_listener_settings
            .then(|| self.current.unwrap_or(0))
    }

    /// The security scope the directives read now apply to: the current
    /// listener's with `per_listener_settings true`, the broker's
    /// otherwise.
    fn scope(&mut self) -> &mut SecurityScope {
        self.security_set = true;
        if self.per_listener_settings {
            &mut self.listener().security
        } else {
            &mut self.security
        }
    }

    /// The security settings in force on the listener `index`. Its own
    /// `listener_allow_anonymous` goes before the `allow_anonymous` that
    /// covers it.
    fn effective_scope(&self, index: usize) -> SecurityScope {
        let Some(listener) = self.listeners.get(index) else {
            return self.security.clone();
        };
        let mut scope = if self.per_listener_settings {
            listener.security.clone()
        } else {
            self.security.clone()
        };
        if let Some(own) = listener.allow_anonymous {
            scope.allow_anonymous = Some(own && !self.contradicts_itself(listener));
        }
        scope
    }

    /// With `per_listener_settings true`, `allow_anonymous` and
    /// `listener_allow_anonymous` are two names of one setting: whether
    /// `listener` has both, one true and the other false. Mosquitto keeps the
    /// last one; here the start is refused (`resolve_listeners`).
    fn contradicts_itself(&self, listener: &ListenerAcc) -> bool {
        self.per_listener_settings
            && matches!(
                (listener.allow_anonymous, listener.security.allow_anonymous),
                (Some(own), Some(other)) if own != other
            )
    }

    fn record(&mut self, line: &Line<'_>, status: DirectiveStatus, reason: impl Into<String>) {
        self.reports.push(DirectiveReport {
            file: line.path.to_path_buf(),
            line: line.line_no,
            directive: line.directive.to_owned(),
            status,
            reason: reason.into(),
        });
    }

    /// `line` does here what it does in Mosquitto.
    fn same(&mut self, line: &Line<'_>, reason: impl Into<String>) {
        self.record(line, DirectiveStatus::Equivalent, reason);
    }

    /// `line` is served by something of this broker that is close to it.
    fn translated(&mut self, line: &Line<'_>, reason: impl Into<String>) {
        self.record(line, DirectiveStatus::Translated, reason);
    }

    /// `line` refuses the start.
    fn refused(&mut self, line: &Line<'_>, reason: impl Into<String>) {
        self.record(line, DirectiveStatus::Blocking, reason);
    }

    /// The value of a `line` that says yes or no: another refuses the start.
    fn yes_or_no(&mut self, line: &Line<'_>) -> Option<bool> {
        let value = parse_bool(line.rest);
        if value.is_none() {
            let why = format!("{} expects `true` or `false`", line.directive);
            self.refused(line, why);
        }
        value
    }

    /// The value of a `line` that bounds memory: another refuses the start.
    fn size(&mut self, line: &Line<'_>) -> Option<SizeSetting> {
        let value = SizeSetting::parse(line.rest);
        if value.is_none() {
            let why = format!("{} expects {}", line.directive, SizeSetting::EXPECTED);
            self.refused(line, why);
        }
        value
    }

    /// A `log_type` line that asks for no more than the `ops` level.
    fn at_least_ops(&mut self) {
        self.event_level.get_or_insert(Level::Ops);
        self.settings.log_type_none = false;
    }

    /// `line` is accepted and changes nothing here, though it asks for
    /// something: `why` is in the report, and said at the start.
    fn without_effect(&mut self, line: &Line<'_>, why: &str) {
        self.warnings
            .push(format!("{} {}: {why}", line.directive, line.rest));
        self.translated(line, why);
    }

    fn has_blocking(&self) -> bool {
        !self.errors.is_empty()
            || self
                .reports
                .iter()
                .any(|r| r.status == DirectiveStatus::Blocking)
    }
}

/// `true` or `false`, or `1` or `0`, as Mosquitto reads them.
fn parse_bool(raw: &str) -> Option<bool> {
    match raw {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

pub fn check_file(path: &Path) -> Result<(ConfigReport, Option<ParsedConfig>), String> {
    let mut acc = Accumulator::default();
    if let Err(err) = parse_file(&mut acc, path, 0) {
        acc.errors.push(err);
    }
    Ok(resolve(acc))
}

/// The configuration of a broker without a file: that of an empty one, as
/// for Mosquitto. Anonymous clients of this machine on port 1883, the store
/// in memory, the journal on standard error.
#[must_use]
pub fn without_a_file() -> Option<ParsedConfig> {
    resolve(Accumulator::default()).1
}

/// The configuration that the lines read say.
fn resolve(mut acc: Accumulator) -> (ConfigReport, Option<ParsedConfig>) {
    let listeners = resolve_listeners(&mut acc);
    resolve_security(&mut acc, &listeners);
    let storage_by_persistence = acc.explicit_storage_mode.is_none()
        && acc.explicit_db.is_none()
        && !acc.require_existing_db;
    let (storage_mode, db) = resolve_storage(&mut acc);
    let any_tls = listeners
        .iter()
        .any(|listener| !matches!(listener.transport, ListenerTransport::Plain));
    let connections = resolve_connections(&mut acc, any_tls, &listeners);
    let auth = resolve_auth(&mut acc, &listeners);
    resolve_warnings(&mut acc, &listeners);
    if let Some(refusal) = acc.settings.events_queue_refusal() {
        acc.errors.push(refusal);
    }
    acc.settings.startup_warnings = crate::settings::StartupWarnings(acc.warnings.clone());

    if let Some(facility) = acc.log_facility {
        for sink in &mut acc.sinks {
            if let Target::Syslog { facility: f, .. } = sink {
                *f = facility;
            }
        }
    }
    let ok = !acc.has_blocking();
    let mut report = ConfigReport {
        ok,
        reports: acc.reports.clone(),
        errors: acc.errors.clone(),
        launch_requires: Vec::new(),
        warnings: acc.warnings.clone(),
    };
    let parsed = if ok {
        let default_level = if cfg!(feature = "test-hooks") {
            Level::Audit
        } else {
            Level::Ops
        };
        Some(ParsedConfig {
            db,
            require_existing_db: acc.require_existing_db,
            storage_mode,
            storage_by_persistence,
            events: acc.events,
            sinks: acc.sinks,
            event_level: acc.event_level.unwrap_or(default_level),
            connections,
            user: acc.user,
            io_threads: acc.io_threads,
            settings: acc.settings,
            listeners,
            reports: acc.reports,
            auth,
        })
    } else {
        None
    };
    if let Some(parsed) = &parsed {
        report.launch_requires = parsed.launch_requires();
    }
    (report, parsed)
}
