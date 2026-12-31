//! Strict native `mosquitto.conf` subset reader (ADR 0054).
//!
//! Satisfies CFG-001, CFG-002, CFG-006, and SEC-005:
//! - Every encountered directive receives an explicit classification
//!   (`Equivalent`, `Translated`, `RestartRequired`, or `Blocking`).
//! - Unknown or security-weakening directives are never silently ignored; any
//!   `Blocking` directive prevents startup before any socket or database is
//!   opened.
//! - File reads and `include_dir` traversal are strictly bounded.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fs;
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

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

/// The largest payload this version carries (a fixed limit).
const MAX_PAYLOAD_BYTES: u32 = mqttiumd_wire::MAX_PAYLOAD as u32;
/// Maximum size of a single configuration file (256 KiB).
pub const MAX_CONFIG_FILE_BYTES: usize = 256 * 1024;
/// Maximum total directives/lines parsed across the main file and includes.
pub const MAX_CONFIG_LINES: usize = 4_096;
/// The directives that set a `SecurityScope`: that of the listener they
/// follow with `per_listener_settings true`.
const SECURITY_RULES: [&str; 9] = [
    "allow_anonymous",
    "password_file",
    "plugin",
    "plugin_opt_password_file",
    "acl_file",
    "plugin_opt_acl_file",
    "allow_zero_length_clientid",
    "auto_id_prefix",
    "listener_auto_id_prefix",
];

/// Maximum number of files loaded via `include_dir`.
pub const MAX_INCLUDED_FILES: usize = 64;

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

/// Whether the file that gives `listeners` names none: it serves the loopback
/// addresses, and `-p` chooses the ports.
#[must_use]
pub fn names_no_listener(listeners: &[ParsedListener]) -> bool {
    listeners.iter().all(|l| l.bind == BindTo::Loopback)
}

/// `-p PORT`, as Mosquitto reads it: the ports of a broker whose file names
/// no listener, on the loopback addresses, instead of 1883.
pub fn on_ports(
    listeners: &mut Vec<ParsedListener>,
    auth: &mut Vec<crate::auth::gate::ListenerAuth>,
    ports: &[u16],
) {
    listeners.truncate(1);
    let Some(one) = listeners.pop() else { return };
    listeners.extend(ports.iter().map(|&port| ParsedListener {
        port,
        bind: BindTo::Loopback,
        ..one.clone()
    }));
    if let Some(scope) = auth.first().cloned() {
        auth.resize(ports.len(), scope);
    }
}

/// The bytes of such a request without `packet_buffer_size`, as in Mosquitto.
const REQUEST_BYTES: usize = 4_096;

/// The longest `auto_id_prefix`: an assigned ClientID (the prefix and 36
/// characters) stays within the stored ClientID bound.
pub const MAX_AUTO_ID_PREFIX: usize = 64;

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

/// What the directives of one listener set. The first is Mosquitto's
/// default listener: `port`, `bind_address` and what precedes the first
/// `listener` line.
#[derive(Default)]
struct ListenerAcc {
    /// Where the `listener` line is, for the messages.
    origin: String,
    port: Option<u16>,
    bind: Option<BindTo>,
    /// `socket_domain`.
    family: Option<Family>,
    certfile: Option<PathBuf>,
    keyfile: Option<PathBuf>,
    cafile: Option<PathBuf>,
    require_certificate: Option<bool>,
    identities: Option<PathBuf>,
    /// The `crlfile` and `capath` lines, which only serve to check client
    /// certificates.
    client_ca_lines: Vec<&'static str>,
    /// The floor, and the index of its report (restated when the
    /// listener turns out to require client certificates).
    tls_version: Option<(TlsFloor, usize)>,
    /// Each `use_identity_as_username` and `use_subject_as_username` line,
    /// in order: its value and the index of its report.
    identity: Vec<(IdentityOption, bool, usize)>,
    /// This listener's security settings, in force with
    /// `per_listener_settings true`.
    security: SecurityScope,
    /// `listener_allow_anonymous` of this listener, whatever
    /// `per_listener_settings` says.
    allow_anonymous: Option<bool>,
    /// `accept_protocol_versions` of this listener.
    versions: Versions,
    /// `max_connections` of this listener (a listener setting in
    /// Mosquitto, whatever `per_listener_settings` says).
    max_connections: Option<usize>,
    /// `protocol websockets`.
    websocket: bool,
    /// `protocol http_api`: the web page of Mosquitto's state, not opened here.
    page: bool,
    /// The reports of its `listener` and `http_dir` lines, restated for a page.
    page_lines: Vec<usize>,
    /// Each `websockets_origin` line, and the index of its report.
    origins: Vec<(String, usize)>,
    /// `max_topic_alias` of this listener, of the same kind.
    max_topic_alias: Option<u16>,
}

/// Mosquitto's two options that name a client by its certificate:
/// `use_identity_as_username` (its Common Name) and
/// `use_subject_as_username` (its subject).
#[derive(Clone, Copy, PartialEq, Eq)]
enum IdentityOption {
    Identity,
    Subject,
}

impl IdentityOption {
    const fn name(self) -> &'static str {
        match self {
            Self::Identity => "use_identity_as_username",
            Self::Subject => "use_subject_as_username",
        }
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

fn is_plain_filename(name: &str) -> bool {
    if name.is_empty() || name.contains('/') || name.contains('\\') {
        return false;
    }
    let mut components = Path::new(name).components();
    matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none()
}

fn read_bounded_file(path: &Path) -> Result<String, String> {
    let meta = fs::symlink_metadata(path)
        .map_err(|e| format!("cannot stat config file {}: {e}", path.display()))?;
    if meta.file_type().is_symlink() {
        return Err(format!(
            "refusing symlink configuration file: {}",
            path.display()
        ));
    }
    if !meta.file_type().is_file() {
        return Err(format!(
            "configuration path is not a regular file: {}",
            path.display()
        ));
    }
    if meta.len() > MAX_CONFIG_FILE_BYTES as u64 {
        return Err(format!(
            "configuration file {} exceeds {} bytes",
            path.display(),
            MAX_CONFIG_FILE_BYTES
        ));
    }
    let bytes =
        fs::read(path).map_err(|e| format!("cannot read config file {}: {e}", path.display()))?;
    if bytes.len() > MAX_CONFIG_FILE_BYTES {
        return Err(format!(
            "configuration file {} exceeds {} bytes",
            path.display(),
            MAX_CONFIG_FILE_BYTES
        ));
    }
    String::from_utf8(bytes)
        .map_err(|_| format!("configuration file {} is not valid UTF-8", path.display()))
}

fn parse_file(acc: &mut Accumulator, path: &Path, depth: usize) -> Result<(), String> {
    let canonical_key = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if !acc.seen_files.insert(canonical_key) {
        return Err(format!(
            "duplicate or cyclic configuration file: {}",
            path.display()
        ));
    }
    let content = read_bounded_file(path)?;
    let base_dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    for (idx, raw_line) in content.lines().enumerate() {
        let line_no = idx + 1;
        acc.total_lines += 1;
        if acc.total_lines > MAX_CONFIG_LINES {
            return Err(format!(
                "configuration exceeds maximum line budget ({MAX_CONFIG_LINES})"
            ));
        }
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let directive = parts.next().unwrap_or("");
        let rest = without_comment(directive, parts.next().map(str::trim).unwrap_or(""));
        let line = Line {
            path,
            base_dir,
            line_no,
            directive,
            rest,
        };
        if rest.is_empty() {
            acc.refused(&line, "directive requires a value");
        } else if directive == "include_dir" {
            include(acc, &line, depth);
        } else {
            read_line(acc, &line);
        }
    }
    Ok(())
}

/// The files of the directory that an `include_dir` line names.
fn include(acc: &mut Accumulator, line: &Line<'_>, depth: usize) {
    if depth >= 1 {
        acc.refused(line, "nested include_dir exceeds maximum depth (1)");
        return;
    }
    let dir = line.file(line.rest);
    let meta = match fs::symlink_metadata(&dir) {
        Ok(m) => m,
        Err(e) => {
            acc.refused(
                line,
                format!("cannot access include_dir {}: {e}", dir.display()),
            );
            return;
        }
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        acc.refused(
            line,
            format!("include_dir {} must be a regular directory", dir.display()),
        );
        return;
    }
    let mut entries = Vec::new();
    let read_dir = match fs::read_dir(&dir) {
        Ok(rd) => rd,
        Err(e) => {
            acc.refused(
                line,
                format!("cannot read include_dir {}: {e}", dir.display()),
            );
            return;
        }
    };
    for entry in read_dir {
        let Ok(entry) = entry else {
            acc.refused(line, "error reading include_dir entry");
            continue;
        };
        let entry_path = entry.path();
        if entry_path.extension().and_then(|s| s.to_str()) == Some("conf") {
            entries.push(entry_path);
        }
    }
    entries.sort();
    if acc.included_files + entries.len() > MAX_INCLUDED_FILES {
        acc.refused(
            line,
            format!("include_dir exceeds max included files ({MAX_INCLUDED_FILES})"),
        );
        return;
    }
    acc.same(
        line,
        format!(
            "loading {} *.conf file(s) in lexicographical order",
            entries.len()
        ),
    );
    for entry_path in entries {
        acc.included_files += 1;
        let (current, plugin) = (acc.current.take(), acc.plugin.take());
        if let Err(err) = parse_file(acc, &entry_path, depth + 1) {
            acc.errors.push(err);
        }
        (acc.current, acc.plugin) = (current, plugin);
    }
}

fn read_line(acc: &mut Accumulator, line: &Line<'_>) {
    if acc.per_listener_settings
        && acc.current.is_none()
        && SECURITY_RULES.contains(&line.directive)
    {
        acc.refused(
            line,
            "with `per_listener_settings true`, this line requires a `listener`, \
             `port` or `bind_address` above it in the same file",
        );
        return;
    }
    let known = directive_listener(acc, line)
        || directive_websocket(acc, line)
        || directive_without_setting(acc, line)
        || directive_plugin(acc, line)
        || directive_auth(acc, line)
        || directive_acl(acc, line)
        || directive_clientid(acc, line)
        || directive_limits(acc, line)
        || directive_ops(acc, line)
        || directive_storage(acc, line)
        || directive_native(acc, line);
    // CFG-001: Every unknown directive MUST be refused, never silently ignored.
    if !known {
        acc.refused(
            line,
            format!(
                "CFG-001: unknown or unsupported directive `{}`",
                line.directive
            ),
        );
    }
}

/// The directives whose value Mosquitto reads word by word (`listener` two
/// words, the others one) and whose line it reads no further: files carry a
/// comment there. The value of any other directive is its whole line, in
/// which `#` is a character like another, as in a password or a path. One
/// missing here is refused with its comment, never read otherwise.
const COMMENT_ALLOWED: [&str; 49] = [
    "allow_anonymous",
    "allow_duplicate_messages",
    "allow_zero_length_clientid",
    "autosave_interval",
    "autosave_on_changes",
    "check_retain_source",
    "connection_messages",
    "disable_client_cert_date_checks",
    "enable_control_api",
    "global_max_clients",
    "global_max_connections",
    "listener",
    "listener_allow_anonymous",
    "log_dest",
    "log_facility",
    "log_timestamp",
    "log_type",
    "max_connections",
    "max_inflight_bytes",
    "max_inflight_messages",
    "max_keepalive",
    "max_packet_size",
    "max_qos",
    "max_queued_bytes",
    "max_queued_messages",
    "max_topic_alias",
    "max_topic_alias_broker",
    "memory_limit",
    "message_size_limit",
    "packet_buffer_size",
    "per_listener_settings",
    "persistence",
    "persistent_client_expiration",
    "port",
    "protocol",
    "proxy_protocol_v2_require_tls",
    "queue_qos0_messages",
    "require_certificate",
    "retain_available",
    "retained_persistence",
    "set_tcp_nodelay",
    "socket_domain",
    "sys_interval",
    "upgrade_outgoing_qos",
    "use_identity_as_username",
    "use_subject_as_username",
    "use_username_as_clientid",
    "websockets_headers_size",
    "websockets_log_level",
];

/// The value `rest` of `directive` without the comment that follows it, where
/// Mosquitto does not read it: a word that begins with `#`, after a space.
fn without_comment<'a>(directive: &str, rest: &'a str) -> &'a str {
    // The path of a journal is the rest of its line.
    let whole = directive == "log_dest" && rest.split(char::is_whitespace).next() == Some("file");
    match rest.find(" #") {
        Some(end) if !whole && COMMENT_ALLOWED.contains(&directive) => rest[..end].trim_end(),
        _ => rest,
    }
}

/// One directive line of a configuration file, as the family functions
/// read it.
#[derive(Clone, Copy)]
struct Line<'a> {
    path: &'a Path,
    base_dir: &'a Path,
    line_no: usize,
    directive: &'a str,
    rest: &'a str,
}

impl Line<'_> {
    /// The path `raw`, from the directory of the file where it is not whole.
    fn file(&self, raw: &str) -> PathBuf {
        self.base_dir.join(raw)
    }
}

/// What becomes of the value of a directive that asks for something else than
/// what the broker does.
enum Other {
    /// The line is accepted and changes nothing: the text says what the
    /// broker does.
    NoEffect(&'static str),
    /// It asks for what this version does not do.
    Refused(&'static str),
}

/// Boolean directives that no setting stands behind: the value that asks for
/// what the broker does, what that is, and what becomes of the other value.
const FIXED_BOOLEANS: [(&str, bool, &str, Other); 9] = [
    (
        "set_tcp_nodelay",
        true,
        "TCP_NODELAY is set on every connection",
        Other::NoEffect(
            "TCP_NODELAY is set on every connection all the same: a small packet leaves at once",
        ),
    ),
    (
        "queue_qos0_messages",
        false,
        "a QoS 0 message is not kept for a session without a connection",
        Other::Refused(
            "this version keeps no QoS 0 message for a session without a \
                 connection; set false or remove the line, and publish at QoS 1 what \
                 an absent client must receive",
        ),
    ),
    // `true` allows several copies and asks for none.
    (
        "allow_duplicate_messages",
        false,
        "a client gets one copy of a message, however many of its subscriptions match",
        Other::NoEffect(
            "a client gets one copy of a message all the same, however many of \
                 its subscriptions match, at the highest QoS granted",
        ),
    ),
    (
        "upgrade_outgoing_qos",
        false,
        "a message is sent at the lower of its QoS and the QoS of the subscription",
        Other::Refused(
            "this version sends a message at the lower of its QoS and the QoS \
                 of the subscription; set false or remove the line, and publish at \
                 the QoS that the subscribers must have",
        ),
    ),
    (
        "use_username_as_clientid",
        false,
        "a client is known by the ClientID that it sends",
        Other::Refused(
            "this version knows a client by the ClientID that it sends, not by \
                 its User Name; set false or remove the line",
        ),
    ),
    (
        "autosave_on_changes",
        false,
        "changes are not counted",
        Other::NoEffect(
            "changes are not counted: with `persistence true` each one is \
                 stored before it is acknowledged",
        ),
    ),
    (
        "disable_client_cert_date_checks",
        false,
        "the dates of a client certificate are checked",
        Other::Refused(
            "this version always checks the dates of a client certificate; set \
                 false or remove the line",
        ),
    ),
    (
        "enable_control_api",
        false,
        "there is no `$CONTROL` interface",
        Other::Refused("this version has no `$CONTROL` interface; set false or remove the line"),
    ),
    (
        "proxy_protocol_v2_require_tls",
        false,
        "no listener reads the PROXY protocol",
        Other::Refused(
            "this version does not read the PROXY protocol; set false or remove the line",
        ),
    ),
];

/// Directives of an ordinary file that no setting stands behind: the broker
/// does what the line asks for, or the line has no effect on it, and then the
/// start says so. One that asks for what this version does not do is refused.
/// Whether `directive` belongs to this family.
fn directive_without_setting(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    use DirectiveStatus::{Blocking, Equivalent};
    let Line {
        directive, rest, ..
    } = *line;
    if let Some((_, same, does, other)) = FIXED_BOOLEANS.iter().find(|row| row.0 == directive) {
        match (parse_bool(rest), other) {
            (Some(value), _) if value == *same => {
                acc.same(line, *does);
            }
            (Some(_), Other::NoEffect(why)) => acc.without_effect(line, why),
            (Some(value), Other::Refused(why)) => {
                acc.refused(line, format!("{directive} {value}: {why}"))
            }
            (None, _) => acc.refused(line, format!("{directive} expects `true` or `false`")),
        }
        return true;
    }
    match directive {
        // 0 is Mosquitto's default: no such bound.
        "max_inflight_bytes" | "memory_limit" => {
            let (status, reason) = match rest.parse::<u64>() {
                Ok(0) => (Equivalent, "no such bound"),
                Ok(_) if directive == "memory_limit" => (
                    Blocking,
                    "this version has no bound on its whole memory; set 0 or \
                         remove the line, and bound the connections and the messages \
                         (`max_connections`, `max_queued_messages`, \
                         `message_size_limit`)",
                ),
                Ok(_) => (
                    Blocking,
                    "this version bounds the messages being sent to a client by \
                         their number; set 0 or remove the line, and use \
                         `max_inflight_messages` and `message_size_limit`",
                ),
                Err(_) => (Blocking, "a number of bytes is expected"),
            };
            acc.record(line, status, reason);
        }
        "max_topic_alias_broker" => {
            let why = "the broker sends every topic whole, without an alias";
            match rest.parse::<u16>() {
                Ok(0) => {
                    acc.same(line, why);
                }
                Ok(_) => acc.without_effect(line, why),
                Err(_) => acc.refused(line, format!("{directive} expects 0..=65535")),
            }
        }
        "retry_interval" | "dhparamfile" => {
            acc.without_effect(line, "it has no effect, as in Mosquitto 2.1");
        }
        // They serve to check client certificates, which only one kind of
        // listener asks for: known once the file is read
        // (`resolve_transport`).
        "crlfile" | "capath" => {
            let name = if directive == "crlfile" {
                "crlfile"
            } else {
                "capath"
            };
            acc.listener().client_ca_lines.push(name);
            acc.translated(
                line,
                "it has no effect on a listener that asks for no client certificate",
            );
        }
        _ => return false,
    }
    true
}

/// Listener, transport security and process directives. Whether `directive` belongs to this family.
fn directive_listener(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        path,
        line_no,
        directive,
        rest,
        ..
    } = *line;
    match directive {
        "per_listener_settings" => match parse_bool(rest) {
            Some(true) if acc.security_set => acc.refused(
                line,
                "per_listener_settings true must precede every security setting \
                 (allow_anonymous, password_file, acl_file, plugin, \
                 allow_zero_length_clientid, auto_id_prefix)",
            ),
            Some(false) if acc.per_listener_settings => acc.refused(
                line,
                "per_listener_settings is `true` by an earlier line, and stays so \
                 in Mosquitto: keep one of the two lines",
            ),
            Some(value) => {
                acc.per_listener_settings = value;
                acc.same(
                    line,
                    if value {
                        "security settings apply to the listener they follow"
                    } else {
                        "security settings apply to every listener"
                    },
                );
            }
            None => acc.refused(line, "per_listener_settings expects `true` or `false`"),
        },
        "listener" => {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() > 2 {
                acc.refused(
                    line,
                    "listener syntax is `listener PORT [BIND_ADDRESS_OR_HOST]`",
                );
                return true;
            }
            let Ok(port) = tokens[0].parse::<u16>() else {
                acc.refused(line, "invalid listener port");
                return true;
            };
            let bind = match tokens.get(1) {
                None => BindTo::Every,
                Some(raw) => match parse_bind(raw) {
                    Ok(bind) => bind,
                    Err(reason) => {
                        acc.refused(line, reason);
                        return true;
                    }
                },
            };
            acc.default_listener();
            acc.current = Some(acc.listeners.len());
            acc.listeners.push(ListenerAcc {
                origin: format!("{}:{line_no}", path.display()),
                page_lines: vec![acc.reports.len()],
                port: Some(port),
                bind: Some(bind.clone()),
                ..ListenerAcc::default()
            });
            acc.same(
                line,
                format!("listener on port {port}, {}", bind.describe()),
            );
        }
        "port" => match rest.parse::<u16>() {
            Ok(port) => {
                acc.default_listener().port = Some(port);
                acc.current = Some(0);
                acc.same(line, format!("default listener on port {port}"));
            }
            Err(_) => acc.refused(line, "invalid port number"),
        },
        "bind_address" => match parse_bind(rest) {
            Ok(bind) => {
                acc.same(line, format!("default listener {}", bind.describe()));
                acc.default_listener().bind = Some(bind);
                acc.current = Some(0);
            }
            Err(reason) => acc.refused(line, reason),
        },
        "socket_domain" => {
            let family = match rest {
                "ipv4" => Some(Family::Ipv4),
                "ipv6" => Some(Family::Ipv6),
                _ => None,
            };
            let Some(family) = family else {
                acc.refused(line, "socket_domain expects `ipv4` or `ipv6`");
                return true;
            };
            acc.listener().family = Some(family);
            acc.same(
                line,
                format!("this listener binds its {} addresses alone", family.name()),
            );
        }
        "protocol" => {
            let (status, reason) = match rest {
                "mqtt" => (
                    DirectiveStatus::Equivalent,
                    "native MQTT over TCP/TLS".to_owned(),
                ),
                "websockets" => (
                    DirectiveStatus::Equivalent,
                    "MQTT over WebSocket on this listener, and no MQTT without it".to_owned(),
                ),
                "http_api" => (DirectiveStatus::Translated, NO_PAGE.to_owned()),
                _ => (
                    DirectiveStatus::Blocking,
                    format!("protocol `{rest}` is unsupported (`mqtt` or `websockets`)"),
                ),
            };
            let listener = acc.listener();
            listener.websocket = rest == "websockets";
            listener.page = rest == "http_api";
            acc.record(line, status, reason);
        }
        "accept_protocol_versions" => {
            let levels: Vec<&str> = rest
                .split([',', ' ', '\t'])
                .filter(|level| !level.is_empty())
                .collect();
            let versions = Versions {
                v311: levels.contains(&"4"),
                v5: levels.contains(&"5"),
            };
            let refusal = if acc.current.is_none() {
                Some("accept_protocol_versions follows the `listener` line that it belongs to")
            } else if levels.is_empty() || levels.iter().any(|v| !["3", "4", "5"].contains(v)) {
                Some(
                    "accept_protocol_versions expects a list of 3 (MQTT 3.1), 4 (MQTT 3.1.1) and 5",
                )
            } else if !versions.v311 && !versions.v5 {
                Some(
                    "accept_protocol_versions 3: this version does not serve \
                         MQTT 3.1, and nobody could connect to the listener; add 4 \
                         (MQTT 3.1.1) or 5",
                )
            } else {
                None
            };
            if let Some(reason) = refusal {
                acc.refused(line, reason);
                return true;
            }
            acc.listener().versions = versions;
            if levels.contains(&"3") {
                acc.without_effect(line, "MQTT 3.1 (3) is not served in this version");
            } else {
                acc.same(
                    line,
                    "a CONNECT of another version is refused (return code 1, or \
                     0x84 in MQTT 5)",
                );
            }
        }
        "certfile" => {
            let p = line.file(rest);
            acc.listener().certfile = Some(p.clone());
            acc.same(line, format!("server certificate chain: {}", p.display()));
        }
        "keyfile" => {
            let p = line.file(rest);
            acc.listener().keyfile = Some(p.clone());
            acc.same(line, format!("server private key: {}", p.display()));
        }
        "cafile" => {
            let p = line.file(rest);
            acc.listener().cafile = Some(p.clone());
            acc.same(
                line,
                format!(
                    "CA bundle: {} (verifies client certificates when they are required)",
                    p.display()
                ),
            );
        }
        "require_certificate" => {
            if let Some(value) = acc.yes_or_no(line) {
                acc.listener().require_certificate = Some(value);
                acc.same(
                    line,
                    if value {
                        "mandatory client certificates, pinned by `mqttiumd_identities`"
                    } else {
                        "no client certificate: the server is authenticated, \
                             clients authenticate in MQTT"
                    },
                );
            }
        }
        "tls_version" => {
            let floor = match rest {
                "tlsv1.2" => TlsFloor::Tls12,
                "tlsv1.3" => TlsFloor::Tls13,
                _ => {
                    acc.refused(
                        line,
                        format!("tls_version `{rest}`: expected `tlsv1.2` or `tlsv1.3`"),
                    );
                    return true;
                }
            };
            let report = acc.reports.len();
            acc.listener().tls_version = Some((floor, report));
            acc.same(line, format!("minimum TLS version {}", floor.name()));
        }
        // A listener setting in Mosquitto. What it means depends on the
        // listener's transport, known once the file is read
        // (`resolve_identity_options`).
        "use_identity_as_username" | "use_subject_as_username" => {
            if let Some(value) = acc.yes_or_no(line) {
                let option = if directive == "use_identity_as_username" {
                    IdentityOption::Identity
                } else {
                    IdentityOption::Subject
                };
                let report = acc.reports.len();
                acc.listener().identity.push((option, value, report));
                acc.same(line, "read with the listener's transport");
            }
        }
        "mqttiumd_identities" => {
            let p = line.file(rest);
            acc.listener().identities = Some(p.clone());
            acc.same(
                line,
                format!("native mTLS identities/grants policy: {}", p.display()),
            );
        }
        "user" => {
            acc.user = Some(rest.to_owned());
            acc.same(
                line,
                format!("started as root, the broker runs as `{rest}`; otherwise no effect"),
            );
        }
        _ => return false,
    }
    true
}

/// The bind argument of `listener` or `bind_address`: a literal address,
/// or a host name resolved at start-up. A Unix socket path is refused.
fn parse_bind(raw: &str) -> Result<BindTo, String> {
    if let Ok(ip) = raw.parse::<IpAddr>() {
        return Ok(BindTo::Address(ip));
    }
    if raw.starts_with('/') {
        return Err("Unix socket listeners are not supported".to_owned());
    }
    let host_name = !raw.is_empty()
        && raw.len() <= 253
        && raw.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        });
    if host_name {
        Ok(BindTo::Host(raw.to_owned(), None))
    } else {
        Err(format!(
            "`{raw}` is neither an IPv4 or IPv6 address nor a host name"
        ))
    }
}

/// The lines about MQTT over WebSocket. Whether `directive` is one of them.
fn directive_websocket(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let (status, reason) = match line.directive {
        // Its report is restated once the protocol of the listener is known.
        "websockets_origin" if !line.rest.is_empty() => {
            let origin = (line.rest.to_owned(), acc.reports.len());
            acc.listener().origins.push(origin);
            (
                DirectiveStatus::Equivalent,
                format!("requests from `{}` may open a connection", line.rest),
            )
        }
        "websockets_origin" => (DirectiveStatus::Blocking, "no origin".to_owned()),
        "packet_buffer_size" | "websockets_headers_size" => match line.rest.parse::<usize>() {
            Ok(bytes @ 256..=65_535) => {
                acc.request_bytes = Some((bytes, format!("{} {bytes}", line.directive)));
                (
                    DirectiveStatus::Translated,
                    format!(
                        "at most {bytes} bytes for the request that opens a \
                             WebSocket connection; the other buffers have their own \
                             sizes"
                    ),
                )
            }
            _ => (
                DirectiveStatus::Blocking,
                format!("{} must be 256..=65535", line.directive),
            ),
        },
        "websockets_log_level" => {
            acc.without_effect(line, "`log_type` says what is written");
            return true;
        }
        "http_dir" => {
            let report = acc.reports.len();
            acc.listener().page_lines.push(report);
            (
                DirectiveStatus::Blocking,
                "this broker gives no files over HTTP: a web server does".to_owned(),
            )
        }
        _ => return false,
    };
    acc.record(line, status, reason);
    true
}

/// Authentication directives: anonymous access, password files, plugins. Whether `directive` belongs to this family.
fn directive_auth(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        "allow_anonymous" => {
            if let Some(v) = acc.yes_or_no(line) {
                acc.scope().allow_anonymous = Some(v);
                if !v {
                    let listener = acc.security_listener();
                    acc.anonymous_off.push((acc.reports.len(), listener));
                }
                acc.same(
                    line,
                    if v {
                        "anonymous clients (a CONNECT without a User Name) \
                             accepted on the listeners this setting covers, plain \
                             TCP and TLS alike"
                    } else {
                        "anonymous clients refused"
                    },
                );
            }
        }
        "listener_allow_anonymous" => {
            let value = parse_bool(rest);
            let refusal = if value.is_none() {
                Some("listener_allow_anonymous expects `true` or `false`")
            } else if acc.current.is_none() {
                Some("listener_allow_anonymous follows the `listener` line that it belongs to")
            } else if acc
                .listener()
                .allow_anonymous
                .is_some_and(|own| Some(own) != value)
            {
                Some(
                    "this listener has a `listener_allow_anonymous` line that \
                         says the contrary: keep one",
                )
            } else {
                None
            };
            let (Some(value), None) = (value, refusal) else {
                acc.refused(line, refusal.unwrap_or_default());
                return true;
            };
            acc.listener().allow_anonymous = Some(value);
            if !value {
                acc.anonymous_off.push((acc.reports.len(), acc.current));
            }
            acc.same(
                line,
                if value {
                    "anonymous clients (a CONNECT without a User Name) accepted \
                         on this listener, whatever `allow_anonymous` says, plain \
                         TCP and TLS alike"
                } else {
                    "anonymous clients refused"
                },
            );
        }
        // Explicitly diagnosed security/routing/bridge directives (CFG-002 / SEC-005):
        "password_file" => {
            if rest.is_empty() {
                acc.refused(line, "password_file expects a path");
            } else {
                acc.scope().password_file = Some(line.file(rest));
                acc.same(
                    line,
                    "users and `$7$`/`$6$` hashes of `mosquitto_passwd`; read at start",
                );
            }
        }
        "psk_file" | "psk_hint" => {
            acc.refused(
                line,
                format!(
                    "CFG-002: `{directive}`: TLS with pre-shared keys is not \
                         supported; use TLS with a certificate (`certfile`, \
                         `keyfile`) and `password_file`"
                ),
            );
        }
        // The password-file and access-file plugins are read by the plugin
        // family first; any other plugin is refused here.
        "plugin" | "global_plugin" | "auth_plugin" => {
            acc.refused(
                line,
                format!(
                    "CFG-002: `{directive} {rest}`: only Mosquitto's \
                         password-file and access-file plugins are read \
                         (`mosquitto_password_file.so`, `mosquitto_acl_file.so`); \
                         use them, or `password_file` and `acl_file`"
                ),
            );
        }
        _ => return false,
    }
    true
}

/// Access-rule directives. Whether `directive` belongs to this family.
fn directive_acl(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        // The file is read and checked now, as Mosquitto refuses to start on
        // an invalid one; it belongs to the scope in force (record 0081).
        "acl_file" => {
            let file = line.file(rest);
            match crate::auth::acl::load(&file) {
                Ok(_) => {
                    acc.scope().acl_file = Some(file);
                    acc.same(
                        line,
                        "access rules applied as Mosquitto applies them (record 0081)",
                    );
                }
                Err(error) => {
                    acc.refused(line, error);
                }
            }
        }
        _ => return false,
    }
    true
}

/// Client Identifier directives. Whether `directive` belongs to this family.
fn directive_clientid(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        "allow_zero_length_clientid" => {
            if let Some(value) = acc.yes_or_no(line) {
                acc.scope().allow_zero_length_clientid = Some(value);
                acc.same(
                    line,
                    if value {
                        "an empty ClientID is assigned one (MQTT 5), or served \
                             with Clean Session 1 (MQTT 3.1.1)"
                    } else {
                        "an empty ClientID is refused (MQTT 5 reason 0x85, MQTT \
                             3.1.1 return code 2)"
                    },
                );
            }
        }
        "auto_id_prefix" | "listener_auto_id_prefix" => {
            if rest.len() > MAX_AUTO_ID_PREFIX || crate::codec::utf8(rest.as_bytes()).is_err() {
                acc.refused(
                    line,
                    format!(
                        "{directive} must be valid MQTT text of at most {MAX_AUTO_ID_PREFIX} bytes"
                    ),
                );
                return true;
            }
            acc.scope().auto_id_prefix = Some(rest.to_owned());
            acc.same(line, format!("assigned ClientIDs start with `{rest}`"));
        }
        _ => return false,
    }
    true
}

/// Protocol and capacity limits. Whether `directive` belongs to this family.
fn directive_limits(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        "max_connections" => match rest.parse::<i64>() {
            Ok(-1) => {
                acc.listener().max_connections = None;
                acc.translated(
                    line,
                    "`-1`: as many connections as the broker may hold sessions \
                     (`global_max_clients`)",
                );
            }
            Ok(n) if (1..=i64::from(Capacities::MOST_SESSIONS)).contains(&n) => {
                acc.listener().max_connections = Some(n as usize);
                acc.same(
                    line,
                    format!("max_connections = {n} on the listener it follows"),
                );
            }
            _ => acc.refused(
                line,
                format!(
                    "max_connections must be -1 or 1..={}",
                    Capacities::MOST_SESSIONS
                ),
            ),
        },
        "max_topic_alias" => match rest.parse::<u16>() {
            Ok(n) => {
                acc.listener().max_topic_alias = Some(n);
                acc.same(
                    line,
                    format!(
                        "Topic Alias Maximum {n} announced in the MQTT 5 CONNACK on the \
                     listener it follows (0: a client gives none); the start is \
                     refused when the topics of all of them could take more than an \
                     eighth of the memory"
                    ),
                );
            }
            Err(_) => acc.refused(line, "max_topic_alias expects 0..=65535"),
        },
        // Mosquitto has no limit then, and this broker sizes its tables from
        // one: the value is as if it were not written.
        "global_max_clients" if rest == "-1" => {
            acc.settings.capacities.sessions = None;
            acc.translated(
                line,
                format!(
                    "`-1` (no limit in Mosquitto): the default of this broker, \
                         {} sessions for each GiB of the memory, from {} to {}",
                    crate::capacities::SESSIONS_PER_GIB,
                    Capacities::DEFAULT.sessions,
                    crate::capacities::MOST_BY_MEMORY
                ),
            );
        }
        "global_max_connections" if rest == "-1" => {
            acc.settings.max_connections = None;
            acc.translated(
                line,
                "`-1` (no limit in Mosquitto): as many connections as sessions \
                 (`global_max_clients`), or as the open files and the memory allow",
            );
        }
        "mqttiumd_stored_messages_limit" => {
            if let Some(limit) = acc.size(line) {
                acc.settings.stored_messages_limit = Some(limit);
                acc.same(
                    line,
                    format!(
                        "the stored messages take at most {limit} (a percentage: of \
                         the memory, or of the file system of a `durable` store, \
                         read at the start; a size: bytes), 1,280 bytes and 960 for \
                         each receiver after the first counted with the payload, the \
                         topic and the properties of each; a new one past it is \
                         refused"
                    ),
                );
            }
        }
        "mqttiumd_clean_session_messages_limit" => {
            if let Some(limit) = acc.size(line) {
                acc.settings.clean_session_messages_limit = Some(limit);
                acc.same(
                    line,
                    format!(
                        "the QoS 1 and 2 messages of the sessions that end with \
                         their connection take at most {limit} (a percentage: of the \
                         memory, read at the start; a size: bytes), 320 bytes for \
                         each receiver counted with the payload, the topic and the \
                         properties; a new one past it waits, and its publisher with \
                         it"
                    ),
                );
            }
        }
        "mqttiumd_transit_messages_limit" => {
            if let Some(limit) = acc.size(line) {
                acc.settings.transit_messages_limit = Some(limit);
                acc.same(
                    line,
                    format!(
                        "the messages in transit take at most {limit} (a \
                         percentage: of the memory, read at the start; a size: \
                         bytes): a third for those that go out at QoS 0, a third for \
                         those loaded from the store to go out, and a third for the \
                         packets that arrive and are not whole; a QoS 0 message past \
                         it is dropped for the receivers it has no room for, a QoS 1 \
                         or 2 message waits in the store"
                    ),
                );
            }
        }
        "max_packet_size" => match rest.parse::<u32>() {
            Ok(n) if (20..=ANNOUNCED_PACKET_BYTES).contains(&n) => {
                acc.settings.max_packet_size = Some(n);
                acc.same(
                    line,
                    format!(
                        "Maximum Packet Size {n} announced in the MQTT 5 CONNACK; a \
                     larger packet from any client closes its connection (MQTT 5: \
                     DISCONNECT 0x95), as Mosquitto"
                    ),
                );
            }
            Ok(n) if n >= 20 => acc.refused(
                line,
                format!(
                    "max_packet_size {n} is above the broker's packet ceiling \
                         ({ANNOUNCED_PACKET_BYTES} bytes, a fixed limit of this \
                         version)"
                ),
            ),
            _ => acc.refused(
                line,
                "max_packet_size must be >= 20 (as Mosquitto 2.1 requires)",
            ),
        },
        "message_size_limit" => match rest.parse::<u32>() {
            Ok(0) => {
                acc.settings.message_size_limit = None;
                acc.same(
                    line,
                    format!(
                        "no message size limit (effective ceiling {MAX_PAYLOAD_BYTES} \
                     bytes of payload)"
                    ),
                );
            }
            Ok(n) if n <= MAX_PAYLOAD_BYTES => {
                acc.settings.message_size_limit = Some(n);
                acc.translated(
                    line,
                    format!(
                        "payload limit {n} bytes, not announced; a larger \
                             PUBLISH is answered (v5: reason 0x97, where Mosquitto \
                             sends 0x95, which MQTT 5 does not allow there), \
                             dropped, and the client stays connected"
                    ),
                );
            }
            _ => acc.refused(
                line,
                format!(
                    "message_size_limit `{rest}` is above the broker's payload \
                         ceiling ({MAX_PAYLOAD_BYTES} bytes, a fixed limit of this \
                         version)"
                ),
            ),
        },
        "persistent_client_expiration" | "max_keepalive" => directive_session(acc, line),
        "max_inflight_messages" => match rest.parse::<u16>() {
            Ok(n) => {
                acc.settings.capacities.exchanges = Some(n);
                let window = acc.settings.applied().window();
                acc.translated(
                    line,
                    format!(
                        "window of the messages at QoS 1 and 2 = {window} (as \
                             Mosquitto; at most {MAX_WINDOW}): those a client may \
                             send before their end, announced to MQTT 5 clients as \
                             the Receive Maximum, and those an MQTT 3.1.1 client is \
                             sent; an MQTT 5 client's own Receive Maximum is its \
                             outgoing window, at most {MAX_WINDOW}",
                        MAX_WINDOW = crate::capacities::MAX_WINDOW,
                    ),
                );
            }
            Err(_) => acc.refused(line, "max_inflight_messages expects 0..=65535"),
        },
        "max_queued_messages" => match rest.parse::<u32>() {
            Ok(n) => {
                acc.settings.max_queued_messages = n;
                acc.same(
                    line,
                    if n == 0 {
                        "no per-session bound on queued QoS 1/2 messages".to_owned()
                    } else {
                        format!(
                            "an admission threshold, as Mosquitto, not a hard \
                             maximum: a new QoS 1/2 message skips a session that \
                             holds {n} + 2 x its outgoing window QoS 1/2 messages or \
                             more ({n} while offline), its publisher answered as \
                             usual and a session_queue_dropped record written; a \
                             retained replay at SUBSCRIBE is never truncated and may \
                             take a session past it, a disconnection lowers it \
                             without removing what is queued, and such a session \
                             takes no new message until it is below"
                        )
                    },
                );
            }
            Err(_) => acc.refused(line, "max_queued_messages expects a count"),
        },
        "max_queued_bytes" => match rest.parse::<u64>() {
            Ok(0) => acc.same(line, "no per-session bound on queued payload bytes"),
            // Mosquitto bounds the payload bytes a session has queued and
            // not yet sent; this version bounds only their number. A limit
            // asked for and not applied refuses to start.
            Ok(n) => acc.refused(
                line,
                format!(
                    "max_queued_bytes {n}: this version does not bound the \
                         payload bytes a session queues (only their number, \
                         max_queued_messages); set 0 or remove the line"
                ),
            ),
            Err(_) => acc.refused(line, "max_queued_bytes expects a count of bytes"),
        },
        "check_retain_source" => {
            if let Some(value) = acc.yes_or_no(line) {
                acc.settings.check_retain_source = value;
                acc.same(line, format!("check_retain_source = {value}"));
            }
        }
        "max_qos" => {
            if rest == "2" {
                acc.same(line, "QoS 0, 1, and 2 supported");
            } else {
                acc.refused(line, "only max_qos 2 is supported");
            }
        }
        "retain_available" => match parse_bool(rest) {
            Some(true) => acc.same(line, "retained messages enabled"),
            _ => acc.refused(line, "disabling retained messages is not supported"),
        },
        _ => return false,
    }
    true
}

/// `persistent_client_expiration` and `max_keepalive`: read as Mosquitto
/// reads them; a value Mosquitto reads other than it shows starts with a
/// warning that says the value read.
fn directive_session(acc: &mut Accumulator, line: &Line<'_>) {
    let Line {
        directive, rest, ..
    } = *line;
    if directive == "max_keepalive" {
        let Some((max, unplain)) = crate::settings::parse_seconds(rest) else {
            return acc.refused(
                line,
                format!("max_keepalive `{rest}` expects 0..=65535 seconds"),
            );
        };
        if unplain {
            acc.warnings
                .push(format!("max_keepalive {rest} is read as {max}"));
        }
        acc.settings.max_keepalive = max;
        return acc.same(
            line,
            if max == 0 {
                "any Keep Alive, 0 included".to_owned()
            } else {
                format!(
                    "a Keep Alive above {max} s, or 0, becomes {max} s, announced \
                     as the Server Keep Alive to an MQTT 5 client; an MQTT 3.1.1 \
                     client is refused with return code 2 (as Mosquitto); not \
                     reloaded (as Mosquitto)"
                )
            },
        );
    }
    let Some(expiration) = crate::settings::parse_expiration(rest) else {
        return acc.refused(
            line,
            format!(
                "persistent_client_expiration `{rest}` expects a positive whole number \
             and a unit (s, h, d, w, m = 30 days, y = 365 days)"
            ),
        );
    };
    if expiration.unplain {
        acc.warnings.push(format!(
            "persistent_client_expiration {rest} is read as {}s",
            expiration.read
        ));
    }
    let seconds = expiration.seconds;
    acc.settings.persistent_client_expiration = Some(seconds);
    let saturated = if i64::from(seconds) < expiration.read {
        format!(
            " ({}s is beyond the longest finite Session Expiry Interval)",
            expiration.read
        )
    } else {
        String::new()
    };
    acc.translated(
        line,
        format!(
            "a session outlives its connection at most {seconds}s{saturated}: an MQTT \
         3.1.1 Clean Session 0 session, and an MQTT 5 session whose Session Expiry \
         Interval is longer, told in its CONNACK; the interval of a DISCONNECT is \
         bounded too; counted while the broker is stopped within one boot, not \
         across a reboot; restart required to change it"
        ),
    );
}
/// Operations: logging, journal, bridges. Whether `directive` belongs to this family.
fn directive_ops(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        "log_dest" => {
            let mut parts = rest.splitn(2, char::is_whitespace);
            let kind = parts.next().unwrap_or("");
            let target = parts.next().map(str::trim).unwrap_or("");
            let sink = match kind {
                "stdout" => Some(Target::Stdout),
                "stderr" => Some(Target::Stderr),
                // The facility is resolved once the whole file is read.
                "syslog" => Some(Target::syslog(FACILITY_DAEMON)),
                "topic" => Some(Target::Topic),
                _ => None,
            };
            if kind == "file" && !target.is_empty() {
                let p = line.file(target);
                acc.events = Some(p.clone());
                acc.translated(
                    line,
                    format!("JSONL journal written to {} (mode 0600)", p.display()),
                );
            } else if let Some(sink) = sink.filter(|_| target.is_empty()) {
                if !acc.sinks.contains(&sink) {
                    acc.sinks.push(sink);
                }
                acc.translated(
                    line,
                    if kind == "topic" {
                        "journal records on the topics $SYS/broker/log/E, W, N \
                             and I, at QoS 0, for the clients that subscribe to \
                             them: what happens to the broker and its clients, \
                             without a record for each message whatever log_type \
                             says"
                            .to_owned()
                    } else {
                        format!(
                            "JSONL journal records to {kind}, through a bounded \
                             queue that never waits for a reader (records it cannot \
                             hold are dropped, counted and announced)"
                        )
                    },
                );
            } else if kind == "none" && target.is_empty() {
                // As Mosquitto: the destinations written before it are
                // removed; those written after it are used.
                acc.events = None;
                acc.sinks.clear();
                acc.settings.log_dest_none = true;
                acc.same(
                    line,
                    "no log destination: the destinations written before it are \
                     removed, those written after it are used; without one, the \
                     journal is written nowhere (neither beside the store nor to \
                     standard error)",
                );
            } else {
                acc.refused(
                    line,
                    format!(
                        "log_dest `{rest}` is unsupported (supported: file \
                             PATH, stdout, stderr, syslog, topic, none)"
                    ),
                );
            }
        }
        "log_facility" => match rest.parse::<u8>() {
            Ok(n) if n <= 7 => {
                acc.log_facility = Some(FACILITY_LOCAL0 + n);
                acc.same(line, format!("syslog facility local{n}"));
            }
            _ => acc.refused(line, "log_facility expects 0..=7 (local0 to local7)"),
        },
        "log_timestamp" => {
            if let Some(value) = acc.yes_or_no(line) {
                acc.settings.log_timestamp = value;
                acc.translated(line, if value {
                        "journal records carry `time`, the wall clock in RFC 3339 UTC with microseconds, \
                         a JSON member rather than a text prefix; `seq` is their order"
                    } else {
                        "journal records carry no `time` member; `seq` is their order"
                    });
            }
        }
        "log_timestamp_format" => acc.without_effect(
            line,
            "not applied: the journal's `time` is always RFC 3339 UTC with microseconds",
        ),
        "connection_messages" => {
            if let Some(value) = acc.yes_or_no(line) {
                acc.settings.connection_messages = value;
                acc.same(
                    line,
                    if value {
                        "connections are journalled"
                    } else {
                        "connection records are counted, not written"
                    },
                );
            }
        }
        "sys_interval" => match crate::settings::parse_seconds(rest) {
            Some((seconds, unplain)) => {
                if unplain {
                    acc.warnings
                        .push(format!("sys_interval {rest} is read as {seconds}"));
                }
                acc.settings.sys_interval = seconds;
                let (status, reason) = if seconds == 0 {
                    (DirectiveStatus::Equivalent, "no $SYS topics".to_owned())
                } else {
                    (
                        DirectiveStatus::Translated,
                        format!(
                            "the $SYS topics are read every {seconds} s and \
                                 sent at QoS 0, from memory; those under heap, \
                                 packet/out and shared_subscriptions are not \
                                 published"
                        ),
                    )
                };
                acc.record(line, status, reason);
            }
            None => acc.refused(
                line,
                format!("sys_interval `{rest}` expects 0..=65535 seconds"),
            ),
        },
        "pid_file" => {
            let p = line.file(rest);
            acc.settings.pid_file = Some(p.clone());
            acc.same(
                line,
                format!(
                    "process id written to {} after the privilege drop, removed at exit",
                    p.display()
                ),
            );
        }
        // As Mosquitto: it takes back what the `log_type` lines above it ask
        // for, and one below it asks again.
        "log_type" if rest == "none" => {
            acc.event_level = acc.event_level.filter(|level| *level == Level::Audit);
            acc.settings.log_type_none = true;
            acc.same(
                line,
                "no journal, unless a `log_type` line below asks for one",
            );
        }
        "log_type" => match rest {
            "error" | "warning" | "notice" | "information" => {
                acc.at_least_ops();
                acc.translated(line, "mapped to JSONL event level `ops`");
            }
            "debug" | "all" => {
                acc.settings.log_type_none = false;
                // The detail alone: only `mqttiumd_event_level audit` asks
                // that the broker goes no further without its journal.
                if acc.event_level != Some(Level::Audit) {
                    acc.event_level = Some(Level::Detail);
                }
                acc.translated(
                    line,
                    "every record is written; the broker goes on without a journal \
                     file that refuses them, unlike with `mqttiumd_event_level \
                     audit`",
                );
            }
            "subscribe" | "unsubscribe" | "websockets" => {
                acc.at_least_ops();
                acc.without_effect(
                    line,
                    if rest == "websockets" {
                        "the connections over WebSocket are in the journal as all the others"
                    } else {
                        "no journal record names a subscription in this version"
                    },
                );
            }
            _ => acc.refused(line, format!("unsupported log_type `{rest}`")),
        },
        "mqttiumd_events" => {
            let p = line.file(rest);
            acc.events = Some(p.clone());
            acc.same(line, format!("native JSONL events stream: {}", p.display()));
        }
        "mqttiumd_event_level" => match rest.parse::<Level>() {
            Ok(level) => {
                acc.event_level = Some(level);
                acc.same(line, format!("native JSONL event level `{rest}`"));
            }
            Err(()) => acc.refused(line, "mqttiumd_event_level expects `ops` or `audit`"),
        },
        _ if is_of_a_bridge(directive) => {
            acc.refused(
                line,
                format!("CFG-002: MQTT bridging directive `{directive}` is not supported"),
            );
        }
        _ => return false,
    }
    true
}

/// Whether `directive` is a line of a bridge: this broker opens none.
fn is_of_a_bridge(directive: &str) -> bool {
    directive.starts_with("bridge_")
        || matches!(
            directive,
            "connection"
                | "address"
                | "addresses"
                | "cleansession"
                | "clientid"
                | "idle_timeout"
                | "keepalive_interval"
                | "local_cleansession"
                | "local_clientid"
                | "local_password"
                | "local_username"
                | "notification_topic"
                | "notifications"
                | "notifications_local_only"
                | "password"
                | "remote_clientid"
                | "remote_password"
                | "remote_username"
                | "restart_timeout"
                | "round_robin"
                | "start_type"
                | "threshold"
                | "topic"
                | "try_private"
                | "username"
        )
}

/// Persistence and storage directives. Whether `directive` belongs to this family.
fn directive_storage(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        // Two names of one setting, as in Mosquitto.
        "persistence" | "retained_persistence" => match parse_bool(rest) {
            Some(true) => {
                acc.persistence = Some(true);
                acc.translated(
                    line,
                    "CFG-006: mapped to Durable SQLite WAL mode (per-commit \
                     fsync/group-commit; stronger durability and different cost \
                     profile than Mosquitto periodic snapshots)",
                );
            }
            Some(false) => {
                acc.persistence = Some(false);
                acc.translated(
                    line,
                    "DUR-001: mapped to pure in-memory Volatile mode (no disk \
                     reads, no snapshots; ignores `autosave_interval` and existing \
                     DB files)",
                );
            }
            None => acc.refused(line, format!("{directive} expects `true` or `false`")),
        },
        "persistence_location" => {
            let dir = line.file(rest);
            acc.persistence_location = Some(dir.clone());
            acc.translated(
                line,
                format!(
                    "SQLite database directory set to {} (uses mqttiumd schema, not mosquitto.db)",
                    dir.display()
                ),
            );
        }
        "persistence_file" => {
            if !is_plain_filename(rest) {
                acc.refused(
                    line,
                    "persistence_file must be a plain filename without path separators",
                );
            } else {
                acc.persistence_file = Some(rest.to_owned());
                acc.translated(
                    line,
                    format!(
                        "the store is `{rest}{STORE_SUFFIX}`; a Mosquitto \
                             `{rest}` there is never opened"
                    ),
                );
            }
        }
        "autosave_interval" => match rest.parse::<u64>() {
            Ok(secs) if secs <= 86_400 => {
                acc.autosave_interval = Some(secs);
                acc.translated(
                    line,
                    "CFG-006: not a proven loss bound; inactive when `persistence \
                     false`, ignored in Durable mode (which commits per \
                     transaction), and mapped to periodic atomic SQLite snapshot \
                     interval when `mqttiumd_storage_mode volatile` is enabled \
                     without `persistence false`",
                );
            }
            _ => acc.refused(
                line,
                "autosave_interval must be an integer 0..=86400 seconds",
            ),
        },
        // Explicit native mqttiumd extension directives:
        "mqttiumd_db" => {
            let p = line.file(rest);
            acc.explicit_db = Some(p.clone());
            acc.same(
                line,
                format!("native SQLite database path: {}", p.display()),
            );
        }
        "mqttiumd_existing_db" => {
            if let Some(v) = acc.yes_or_no(line) {
                acc.require_existing_db = v;
                acc.same(line, format!("require_existing_db = {v}"));
            }
        }
        "mqttiumd_clock_trusted" => {
            if let Some(v) = acc.yes_or_no(line) {
                acc.settings.bounds.clock.trusted = v;
                acc.same(line, format!("clock_trusted = {v}"));
            }
        }
        "mqttiumd_storage_mode" => match rest {
            "durable" | "log" | "volatile" => {
                acc.explicit_storage_mode = Some(rest.to_owned());
                acc.same(line, format!("explicit storage mode `{rest}`"));
            }
            _ => acc.refused(
                line,
                "mqttiumd_storage_mode expects `durable`, `log`, or `volatile`",
            ),
        },
        "mqttiumd_snapshot_interval" => match rest.parse::<u64>() {
            Ok(secs) if secs <= 86_400 => {
                acc.explicit_snapshot_interval = Some(secs);
                acc.same(line, format!("volatile snapshot interval = {secs}s"));
            }
            _ => acc.refused(line, "mqttiumd_snapshot_interval expects 0..=86400 seconds"),
        },
        _ => return false,
    }
    true
}

/// mqttiumd-specific runtime directives. Whether `directive` belongs to this family.
fn directive_native(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        "mqttiumd_io_threads" => match rest.parse::<usize>() {
            Ok(n) if (0..=32).contains(&n) => {
                acc.io_threads = Some(n);
                acc.same(line, format!("I/O reactor threads = {n}"));
            }
            _ => acc.refused(line, "mqttiumd_io_threads expects 0..=32 (0: single-owner)"),
        },
        _ => return directive_bounded(acc, line),
    }
    true
}

/// A native setting with explicit bounds (`settings::NATIVE`): a value
/// outside them refuses the configuration and names them.
fn directive_bounded(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Some(native) = crate::settings::native(line.directive) else {
        return false;
    };
    let crate::settings::Native {
        directive,
        min,
        max,
        unit,
        bounds,
        set,
        ..
    } = *native;
    match line.rest.parse::<u64>() {
        Ok(value) if (min..=max).contains(&value) => {
            set(&mut acc.settings, value);
            acc.same(line, format!("{bounds} = {value} {unit}"));
        }
        _ => acc.refused(line, format!("{directive} expects {min}..={max} {unit}")),
    }
    true
}

/// What becomes of a listener with `protocol http_api`.
const NO_PAGE: &str = "`protocol http_api` is the web page of Mosquitto's own state, which this \
     broker does not have: the listener is not opened";

/// The listeners of the configuration, in the order of the file: the
/// default listener first when `port` or `bind_address` gives it, then
/// one per `listener` line. Without either, Mosquitto's local-only mode:
/// 1883 on the loopback addresses, anonymous allowed unless written.
fn resolve_listeners(acc: &mut Accumulator) -> Vec<ParsedListener> {
    acc.default_listener();
    let default_used = acc.listeners[0].port.is_some() || acc.listeners[0].bind.is_some();
    let local_only = acc.listeners.len() == 1 && !default_used;
    if !default_used && !local_only {
        // What precedes the first `listener` line configures Mosquitto's
        // default listener, which is not started here: refused, not lost.
        let default = &acc.listeners[0];
        let stray = [
            ("certfile", default.certfile.is_some()),
            ("keyfile", default.keyfile.is_some()),
            ("cafile", default.cafile.is_some()),
            ("require_certificate", default.require_certificate.is_some()),
            ("tls_version", default.tls_version.is_some()),
            ("mqttiumd_identities", default.identities.is_some()),
            ("crlfile", default.client_ca_lines.contains(&"crlfile")),
            ("capath", default.client_ca_lines.contains(&"capath")),
            (
                "use_identity_as_username",
                default
                    .identity
                    .iter()
                    .any(|&(option, ..)| option == IdentityOption::Identity),
            ),
            (
                "use_subject_as_username",
                default
                    .identity
                    .iter()
                    .any(|&(option, ..)| option == IdentityOption::Subject),
            ),
            ("max_connections", default.max_connections.is_some()),
            ("max_topic_alias", default.max_topic_alias.is_some()),
            ("protocol websockets", default.websocket),
            ("protocol http_api", default.page),
            ("websockets_origin", !default.origins.is_empty()),
            ("socket_domain", default.family.is_some()),
        ];
        for (name, set) in stray {
            if set {
                acc.errors.push(format!(
                    "`{name}` before the first `listener` line of its file \
                         applies to no listener (no `port` starts the default \
                         listener)"
                ));
            }
        }
    }
    let mut parsed = Vec::new();
    let mut admitted_by: Vec<(usize, &str)> = Vec::new();
    for index in 0..acc.listeners.len() {
        if index == 0 && !default_used && !local_only {
            continue;
        }
        let listener = &acc.listeners[index];
        let (port, bind) = if local_only {
            (1883, BindTo::Loopback)
        } else {
            (
                listener.port.unwrap_or(1883),
                listener.bind.clone().unwrap_or(BindTo::Every),
            )
        };
        let name = if index == 0 {
            format!("default listener (port {port})")
        } else {
            format!("listener {port} ({})", listener.origin)
        };
        if listener.page {
            acc.warnings.push(format!("{name}: {NO_PAGE}"));
            for &line in &listener.page_lines {
                acc.reports[line].status = DirectiveStatus::Translated;
                NO_PAGE.clone_into(&mut acc.reports[line].reason);
            }
            continue;
        }
        let bind = match listener.family {
            Some(family) if local_only => {
                acc.warnings.push(format!(
                    "socket_domain has no effect ({}): no line names a \
                         listener, and the broker serves 127.0.0.1 and ::1",
                    family.name()
                ));
                bind
            }
            Some(family) => bind.only(family).unwrap_or_else(|why| {
                acc.errors.push(format!("{name}: {why}"));
                BindTo::Every
            }),
            None => bind,
        };
        let transport = resolve_transport(acc, index, &name);
        resolve_identity_options(acc, index, &name, &transport);
        let websocket = resolve_websocket(acc, index);
        if acc.contradicts_itself(&acc.listeners[index]) {
            acc.errors.push(format!(
                "{name}: `allow_anonymous` and `listener_allow_anonymous` \
                     contradict each other (with `per_listener_settings true` both \
                     are about this listener): keep one"
            ));
        }
        let mut security = acc.effective_scope(index);
        security.allow_anonymous.get_or_insert(local_only);
        security.allow_zero_length_clientid.get_or_insert(true);
        security
            .auto_id_prefix
            .get_or_insert_with(|| DEFAULT_AUTO_ID_PREFIX.to_owned());
        let admitted = match (&transport, security.password_file.is_some()) {
            (ListenerTransport::Pinned(_), _) => {
                "clients identified by their pinned certificate connect"
            }
            (_, true) => "the users of the password file connect",
            (_, false) => "no client can connect on this listener (no password_file)",
        };
        admitted_by.push((index, admitted));
        parsed.push(ParsedListener {
            port,
            bind,
            transport,
            security,
            versions: acc.listeners[index].versions,
            max_connections: acc.listeners[index].max_connections,
            websocket,
            max_topic_alias: acc.listeners[index].max_topic_alias,
        });
    }
    if parsed.is_empty() {
        acc.errors
            .push("no listener serves MQTT: `protocol http_api` ones are not opened".to_owned());
    }
    if let Some((_, line)) = &acc.request_bytes
        && parsed.iter().all(|listener| listener.websocket.is_none())
    {
        acc.warnings.push(format!(
            "{line}: no listener has `protocol websockets`, and the broker \
                 chooses the size of its other buffers"
        ));
    }
    // Who an `allow_anonymous false` leaves able to connect, on the
    // listeners its scope covers.
    for (report, listener) in std::mem::take(&mut acc.anonymous_off) {
        let mut cases: Vec<&str> = Vec::new();
        for (_, admitted) in admitted_by.iter().filter(|(index, _)| match listener {
            Some(listener) => listener == *index,
            None => acc.listeners[*index].allow_anonymous.is_none(),
        }) {
            if !cases.contains(admitted) {
                cases.push(admitted);
            }
        }
        if cases.is_empty() && listener.is_none() {
            cases.push("each listener has its own `listener_allow_anonymous`, which goes before");
        }
        if let Some(report) = acc.reports.get_mut(report)
            && !cases.is_empty()
        {
            report.reason = format!("anonymous clients refused; {}", cases.join("; "));
        }
    }
    let pinned = parsed
        .iter()
        .filter(|listener| matches!(listener.transport, ListenerTransport::Pinned(_)))
        .count();
    if pinned > 0 && parsed.len() > 1 {
        acc.errors.push(
            "the pinned-certificate listener (`require_certificate true` with \
                 `mqttiumd_identities`) cannot be combined with another listener"
                .to_owned(),
        );
    }
    parsed
}

/// What the listener `index` asks of a client that speaks MQTT over WebSocket,
/// if its clients do. On another, `websockets_origin` has no effect, as in
/// Mosquitto.
fn resolve_websocket(acc: &mut Accumulator, index: usize) -> Option<WebSocket> {
    let listener = &mut acc.listeners[index];
    let origins = std::mem::take(&mut listener.origins);
    if listener.websocket {
        return Some(WebSocket {
            request_bytes: (acc.request_bytes.as_ref()).map_or(REQUEST_BYTES, |&(bytes, _)| bytes),
            origins: origins.into_iter().map(|(origin, _)| origin).collect(),
        });
    }
    for (origin, report) in origins {
        let why = "no effect on a listener without `protocol websockets`, as in Mosquitto";
        acc.warnings
            .push(format!("websockets_origin {origin}: {why}"));
        if let Some(report) = acc.reports.get_mut(report) {
            report.status = DirectiveStatus::Translated;
            why.clone_into(&mut report.reason);
        }
    }
    None
}

/// `use_identity_as_username` and `use_subject_as_username` of the listener
/// `index`, as Mosquitto 2.1.4 reads them, the last line of each in force:
/// without TLS neither has an effect; `false`, the default, identifies a
/// client by its User Name. Where a value would mean something this
/// listener does not do, the start is refused, saying why: `true` on a TLS
/// listener that asks for no client certificate (Mosquitto would identify
/// clients by one, and refuse those without), and `false` alone on the
/// pinned-certificate listener, which identifies every client by its
/// certificate.
fn resolve_identity_options(
    acc: &mut Accumulator,
    index: usize,
    name: &str,
    transport: &ListenerTransport,
) {
    let lines = std::mem::take(&mut acc.listeners[index].identity);
    let last = |option| {
        lines
            .iter()
            .rev()
            .find(|(o, _, _)| *o == option)
            .map(|(_, value, _)| *value)
    };
    let by_certificate = [IdentityOption::Identity, IdentityOption::Subject]
        .into_iter()
        .find(|option| last(*option) == Some(true));
    for &(option, value, report) in &lines {
        let reason = match (transport, value) {
            (ListenerTransport::Plain, true) => {
                "no effect on a listener without TLS, as in Mosquitto".to_owned()
            }
            (ListenerTransport::Pinned(_), true) => {
                "each client is identified by its pinned certificate (`mqttiumd_identities`)"
                    .to_owned()
            }
            (ListenerTransport::Pinned(_), false) if by_certificate.is_some() => format!(
                "no effect: `{} true` is in force",
                by_certificate.map_or("", IdentityOption::name)
            ),
            (ListenerTransport::Pinned(_), false) => {
                acc.errors.push(format!(
                    "{name}: `{} false` would identify clients by their User \
                         Name; on the pinned-certificate listener each client is \
                         identified by its certificate (`mqttiumd_identities`): \
                         remove the line or set it true",
                    option.name()
                ));
                "refused on the pinned-certificate listener".to_owned()
            }
            (ListenerTransport::ServerOnly { .. }, true) => {
                acc.errors.push(format!(
                    "{name}: `{} true` identifies clients by their client \
                         certificate, which this listener does not ask for (only a \
                         listener with `require_certificate true` and \
                         `mqttiumd_identities` takes client certificates): remove \
                         the line or set it false",
                    option.name()
                ));
                "refused on a listener without client certificates".to_owned()
            }
            (_, false) => "Mosquitto's default: a client is identified by its User Name".to_owned(),
        };
        if let Some(report) = acc.reports.get_mut(report) {
            report.reason = reason;
        }
    }
}

/// The transport of the listener `index`: plain TCP, TLS without client
/// certificate, or TLS with pinned client certificates.
fn resolve_transport(acc: &mut Accumulator, index: usize, name: &str) -> ListenerTransport {
    let client_certificates = acc.listeners[index].require_certificate == Some(true);
    for line in std::mem::take(&mut acc.listeners[index].client_ca_lines) {
        if client_certificates {
            acc.errors.push(format!(
                "{name}: `{line}` is not read: client certificates are checked \
                     with `cafile` and `mqttiumd_identities`"
            ));
        } else {
            acc.warnings.push(format!(
                "{name}: `{line}` has no effect: the listener asks for no client certificate"
            ));
        }
    }
    let listener = &acc.listeners[index];
    let any_tls = listener.certfile.is_some()
        || listener.keyfile.is_some()
        || listener.cafile.is_some()
        || listener.identities.is_some()
        || listener.require_certificate == Some(true)
        || listener.tls_version.is_some();
    if !any_tls {
        return ListenerTransport::Plain;
    }
    let (Some(cert), Some(key)) = (listener.certfile.clone(), listener.keyfile.clone()) else {
        acc.errors.push(format!(
            "{name}: TLS requires both `certfile` and `keyfile`"
        ));
        return ListenerTransport::Plain;
    };
    let floor = listener.tls_version.map(|(floor, _)| floor);
    let floor_report = listener.tls_version.map(|(_, report)| report);
    if listener.require_certificate == Some(true) {
        let (Some(client_ca), Some(identities)) =
            (listener.cafile.clone(), listener.identities.clone())
        else {
            acc.errors.push(format!(
                "{name}: `require_certificate true` requires `cafile` and \
                     `mqttiumd_identities` (pinned client certificates)"
            ));
            return ListenerTransport::Plain;
        };
        if acc.effective_scope(index).allow_anonymous == Some(true) {
            acc.errors.push(format!(
                "{name}: `allow_anonymous true` cannot be combined with pinned client certificates"
            ));
        }
        if acc.effective_scope(index).password_file.is_some() {
            acc.errors.push(format!(
                "{name}: `password_file` cannot be combined with pinned client certificates"
            ));
        }
        // Its sessions have no user name: the file's anonymous rules would
        // apply to every certificate, beside the pinned topic policy.
        if acc.effective_scope(index).acl_file.is_some() {
            acc.errors.push(format!(
                "{name}: `acl_file` cannot be combined with pinned client \
                     certificates (they carry their own topic policy, \
                     `mqttiumd_identities`)"
            ));
        }
        if floor == Some(TlsFloor::Tls12)
            && let Some(report) = floor_report.and_then(|report| acc.reports.get_mut(report))
        {
            report.status = DirectiveStatus::Translated;
            report.reason = "a listener that requires client certificates accepts TLS 1.3 only \
                 (the pinned-certificate profile, records 0035/0036)"
                .to_owned();
        }
        return ListenerTransport::Pinned(TlsFiles {
            cert,
            key,
            client_ca,
            identities,
        });
    }
    if listener.identities.is_some() {
        acc.errors.push(format!(
            "{name}: `mqttiumd_identities` requires `require_certificate true`"
        ));
    }
    ListenerTransport::ServerOnly {
        cert,
        key,
        floor: floor.unwrap_or(TlsFloor::Tls12),
    }
}

/// The authentication settings of the listeners, checked once every
/// listener is resolved: one access file for all of them, or none, the
/// check the start and a reload make (`auth::acl::listeners_access_file`).
fn resolve_security(acc: &mut Accumulator, listeners: &[ParsedListener]) {
    if let Err(refusal) = crate::auth::acl::listeners_access_file(listeners) {
        acc.errors.push(refusal);
    }
}

/// The storage mode (CFG-006, DUR-001, DUR-002) and the database path.
fn resolve_storage(acc: &mut Accumulator) -> (StorageMode, Option<PathBuf>) {
    let storage_mode = match (acc.explicit_storage_mode.as_deref(), acc.persistence) {
        (Some("durable"), Some(false)) => {
            acc.errors.push(
                "CFG-006: `persistence false` conflicts with `mqttiumd_storage_mode durable`"
                    .to_owned(),
            );
            StorageMode::Durable
        }
        (Some("log"), Some(false)) => {
            acc.errors.push(
                "CFG-006: `persistence false` conflicts with `mqttiumd_storage_mode log`"
                    .to_owned(),
            );
            StorageMode::Log
        }
        (Some("log"), _) => {
            if acc.explicit_snapshot_interval.is_some() {
                acc.errors.push(
                    "mqttiumd_snapshot_interval requires `mqttiumd_storage_mode volatile`"
                        .to_owned(),
                );
            }
            StorageMode::Log
        }
        // No `persistence` line and nothing else naming a store: Mosquitto's
        // default, `persistence false`, the store in memory.
        (None, None)
            if acc.explicit_db.is_none()
                && !acc.require_existing_db
                && acc.explicit_snapshot_interval.is_none() =>
        {
            StorageMode::Volatile {
                snapshot_interval: None,
            }
        }
        (Some("durable"), _) | (None, None | Some(true)) => {
            if acc.explicit_snapshot_interval.is_some() {
                acc.errors.push(
                    "mqttiumd_snapshot_interval requires `mqttiumd_storage_mode volatile`"
                        .to_owned(),
                );
            }
            StorageMode::Durable
        }
        (_, Some(false)) => {
            if acc.explicit_snapshot_interval.is_some_and(|secs| secs > 0) {
                acc.errors.push(
                    "CFG-006: `persistence false` disables disk persistence and \
                         conflicts with non-zero `mqttiumd_snapshot_interval`"
                        .to_owned(),
                );
            }
            if acc.require_existing_db {
                acc.errors.push(
                    "CFG-006: `persistence false` disables disk persistence and \
                         conflicts with `mqttiumd_existing_db true`"
                        .to_owned(),
                );
            }
            StorageMode::Volatile {
                snapshot_interval: None,
            }
        }
        (Some("volatile"), _) => {
            let secs = acc.explicit_snapshot_interval.or(acc.autosave_interval);
            let snapshot_interval = match secs {
                None | Some(0) => None,
                Some(n) => Some(Duration::from_secs(n)),
            };
            StorageMode::Volatile { snapshot_interval }
        }
        (Some(_), _) => StorageMode::Durable,
    };

    // Resolve database path.
    let db = if let Some(explicit) = acc.explicit_db.clone() {
        Some(explicit)
    } else if acc.persistence_location.is_some()
        || acc.persistence_file.is_some()
        || acc.persistence == Some(true)
    {
        // One name: `mqttiumd.sqlite`, or `persistence_file` with the
        // store's suffix, in `persistence_location` or, without one, in the
        // working directory, as Mosquitto places its file.
        let file = acc.persistence_file.as_deref().map_or_else(
            || "mqttiumd.sqlite".to_owned(),
            |name| format!("{name}{STORE_SUFFIX}"),
        );
        Some(
            acc.persistence_location
                .as_ref()
                .map_or_else(|| PathBuf::from(&file), |dir| dir.join(&file)),
        )
    } else {
        None
    };
    // A Mosquitto database where Mosquitto would read it (its location, or
    // the working directory when persistence is on without one): never
    // opened.
    let mosquitto_dir = acc
        .persistence_location
        .clone()
        .or_else(|| (acc.persistence == Some(true)).then(|| PathBuf::from(".")));
    if let Some(dir) = &mosquitto_dir {
        let name = acc.persistence_file.as_deref().unwrap_or("mosquitto.db");
        let found = dir.join(name);
        if fs::symlink_metadata(&found).is_ok() {
            acc.warnings.push(format!(
                "a Mosquitto database was found at {} and is not read: nothing is imported from it",
                found.display()
            ));
            acc.settings.mosquitto_db = Some(found);
        }
    }
    (storage_mode, db)
}

/// What the store's file name adds to `persistence_file`: the store never
/// has the name of a Mosquitto database.
pub const STORE_SUFFIX: &str = ".mqttiumd.sqlite";

/// The Mosquitto 2.1 plugin form of the password and access files: the two
/// plugins Mosquitto ships, whose `plugin_opt_password_file` and
/// `plugin_opt_acl_file` are read as `password_file` and `acl_file`. Any
/// other plugin is left to the authentication family, which refuses it.
///
/// In Mosquitto a file belongs to the listener of its `plugin` line, and
/// several files of one listener are asked in turn. Here an option is taken
/// only when it cannot be about another listener or beside another file: the
/// last `plugin` line of its own file is the plugin that reads it, still
/// waits for its file, and stands under the same listener.
fn directive_plugin(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let listener = acc.security_listener();
    let refused = |acc: &mut Accumulator, reason: String| {
        let status = DirectiveStatus::Blocking;
        acc.record(line, status, reason);
        true
    };
    let twice = |reads| format!("`{reads}` is given twice, once by a plugin: keep one");
    let reads = match line.directive {
        "plugin" | "global_plugin" => {
            let name = Path::new(line.rest).file_name();
            let reads = match name.and_then(|name| name.to_str()) {
                Some("mosquitto_password_file.so") => "password_file",
                Some("mosquitto_acl_file.so") => "acl_file",
                _ => return false,
            };
            acc.security_set = true;
            if line.directive == "global_plugin" && acc.per_listener_settings {
                acc.plugin = None;
                return refused(
                    acc,
                    format!(
                        "with `per_listener_settings true`, a `global_plugin` \
                             is about every listener, which is not supported: write \
                             `{reads}` under each `listener` instead"
                    ),
                );
            }
            // Refused until its file is read.
            acc.plugin = Some((acc.reports.len(), reads, listener));
            return refused(
                acc,
                format!(
                    "requires `plugin_opt_{reads}` below it, in the same file \
                         and under the same listener"
                ),
            );
        }
        "plugin_opt_password_file" => "password_file",
        "plugin_opt_acl_file" => "acl_file",
        old if acc.plugin_files.contains(&(listener, old)) => return refused(acc, twice(old)),
        _ => return false,
    };
    let Some((report, _, _)) = acc
        .plugin
        .take()
        .filter(|&(_, plugin, under)| (plugin, under) == (reads, listener))
    else {
        return refused(
            acc,
            format!(
                "requires above it, in the same file and under the same \
                     listener, a `plugin` line of `mosquitto_{reads}.so` that has no \
                     file yet"
            ),
        );
    };
    let scope = acc.scope();
    let given = match reads {
        "password_file" => scope.password_file.is_some(),
        _ => scope.acl_file.is_some(),
    };
    if given {
        return refused(acc, twice(reads));
    }
    acc.reports[report].status = DirectiveStatus::Equivalent;
    acc.reports[report].reason =
        format!("mosquitto_{reads}.so: its `plugin_opt_{reads}` is read as `{reads}`");
    acc.plugin_files.push((listener, reads));
    let translated = Line {
        directive: reads,
        ..*line
    };
    directive_auth(acc, &translated) || directive_acl(acc, &translated)
}

/// The connection bound (`ParsedConfig::connections`), and the refusals of the
/// capacities and of the single-owner mode.
fn resolve_connections(
    acc: &mut Accumulator,
    tls: bool,
    listeners: &[ParsedListener],
) -> Option<usize> {
    if acc.io_threads == Some(0) && tls {
        acc.errors
            .push("mqttiumd_io_threads 0 (single-owner) does not support TLS".to_owned());
    }
    acc.errors.extend(acc.settings.capacities.refusals());
    // The broker's bound: `global_max_connections`, and the sum of the
    // listeners' own when every one sets one; otherwise as many as it may
    // hold sessions.
    let per_listener: Option<usize> = listeners
        .iter()
        .map(|listener| listener.max_connections)
        .sum();
    let capacities = acc.settings.capacities.capacities();
    let listeners = per_listener.filter(|_| !listeners.is_empty());
    let global = acc.settings.max_connections.map(|max| max as usize);
    let bound = listeners.into_iter().chain(global).min()?;
    let bound = bound.clamp(1, Capacities::MOST_SESSIONS as usize);
    // Not written, the sessions are known at the start alone, which compares
    // them (`Limits::within_sessions`).
    if acc.settings.capacities.sessions.is_none() {
        return Some(bound);
    }
    let (connections, fewer) = capacities.connections(bound);
    acc.warnings.extend(fewer);
    Some(connections)
}

/// The start-up report's warnings about the security scopes: a scope where
/// no password file verifies user names under anonymous access (when no
/// listener verifies names, any client can claim any name there, warned
/// where the access file gives a name rights; once one does, a CONNECT
/// that carries a name there is refused:
/// `auth::gate::claimed_name_is_principal`), and a password or access file
/// any user may read (Mosquitto warns and starts; so does this).
fn resolve_warnings(acc: &mut Accumulator, listeners: &[ParsedListener]) {
    let mut files: Vec<PathBuf> = Vec::new();
    let mut acls: Vec<PathBuf> = Vec::new();
    let verified_somewhere = listeners.iter().any(|listener| {
        !matches!(listener.transport, ListenerTransport::Pinned(_))
            && listener.security.password_file.is_some()
    });
    // Whether a claimed name carries rights under an access file: it has a
    // `user` section or a `%u` pattern (a file that cannot be read refuses
    // the start elsewhere).
    let names_carry_rights = |acl: &Option<PathBuf>| {
        acl.as_ref().is_some_and(|file| {
            crate::auth::acl::load(file).is_ok_and(|rules| rules.names_carry_rights())
        })
    };
    for listener in listeners {
        let pinned = matches!(listener.transport, ListenerTransport::Pinned(_));
        let scope = &listener.security;
        if !pinned && scope.password_file.is_none() && scope.allow_anonymous == Some(true) {
            // Once a listener verifies names, a name sent here is refused;
            // otherwise it is the claimed principal, which matters only
            // where the access rules give a name rights.
            let consequence = if verified_somewhere {
                Some(
                    "a CONNECT that carries a user name is refused on this \
                         listener: it has no password_file and another listener \
                         verifies names (an identity is never accepted where it \
                         cannot be verified)",
                )
            } else if names_carry_rights(&scope.acl_file) {
                Some(
                    "user names are not verified on this listener scope (no \
                         password_file): any client can claim any name, and the \
                         rights the access file gives that name",
                )
            } else {
                None
            };
            if let Some(consequence) = consequence {
                acc.warnings.push(format!(
                    "listener {} ({}): {consequence}",
                    listener.port,
                    listener.bind.describe()
                ));
            }
        }
        if let Some(file) = &scope.acl_file
            && !acls.contains(file)
        {
            acls.push(file.clone());
        }
        for file in [scope.password_file.clone(), scope.acl_file.clone()]
            .into_iter()
            .flatten()
        {
            if !files.contains(&file) {
                files.push(file);
            }
        }
    }
    for file in files {
        if let Some(warning) = readable_by_others(&file) {
            acc.warnings.push(warning);
        }
    }
    // Bounds a relation with another makes shorter than written: warned,
    // the start goes on.
    // A TLS listener's connection bound bounds its handshakes too; the
    // default count is not the operator's and is not warned.
    let handshakes = acc.settings.tls_max_handshakes;
    let written = acc.reports.iter().any(|report| {
        report.directive == "mqttiumd_tls_max_handshakes"
            && report.status == DirectiveStatus::Equivalent
    });
    for listener in listeners {
        if written
            && !matches!(listener.transport, ListenerTransport::Plain)
            && let Some(max) = listener.max_connections
            && handshakes > max
        {
            acc.warnings.push(format!(
                "listener {} ({}): mqttiumd_tls_max_handshakes {handshakes} is \
                     above this listener's max_connections {max}: at most {max} TLS \
                     handshakes are in progress at once there",
                listener.port,
                listener.bind.describe()
            ));
        }
    }
    // The access file's own warnings, as Mosquitto prints them: a pattern
    // that substitutes neither `%u` nor `%c`.
    for file in acls {
        if let Ok(rules) = crate::auth::acl::load(&file) {
            for warning in rules.warnings() {
                acc.warnings.push(format!("{}: {warning}", file.display()));
            }
        }
    }
}

/// The names of a store's files beside its database `db`, as the stores
/// create them 0600: the database (the image of a volatile or log store),
/// its write-ahead and shared-memory files, the writer's lock and the log
/// store's log and next log.
const STORE_FILE_SUFFIXES: [&str; 6] = ["", "-wal", "-shm", ".writer-lock", ".mlog", ".mlog.next"];

/// What the start-up did to the store's existing files.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct StoreFileModes {
    /// Each file made 0600 again, with its former permission bits.
    pub tightened: Vec<(PathBuf, u32)>,
    /// A file others can read whose mode the broker could not change (it
    /// is not its owner): the warning, as for a password file.
    pub warnings: Vec<String>,
}

/// Makes 0600 again each existing file of the store at `db` whose mode is
/// wider, as Mosquitto makes `mosquitto.db` 0600 again at its next save.
/// Run as the user the broker runs as, before the store is opened. A file
/// it cannot change keeps its mode and, when others can read it, the
/// start-up warning.
#[must_use]
pub fn tighten_store_files(db: &Path) -> StoreFileModes {
    use std::os::unix::fs::PermissionsExt;
    let mut modes = StoreFileModes::default();
    for suffix in STORE_FILE_SUFFIXES {
        let mut name = db.as_os_str().to_os_string();
        name.push(suffix);
        let file = PathBuf::from(name);
        let Ok(meta) = fs::metadata(&file) else {
            continue;
        };
        let mode = meta.permissions().mode() & 0o7777;
        if !meta.is_file() || mode & !0o600 == 0 {
            continue;
        }
        if fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).is_ok() {
            modes.tightened.push((file, mode));
        } else if let Some(warning) = readable_by_others(&file) {
            modes.warnings.push(warning);
        }
    }
    modes
}

/// The warning for a credentials or access file any user may read, if it
/// is one (Mosquitto 2.1.4 warns for world-readable files only and starts).
fn readable_by_others(file: &Path) -> Option<String> {
    use std::os::unix::fs::PermissionsExt;
    let mode = fs::metadata(file).ok()?.permissions().mode();
    (mode & 0o004 != 0).then(|| {
        format!(
            "{} has world readable permissions (mode {:04o}); to fix this, chmod 0600 it",
            file.display(),
            mode & 0o7777
        )
    })
}

/// The authentication settings of each listener, from its effective scope:
/// its password file read (a file that cannot be read, or a line of it that
/// refuses it, refuses the configuration, naming the file and the line,
/// never a hash; a file named by several scopes is read once). The
/// pinned-certificate listener offers no credentials.
fn resolve_auth(
    acc: &mut Accumulator,
    listeners: &[ParsedListener],
) -> Vec<crate::auth::gate::ListenerAuth> {
    use crate::auth::passwd::PasswordFile;
    let mut read: Vec<(PathBuf, std::sync::Arc<PasswordFile>)> = Vec::new();
    let mut scopes = Vec::with_capacity(listeners.len());
    // One entry per resolved listener, in the order of `ListenerId`, with
    // its scope (defaults applied) and its own transport.
    for listener in listeners {
        let scope = listener.security.clone();
        let pinned = matches!(listener.transport, ListenerTransport::Pinned(_));
        let passwords = match scope.password_file {
            None => None,
            Some(path) => match read.iter().find(|(known, _)| *known == path) {
                Some((_, file)) => Some(std::sync::Arc::clone(file)),
                None => match read_password_file(&path) {
                    Ok(file) => {
                        let file = std::sync::Arc::new(file);
                        read.push((path, std::sync::Arc::clone(&file)));
                        Some(file)
                    }
                    Err(error) => {
                        acc.errors.push(error);
                        None
                    }
                },
            },
        };
        scopes.push(crate::auth::gate::ListenerAuth {
            offered: !pinned,
            allow_anonymous: scope.allow_anonymous.unwrap_or(false),
            passwords,
        });
    }
    scopes
}

/// Reads and parses a password file, the message naming the file and the
/// line.
fn read_password_file(path: &Path) -> Result<crate::auth::passwd::PasswordFile, String> {
    let text = fs::read(path)
        .map(zeroize::Zeroizing::new)
        .map_err(|e| format!("password_file {}: {e}", path.display()))?;
    crate::auth::passwd::PasswordFile::parse(&text, crate::auth::passwd::MAX_ITERATIONS)
        .map_err(|refusal| format!("password_file {}: {refusal}", path.display()))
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
