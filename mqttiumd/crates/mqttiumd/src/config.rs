//! Strict native `mosquitto.conf` subset reader (ADR 0054).
//!
//! Satisfies CFG-001, CFG-002, CFG-006, and SEC-005:
//! - Every encountered directive receives an explicit classification
//!   (`Equivalent`, `Translated`, `RestartRequired`, or `Blocking`).
//! - Unknown or security-weakening directives are never silently ignored; any
//!   `Blocking` directive prevents startup before any socket or database is
//!   opened.
//! - File reads and `include_dir` traversal are strictly bounded.

use std::collections::BTreeSet;
use std::fs;
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};

use crate::codec::{ANNOUNCED_PACKET_BYTES, Versions};

/// The largest payload this version carries (a fixed limit).
const MAX_PAYLOAD_BYTES: u32 = mqttiumd_wire::MAX_PAYLOAD as u32;
use crate::capacities::Capacities;
use crate::events::Level;
use crate::events::sink::{FACILITY_DAEMON, FACILITY_LOCAL0, Target};
use crate::security::{
    BindTo, DEFAULT_AUTO_ID_PREFIX, Family, ListenerTransport, ParsedListener, SecurityScope,
    TlsFiles, TlsFloor, WebSocket,
};
use crate::settings::Settings;
use crate::stored_memory::StorageMode;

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

    fn record(
        &mut self,
        file: &Path,
        line: usize,
        directive: &str,
        status: DirectiveStatus,
        reason: impl Into<String>,
    ) {
        self.reports.push(DirectiveReport {
            file: file.to_path_buf(),
            line,
            directive: directive.to_owned(),
            status,
            reason: reason.into(),
        });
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
        self.record(
            line.path,
            line.line_no,
            line.directive,
            DirectiveStatus::Translated,
            why,
        );
    }

    fn has_blocking(&self) -> bool {
        !self.errors.is_empty()
            || self
                .reports
                .iter()
                .any(|r| r.status == DirectiveStatus::Blocking)
    }
}

fn resolve_path(base_dir: &Path, raw: &str) -> PathBuf {
    let path = Path::new(raw);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base_dir.join(path)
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
        if rest.is_empty() {
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "directive requires a value",
            );
            continue;
        }

        match directive {
            "include_dir" => {
                if depth >= 1 {
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Blocking,
                        "nested include_dir exceeds maximum depth (1)",
                    );
                    continue;
                }
                let dir = resolve_path(base_dir, rest);
                let meta = match fs::symlink_metadata(&dir) {
                    Ok(m) => m,
                    Err(e) => {
                        acc.record(
                            path,
                            line_no,
                            directive,
                            DirectiveStatus::Blocking,
                            format!("cannot access include_dir {}: {e}", dir.display()),
                        );
                        continue;
                    }
                };
                if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Blocking,
                        format!("include_dir {} must be a regular directory", dir.display()),
                    );
                    continue;
                }
                let mut entries = Vec::new();
                let read_dir = match fs::read_dir(&dir) {
                    Ok(rd) => rd,
                    Err(e) => {
                        acc.record(
                            path,
                            line_no,
                            directive,
                            DirectiveStatus::Blocking,
                            format!("cannot read include_dir {}: {e}", dir.display()),
                        );
                        continue;
                    }
                };
                for entry in read_dir {
                    let Ok(entry) = entry else {
                        acc.record(
                            path,
                            line_no,
                            directive,
                            DirectiveStatus::Blocking,
                            "error reading include_dir entry",
                        );
                        continue;
                    };
                    let entry_path = entry.path();
                    if entry_path.extension().and_then(|s| s.to_str()) == Some("conf") {
                        entries.push(entry_path);
                    }
                }
                entries.sort();
                if acc.included_files + entries.len() > MAX_INCLUDED_FILES {
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Blocking,
                        format!("include_dir exceeds max included files ({MAX_INCLUDED_FILES})"),
                    );
                    continue;
                }
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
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
            _ => {
                let line = Line {
                    path,
                    base_dir,
                    line_no,
                    directive,
                    rest,
                };
                if acc.per_listener_settings
                    && acc.current.is_none()
                    && SECURITY_RULES.contains(&directive)
                {
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Blocking,
                        "with `per_listener_settings true`, this line requires a `listener`, `port` or `bind_address` above it in the same file",
                    );
                    continue;
                }
                let known = directive_listener(acc, &line)
                    || directive_websocket(acc, &line)
                    || directive_without_setting(acc, &line)
                    || directive_plugin(acc, &line)
                    || directive_auth(acc, &line)
                    || directive_acl(acc, &line)
                    || directive_clientid(acc, &line)
                    || directive_limits(acc, &line)
                    || directive_ops(acc, &line)
                    || directive_storage(acc, &line)
                    || directive_native(acc, &line);
                // CFG-001: Every unknown directive MUST be refused, never silently ignored.
                if !known {
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Blocking,
                        format!("CFG-001: unknown or unsupported directive `{directive}`"),
                    );
                }
            }
        }
    }
    Ok(())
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
            "this version keeps no QoS 0 message for a session without a connection; set false or remove the line, and publish at QoS 1 what an absent client must receive",
        ),
    ),
    // `true` allows several copies and asks for none.
    (
        "allow_duplicate_messages",
        false,
        "a client gets one copy of a message, however many of its subscriptions match",
        Other::NoEffect(
            "a client gets one copy of a message all the same, however many of its subscriptions match, at the highest QoS granted",
        ),
    ),
    (
        "upgrade_outgoing_qos",
        false,
        "a message is sent at the lower of its QoS and the QoS of the subscription",
        Other::Refused(
            "this version sends a message at the lower of its QoS and the QoS of the subscription; set false or remove the line, and publish at the QoS that the subscribers must have",
        ),
    ),
    (
        "use_username_as_clientid",
        false,
        "a client is known by the ClientID that it sends",
        Other::Refused(
            "this version knows a client by the ClientID that it sends, not by its User Name; set false or remove the line",
        ),
    ),
    (
        "autosave_on_changes",
        false,
        "changes are not counted",
        Other::NoEffect(
            "changes are not counted: with `persistence true` each one is stored before it is acknowledged",
        ),
    ),
    (
        "disable_client_cert_date_checks",
        false,
        "the dates of a client certificate are checked",
        Other::Refused(
            "this version always checks the dates of a client certificate; set false or remove the line",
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
    use DirectiveStatus::{Blocking, Equivalent, Translated};
    let Line {
        path,
        line_no,
        directive,
        rest,
        ..
    } = *line;
    if let Some((_, same, does, other)) = FIXED_BOOLEANS.iter().find(|row| row.0 == directive) {
        match (parse_bool(rest), other) {
            (Some(value), _) if value == *same => {
                acc.record(path, line_no, directive, Equivalent, *does);
            }
            (Some(_), Other::NoEffect(why)) => acc.without_effect(line, why),
            (Some(value), Other::Refused(why)) => acc.record(
                path,
                line_no,
                directive,
                Blocking,
                format!("{directive} {value}: {why}"),
            ),
            (None, _) => acc.record(
                path,
                line_no,
                directive,
                Blocking,
                format!("{directive} expects `true` or `false`"),
            ),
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
                    "this version has no bound on its whole memory; set 0 or remove the line, and bound the connections and the messages (`max_connections`, `max_queued_messages`, `message_size_limit`)",
                ),
                Ok(_) => (
                    Blocking,
                    "this version bounds the messages being sent to a client by their number; set 0 or remove the line, and use `max_inflight_messages` and `message_size_limit`",
                ),
                Err(_) => (Blocking, "a number of bytes is expected"),
            };
            acc.record(path, line_no, directive, status, reason);
        }
        "max_topic_alias_broker" => {
            let why = "the broker sends every topic whole, without an alias";
            match rest.parse::<u16>() {
                Ok(0) => {
                    acc.record(path, line_no, directive, Equivalent, why);
                }
                Ok(_) => acc.without_effect(line, why),
                Err(_) => acc.record(
                    path,
                    line_no,
                    directive,
                    Blocking,
                    format!("{directive} expects 0..=65535"),
                ),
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
            acc.record(
                path,
                line_no,
                directive,
                Translated,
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
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    match directive {
        "per_listener_settings" => match parse_bool(rest) {
            Some(true) if acc.security_set => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "per_listener_settings true must precede every security setting (allow_anonymous, password_file, acl_file, plugin, allow_zero_length_clientid, auto_id_prefix)",
            ),
            Some(false) if acc.per_listener_settings => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "per_listener_settings is `true` by an earlier line, and stays so in Mosquitto: keep one of the two lines",
            ),
            Some(value) => {
                acc.per_listener_settings = value;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    if value {
                        "security settings apply to the listener they follow"
                    } else {
                        "security settings apply to every listener"
                    },
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "per_listener_settings expects `true` or `false`",
            ),
        },
        "listener" => {
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.len() > 2 {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "listener syntax is `listener PORT [BIND_ADDRESS_OR_HOST]`",
                );
                return true;
            }
            let Ok(port) = tokens[0].parse::<u16>() else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "invalid listener port",
                );
                return true;
            };
            let bind = match tokens.get(1) {
                None => BindTo::Every,
                Some(raw) => match parse_bind(raw) {
                    Ok(bind) => bind,
                    Err(reason) => {
                        acc.record(path, line_no, directive, DirectiveStatus::Blocking, reason);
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
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("listener on port {port}, {}", bind.describe()),
            );
        }
        "port" => match rest.parse::<u16>() {
            Ok(port) => {
                acc.default_listener().port = Some(port);
                acc.current = Some(0);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("default listener on port {port}"),
                );
            }
            Err(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "invalid port number",
            ),
        },
        "bind_address" => match parse_bind(rest) {
            Ok(bind) => {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("default listener {}", bind.describe()),
                );
                acc.default_listener().bind = Some(bind);
                acc.current = Some(0);
            }
            Err(reason) => acc.record(path, line_no, directive, DirectiveStatus::Blocking, reason),
        },
        "socket_domain" => {
            let family = match rest {
                "ipv4" => Some(Family::Ipv4),
                "ipv6" => Some(Family::Ipv6),
                _ => None,
            };
            let Some(family) = family else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "socket_domain expects `ipv4` or `ipv6`",
                );
                return true;
            };
            acc.listener().family = Some(family);
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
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
            acc.record(path, line_no, directive, status, reason);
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
                    "accept_protocol_versions 3: this version does not serve MQTT 3.1, and nobody could connect to the listener; add 4 (MQTT 3.1.1) or 5",
                )
            } else {
                None
            };
            if let Some(reason) = refusal {
                acc.record(path, line_no, directive, DirectiveStatus::Blocking, reason);
                return true;
            }
            acc.listener().versions = versions;
            if levels.contains(&"3") {
                acc.without_effect(line, "MQTT 3.1 (3) is not served in this version");
            } else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "a CONNECT of another version is refused (return code 1, or 0x84 in MQTT 5)",
                );
            }
        }
        "certfile" => {
            let p = resolve_path(base_dir, rest);
            acc.listener().certfile = Some(p.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("server certificate chain: {}", p.display()),
            );
        }
        "keyfile" => {
            let p = resolve_path(base_dir, rest);
            acc.listener().keyfile = Some(p.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("server private key: {}", p.display()),
            );
        }
        "cafile" => {
            let p = resolve_path(base_dir, rest);
            acc.listener().cafile = Some(p.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!(
                    "CA bundle: {} (verifies client certificates when they are required)",
                    p.display()
                ),
            );
        }
        "require_certificate" => match parse_bool(rest) {
            Some(value) => {
                acc.listener().require_certificate = Some(value);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    if value {
                        "mandatory client certificates, pinned by `mqttiumd_identities`"
                    } else {
                        "no client certificate: the server is authenticated, clients authenticate in MQTT"
                    },
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "require_certificate expects `true` or `false`",
            ),
        },
        "tls_version" => {
            let floor = match rest {
                "tlsv1.2" => TlsFloor::Tls12,
                "tlsv1.3" => TlsFloor::Tls13,
                _ => {
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Blocking,
                        format!("tls_version `{rest}`: expected `tlsv1.2` or `tlsv1.3`"),
                    );
                    return true;
                }
            };
            let report = acc.reports.len();
            acc.listener().tls_version = Some((floor, report));
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("minimum TLS version {}", floor.name()),
            );
        }
        // A listener setting in Mosquitto. What it means depends on the
        // listener's transport, known once the file is read
        // (`resolve_identity_options`).
        "use_identity_as_username" | "use_subject_as_username" => match parse_bool(rest) {
            Some(value) => {
                let option = if directive == "use_identity_as_username" {
                    IdentityOption::Identity
                } else {
                    IdentityOption::Subject
                };
                let report = acc.reports.len();
                acc.listener().identity.push((option, value, report));
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "read with the listener's transport",
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!("{directive} expects `true` or `false`"),
            ),
        },
        "mqttiumd_identities" => {
            let p = resolve_path(base_dir, rest);
            acc.listener().identities = Some(p.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("native mTLS identities/grants policy: {}", p.display()),
            );
        }
        "user" => {
            acc.user = Some(rest.to_owned());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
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
                        "at most {bytes} bytes for the request that opens a WebSocket connection; the other buffers have their own sizes"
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
    acc.record(line.path, line.line_no, line.directive, status, reason);
    true
}

/// Authentication directives: anonymous access, password files, plugins. Whether `directive` belongs to this family.
fn directive_auth(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        path,
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    let _ = (path, base_dir, line_no, rest);
    match directive {
        "allow_anonymous" => match parse_bool(rest) {
            Some(v) => {
                acc.scope().allow_anonymous = Some(v);
                if !v {
                    let listener = acc.security_listener();
                    acc.anonymous_off.push((acc.reports.len(), listener));
                }
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    if v {
                        "anonymous clients (a CONNECT without a User Name) accepted on the listeners this setting covers, plain TCP and TLS alike"
                    } else {
                        "anonymous clients refused"
                    },
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "allow_anonymous expects `true` or `false`",
            ),
        },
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
                    "this listener has a `listener_allow_anonymous` line that says the contrary: keep one",
                )
            } else {
                None
            };
            let (Some(value), None) = (value, refusal) else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    refusal.unwrap_or_default(),
                );
                return true;
            };
            acc.listener().allow_anonymous = Some(value);
            if !value {
                acc.anonymous_off.push((acc.reports.len(), acc.current));
            }
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                if value {
                    "anonymous clients (a CONNECT without a User Name) accepted on this listener, whatever `allow_anonymous` says, plain TCP and TLS alike"
                } else {
                    "anonymous clients refused"
                },
            );
        }
        // Explicitly diagnosed security/routing/bridge directives (CFG-002 / SEC-005):
        "password_file" => {
            if rest.is_empty() {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "password_file expects a path",
                );
            } else {
                acc.scope().password_file = Some(resolve_path(base_dir, rest));
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "users and `$7$`/`$6$` hashes of `mosquitto_passwd`; read at start",
                );
            }
        }
        "psk_file" | "psk_hint" => {
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "CFG-002: `{directive}`: TLS with pre-shared keys is not supported; use TLS with a certificate (`certfile`, `keyfile`) and `password_file`"
                ),
            );
        }
        // The password-file and access-file plugins are read by the plugin
        // family first; any other plugin is refused here.
        "plugin" | "global_plugin" | "auth_plugin" => {
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "CFG-002: `{directive} {rest}`: only Mosquitto's password-file and access-file plugins are read (`mosquitto_password_file.so`, `mosquitto_acl_file.so`); use them, or `password_file` and `acl_file`"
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
        path,
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    match directive {
        // The file is read and checked now, as Mosquitto refuses to start on
        // an invalid one; it belongs to the scope in force (record 0081).
        "acl_file" => {
            let file = resolve_path(base_dir, rest);
            match crate::auth::acl::load(&file) {
                Ok(_) => {
                    acc.scope().acl_file = Some(file);
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Equivalent,
                        "access rules applied as Mosquitto applies them (record 0081)",
                    );
                }
                Err(error) => {
                    acc.record(path, line_no, directive, DirectiveStatus::Blocking, error);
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
        path,
        line_no,
        directive,
        rest,
        ..
    } = *line;
    match directive {
        "allow_zero_length_clientid" => match parse_bool(rest) {
            Some(value) => {
                acc.scope().allow_zero_length_clientid = Some(value);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    if value {
                        "an empty ClientID is assigned one (MQTT 5), or served with Clean Session 1 (MQTT 3.1.1)"
                    } else {
                        "an empty ClientID is refused (MQTT 5 reason 0x85, MQTT 3.1.1 return code 2)"
                    },
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "allow_zero_length_clientid expects `true` or `false`",
            ),
        },
        "auto_id_prefix" | "listener_auto_id_prefix" => {
            if rest.len() > MAX_AUTO_ID_PREFIX || crate::codec::utf8(rest.as_bytes()).is_err() {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!(
                        "{directive} must be valid MQTT text of at most {MAX_AUTO_ID_PREFIX} bytes"
                    ),
                );
                return true;
            }
            acc.scope().auto_id_prefix = Some(rest.to_owned());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("assigned ClientIDs start with `{rest}`"),
            );
        }
        _ => return false,
    }
    true
}

/// Protocol and capacity limits. Whether `directive` belongs to this family.
fn directive_limits(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        path,
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    let _ = (path, base_dir, line_no, rest);
    match directive {
        "max_connections" => match rest.parse::<i64>() {
            Ok(-1) => {
                acc.listener().max_connections = None;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "`-1`: as many connections as the broker may hold sessions (`global_max_clients`)",
                );
            }
            Ok(n) if (1..=i64::from(Capacities::MOST_SESSIONS)).contains(&n) => {
                acc.listener().max_connections = Some(n as usize);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("max_connections = {n} on the listener it follows"),
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "max_connections must be -1 or 1..={}",
                    Capacities::MOST_SESSIONS
                ),
            ),
        },
        "max_topic_alias" => match rest.parse::<u16>() {
            Ok(n) => {
                acc.listener().max_topic_alias = Some(n);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("Topic Alias Maximum {n} announced in the MQTT 5 CONNACK on the listener it follows (0: a client gives none); the start is refused when the topics of all of them could take more than an eighth of the memory"),
                );
            }
            Err(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "max_topic_alias expects 0..=65535",
            ),
        },
        // Mosquitto has no limit then, and this broker sizes its tables from
        // one: the value is as if it were not written.
        "global_max_clients" if rest == "-1" => {
            acc.settings.capacities.sessions = None;
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Translated,
                format!(
                    "`-1` (no limit in Mosquitto): the default of this broker, {} sessions for each GiB of the memory, from {} to {}",
                    crate::capacities::SESSIONS_PER_GIB,
                    Capacities::DEFAULT.sessions,
                    crate::capacities::MOST_BY_MEMORY
                ),
            );
        }
        "global_max_connections" if rest == "-1" => {
            acc.settings.max_connections = None;
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Translated,
                "`-1` (no limit in Mosquitto): as many connections as sessions (`global_max_clients`), or as the open files and the memory allow",
            );
        }
        "mqttiumd_stored_messages_limit" => {
            use crate::stored_memory::SizeSetting;
            match SizeSetting::parse(rest) {
                Some(limit) => {
                    acc.settings.stored_messages_limit = Some(limit);
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Equivalent,
                        format!("the stored messages take at most {limit} (a percentage: of the memory, or of the file system of a `durable` store, read at the start; a size: bytes), 1,280 bytes and 960 for each receiver after the first counted with the payload, the topic and the properties of each; a new one past it is refused"),
                    );
                }
                None => acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!("{directive} expects {}", SizeSetting::EXPECTED),
                ),
            }
        }
        "mqttiumd_clean_session_messages_limit" => {
            use crate::stored_memory::SizeSetting;
            match SizeSetting::parse(rest) {
                Some(limit) => {
                    acc.settings.clean_session_messages_limit = Some(limit);
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Equivalent,
                        format!("the QoS 1 and 2 messages of the sessions that end with their connection take at most {limit} (a percentage: of the memory, read at the start; a size: bytes), 320 bytes for each receiver counted with the payload, the topic and the properties; a new one past it waits, and its publisher with it"),
                    );
                }
                None => acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!("{directive} expects {}", SizeSetting::EXPECTED),
                ),
            }
        }
        "mqttiumd_transit_messages_limit" => {
            use crate::stored_memory::SizeSetting;
            match SizeSetting::parse(rest) {
                Some(limit) => {
                    acc.settings.transit_messages_limit = Some(limit);
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Equivalent,
                        format!("the messages in transit take at most {limit} (a percentage: of the memory, read at the start; a size: bytes): a third for those that go out at QoS 0, a third for those loaded from the store to go out, and a third for the packets that arrive and are not whole; a QoS 0 message past it is dropped for the receivers it has no room for, a QoS 1 or 2 message waits in the store"),
                    );
                }
                None => acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!("{directive} expects {}", SizeSetting::EXPECTED),
                ),
            }
        }
        "max_packet_size" => match rest.parse::<u32>() {
            Ok(n) if (20..=ANNOUNCED_PACKET_BYTES).contains(&n) => {
                acc.settings.max_packet_size = Some(n);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("Maximum Packet Size {n} announced in the MQTT 5 CONNACK; a larger packet from any client closes its connection (MQTT 5: DISCONNECT 0x95), as Mosquitto"),
                );
            }
            Ok(n) if n >= 20 => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "max_packet_size {n} is above the broker's packet ceiling ({ANNOUNCED_PACKET_BYTES} bytes, a fixed limit of this version)"
                ),
            ),
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "max_packet_size must be >= 20 (as Mosquitto 2.1 requires)",
            ),
        },
        "message_size_limit" => match rest.parse::<u32>() {
            Ok(0) => {
                acc.settings.message_size_limit = None;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("no message size limit (effective ceiling {MAX_PAYLOAD_BYTES} bytes of payload)"),
                );
            }
            Ok(n) if n <= MAX_PAYLOAD_BYTES => {
                acc.settings.message_size_limit = Some(n);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    format!(
                        "payload limit {n} bytes, not announced; a larger PUBLISH is answered (v5: reason 0x97, where Mosquitto sends 0x95, which MQTT 5 does not allow there), dropped, and the client stays connected"
                    ),
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "message_size_limit `{rest}` is above the broker's payload ceiling ({MAX_PAYLOAD_BYTES} bytes, a fixed limit of this version)"
                ),
            ),
        },
        "persistent_client_expiration" | "max_keepalive" => directive_session(acc, line),
        "max_inflight_messages" => match rest.parse::<u16>() {
            Ok(n) => {
                acc.settings.capacities.exchanges = Some(n);
                let window = acc.settings.applied().window();
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    format!(
                        "window of the messages at QoS 1 and 2 = {window} (as Mosquitto; at most {MAX_WINDOW}): those a client may send before their end, announced to MQTT 5 clients as the Receive Maximum, and those an MQTT 3.1.1 client is sent; an MQTT 5 client's own Receive Maximum is its outgoing window, at most {MAX_WINDOW}",
                        MAX_WINDOW = crate::capacities::MAX_WINDOW,
                    ),
                );
            }
            Err(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "max_inflight_messages expects 0..=65535",
            ),
        },
        "max_queued_messages" => match rest.parse::<u32>() {
            Ok(n) => {
                acc.settings.max_queued_messages = n;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    if n == 0 {
                        "no per-session bound on queued QoS 1/2 messages".to_owned()
                    } else {
                        format!("an admission threshold, as Mosquitto, not a hard maximum: a new QoS 1/2 message skips a session that holds {n} + 2 x its outgoing window QoS 1/2 messages or more ({n} while offline), its publisher answered as usual and a session_queue_dropped record written; a retained replay at SUBSCRIBE is never truncated and may take a session past it, a disconnection lowers it without removing what is queued, and such a session takes no new message until it is below")
                    },
                );
            }
            Err(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "max_queued_messages expects a count",
            ),
        },
        "max_queued_bytes" => match rest.parse::<u64>() {
            Ok(0) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                "no per-session bound on queued payload bytes",
            ),
            // Mosquitto bounds the payload bytes a session has queued and
            // not yet sent; this version bounds only their number. A limit
            // asked for and not applied refuses to start.
            Ok(n) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "max_queued_bytes {n}: this version does not bound the payload bytes a session queues (only their number, max_queued_messages); set 0 or remove the line"
                ),
            ),
            Err(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "max_queued_bytes expects a count of bytes",
            ),
        },
        "check_retain_source" => match parse_bool(rest) {
            Some(value) => {
                acc.settings.check_retain_source = value;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("check_retain_source = {value}"),
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "check_retain_source expects `true` or `false`",
            ),
        },
        "max_qos" => {
            if rest == "2" {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "QoS 0, 1, and 2 supported",
                );
            } else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "only max_qos 2 is supported",
                );
            }
        }
        "retain_available" => match parse_bool(rest) {
            Some(true) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                "retained messages enabled",
            ),
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "disabling retained messages is not supported",
            ),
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
        path,
        line_no,
        directive,
        rest,
        ..
    } = *line;
    if directive == "max_keepalive" {
        let Some((max, unplain)) = crate::settings::parse_seconds(rest) else {
            return acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!("max_keepalive `{rest}` expects 0..=65535 seconds"),
            );
        };
        if unplain {
            acc.warnings
                .push(format!("max_keepalive {rest} is read as {max}"));
        }
        acc.settings.max_keepalive = max;
        return acc.record(
            path,
            line_no,
            directive,
            DirectiveStatus::Equivalent,
            if max == 0 {
                "any Keep Alive, 0 included".to_owned()
            } else {
                format!("a Keep Alive above {max} s, or 0, becomes {max} s, announced as the Server Keep Alive to an MQTT 5 client; an MQTT 3.1.1 client is refused with return code 2 (as Mosquitto); not reloaded (as Mosquitto)")
            },
        );
    }
    let Some(expiration) = crate::settings::parse_expiration(rest) else {
        return acc.record(
            path,
            line_no,
            directive,
            DirectiveStatus::Blocking,
            format!("persistent_client_expiration `{rest}` expects a positive whole number and a unit (s, h, d, w, m = 30 days, y = 365 days)"),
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
    acc.record(
        path,
        line_no,
        directive,
        DirectiveStatus::Translated,
        format!("a session outlives its connection at most {seconds}s{saturated}: an MQTT 3.1.1 Clean Session 0 session, and an MQTT 5 session whose Session Expiry Interval is longer, told in its CONNACK; the interval of a DISCONNECT is bounded too; counted while the broker is stopped within one boot, not across a reboot; restart required to change it"),
    );
}
/// Operations: logging, journal, bridges. Whether `directive` belongs to this family.
fn directive_ops(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        path,
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    let _ = (path, base_dir, line_no, rest);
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
                let p = resolve_path(base_dir, target);
                acc.events = Some(p.clone());
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    format!("JSONL journal written to {} (mode 0600)", p.display()),
                );
            } else if let Some(sink) = sink.filter(|_| target.is_empty()) {
                if !acc.sinks.contains(&sink) {
                    acc.sinks.push(sink);
                }
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    if kind == "topic" {
                        "journal records on the topics $SYS/broker/log/E, W, N and I, at QoS 0, for the clients that subscribe to them: what happens to the broker and its clients, without a record for each message whatever log_type says".to_owned()
                    } else {
                        format!("JSONL journal records to {kind}, through a bounded queue that never waits for a reader (records it cannot hold are dropped, counted and announced)")
                    },

                );
            } else if kind == "none" && target.is_empty() {
                // As Mosquitto: the destinations written before it are
                // removed; those written after it are used.
                acc.events = None;
                acc.sinks.clear();
                acc.settings.log_dest_none = true;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "no log destination: the destinations written before it are removed, those written after it are used; without one, the journal is written nowhere (neither beside the store nor to standard error)",
                );
            } else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!(
                        "log_dest `{rest}` is unsupported (supported: file PATH, stdout, stderr, syslog, topic, none)"
                    ),
                );
            }
        }
        "log_facility" => match rest.parse::<u8>() {
            Ok(n) if n <= 7 => {
                acc.log_facility = Some(FACILITY_LOCAL0 + n);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("syslog facility local{n}"),
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "log_facility expects 0..=7 (local0 to local7)",
            ),
        },
        "log_timestamp" => match parse_bool(rest) {
            Some(value) => {
                acc.settings.log_timestamp = value;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    if value {
                        "journal records carry `time`, the wall clock in RFC 3339 UTC with microseconds, \
                         a JSON member rather than a text prefix; `seq` is their order"
                    } else {
                        "journal records carry no `time` member; `seq` is their order"
                    },
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "log_timestamp expects `true` or `false`",
            ),
        },
        "log_timestamp_format" => acc.without_effect(
            line,
            "not applied: the journal's `time` is always RFC 3339 UTC with microseconds",
        ),
        "connection_messages" => match parse_bool(rest) {
            Some(value) => {
                acc.settings.connection_messages = value;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    if value {
                        "connections are journalled"
                    } else {
                        "connection records are counted, not written"
                    },
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "connection_messages expects `true` or `false`",
            ),
        },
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
                            "the $SYS topics are read every {seconds} s and sent at QoS 0, from memory; those under heap, packet/out and shared_subscriptions are not published"
                        ),
                    )
                };
                acc.record(path, line_no, directive, status, reason);
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!("sys_interval `{rest}` expects 0..=65535 seconds"),
            ),
        },
        "pid_file" => {
            let p = resolve_path(base_dir, rest);
            acc.settings.pid_file = Some(p.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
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
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                "no journal, unless a `log_type` line below asks for one",
            );
        }
        "log_type" => match rest {
            "error" | "warning" | "notice" | "information" => {
                acc.at_least_ops();
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "mapped to JSONL event level `ops`",
                );
            }
            "debug" | "all" => {
                acc.settings.log_type_none = false;
                // The detail alone: only `mqttiumd_event_level audit` asks
                // that the broker goes no further without its journal.
                if acc.event_level != Some(Level::Audit) {
                    acc.event_level = Some(Level::Detail);
                }
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "every record is written; the broker goes on without a journal file that refuses them, unlike with `mqttiumd_event_level audit`",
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
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!("unsupported log_type `{rest}`"),
            ),
        },
        "mqttiumd_events" => {
            let p = resolve_path(base_dir, rest);
            acc.events = Some(p.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("native JSONL events stream: {}", p.display()),
            );
        }
        "mqttiumd_event_level" => match rest.parse::<Level>() {
            Ok(level) => {
                acc.event_level = Some(level);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("native JSONL event level `{rest}`"),
                );
            }
            Err(()) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "mqttiumd_event_level expects `ops` or `audit`",
            ),
        },
        _ if is_of_a_bridge(directive) => {
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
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
        path,
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    let _ = (path, base_dir, line_no, rest);
    match directive {
        // Two names of one setting, as in Mosquitto.
        "persistence" | "retained_persistence" => match parse_bool(rest) {
            Some(true) => {
                acc.persistence = Some(true);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "CFG-006: mapped to Durable SQLite WAL mode (per-commit fsync/group-commit; stronger durability and different cost profile than Mosquitto periodic snapshots)",
                );
            }
            Some(false) => {
                acc.persistence = Some(false);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "DUR-001: mapped to pure in-memory Volatile mode (no disk reads, no snapshots; ignores `autosave_interval` and existing DB files)",
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!("{directive} expects `true` or `false`"),
            ),
        },
        "persistence_location" => {
            let dir = resolve_path(base_dir, rest);
            acc.persistence_location = Some(dir.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Translated,
                format!(
                    "SQLite database directory set to {} (uses mqttiumd schema, not mosquitto.db)",
                    dir.display()
                ),
            );
        }
        "persistence_file" => {
            if !is_plain_filename(rest) {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "persistence_file must be a plain filename without path separators",
                );
            } else {
                acc.persistence_file = Some(rest.to_owned());
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    format!(
                        "the store is `{rest}{STORE_SUFFIX}`; a Mosquitto `{rest}` there is never opened"
                    ),
                );
            }
        }
        "autosave_interval" => match rest.parse::<u64>() {
            Ok(secs) if secs <= 86_400 => {
                acc.autosave_interval = Some(secs);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "CFG-006: not a proven loss bound; inactive when `persistence false`, ignored in Durable mode (which commits per transaction), and mapped to periodic atomic SQLite snapshot interval when `mqttiumd_storage_mode volatile` is enabled without `persistence false`",
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "autosave_interval must be an integer 0..=86400 seconds",
            ),
        },
        // Explicit native mqttiumd extension directives:
        "mqttiumd_db" => {
            let p = resolve_path(base_dir, rest);
            acc.explicit_db = Some(p.clone());
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("native SQLite database path: {}", p.display()),
            );
        }
        "mqttiumd_existing_db" => match parse_bool(rest) {
            Some(v) => {
                acc.require_existing_db = v;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("require_existing_db = {v}"),
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "mqttiumd_existing_db expects `true` or `false`",
            ),
        },
        "mqttiumd_clock_trusted" => match parse_bool(rest) {
            Some(v) => {
                acc.settings.bounds.clock.trusted = v;
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("clock_trusted = {v}"),
                );
            }
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "mqttiumd_clock_trusted expects `true` or `false`",
            ),
        },
        "mqttiumd_storage_mode" => match rest {
            "durable" | "log" | "volatile" => {
                acc.explicit_storage_mode = Some(rest.to_owned());
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("explicit storage mode `{rest}`"),
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "mqttiumd_storage_mode expects `durable`, `log`, or `volatile`",
            ),
        },
        "mqttiumd_snapshot_interval" => match rest.parse::<u64>() {
            Ok(secs) if secs <= 86_400 => {
                acc.explicit_snapshot_interval = Some(secs);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("volatile snapshot interval = {secs}s"),
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "mqttiumd_snapshot_interval expects 0..=86400 seconds",
            ),
        },
        _ => return false,
    }
    true
}

/// mqttiumd-specific runtime directives. Whether `directive` belongs to this family.
fn directive_native(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        path,
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    let _ = (path, base_dir, line_no, rest);
    match directive {
        "mqttiumd_io_threads" => match rest.parse::<usize>() {
            Ok(n) if (0..=32).contains(&n) => {
                acc.io_threads = Some(n);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("I/O reactor threads = {n}"),
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "mqttiumd_io_threads expects 0..=32 (0: single-owner)",
            ),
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
            acc.record(
                line.path,
                line.line_no,
                directive,
                DirectiveStatus::Equivalent,
                format!("{bounds} = {value} {unit}"),
            );
        }
        _ => acc.record(
            line.path,
            line.line_no,
            directive,
            DirectiveStatus::Blocking,
            format!("{directive} expects {min}..={max} {unit}"),
        ),
    }
    true
}

/// What becomes of a listener with `protocol http_api`.
const NO_PAGE: &str = "`protocol http_api` is the web page of Mosquitto's own state, which this broker does not have: the listener is not opened";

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
                    "`{name}` before the first `listener` line of its file applies to no listener (no `port` starts the default listener)"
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
                    "socket_domain has no effect ({}): no line names a listener, and the broker serves 127.0.0.1 and ::1",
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
                "{name}: `allow_anonymous` and `listener_allow_anonymous` contradict each other (with `per_listener_settings true` both are about this listener): keep one"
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
            "{line}: no listener has `protocol websockets`, and the broker chooses the size of its other buffers"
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
            "the pinned-certificate listener (`require_certificate true` with `mqttiumd_identities`) cannot be combined with another listener"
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
                    "{name}: `{} false` would identify clients by their User Name; on the pinned-certificate listener each client is identified by its certificate (`mqttiumd_identities`): remove the line or set it true",
                    option.name()
                ));
                "refused on the pinned-certificate listener".to_owned()
            }
            (ListenerTransport::ServerOnly { .. }, true) => {
                acc.errors.push(format!(
                    "{name}: `{} true` identifies clients by their client certificate, which this listener does not ask for (only a listener with `require_certificate true` and `mqttiumd_identities` takes client certificates): remove the line or set it false",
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
                "{name}: `{line}` is not read: client certificates are checked with `cafile` and `mqttiumd_identities`"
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
                "{name}: `require_certificate true` requires `cafile` and `mqttiumd_identities` (pinned client certificates)"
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
                "{name}: `acl_file` cannot be combined with pinned client certificates (they carry their own topic policy, `mqttiumd_identities`)"
            ));
        }
        if floor == Some(TlsFloor::Tls12)
            && let Some(report) = floor_report.and_then(|report| acc.reports.get_mut(report))
        {
            report.status = DirectiveStatus::Translated;
            report.reason = "a listener that requires client certificates accepts TLS 1.3 only (the pinned-certificate profile, records 0035/0036)".to_owned();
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
                    "CFG-006: `persistence false` disables disk persistence and conflicts with non-zero `mqttiumd_snapshot_interval`"
                        .to_owned(),
                );
            }
            if acc.require_existing_db {
                acc.errors.push(
                    "CFG-006: `persistence false` disables disk persistence and conflicts with `mqttiumd_existing_db true`"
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
        acc.record(line.path, line.line_no, line.directive, status, reason);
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
                        "with `per_listener_settings true`, a `global_plugin` is about every listener, which is not supported: write `{reads}` under each `listener` instead"
                    ),
                );
            }
            // Refused until its file is read.
            acc.plugin = Some((acc.reports.len(), reads, listener));
            return refused(
                acc,
                format!(
                    "requires `plugin_opt_{reads}` below it, in the same file and under the same listener"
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
                "requires above it, in the same file and under the same listener, a `plugin` line of `mosquitto_{reads}.so` that has no file yet"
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
/// capacities and of the experimental single-owner mode.
fn resolve_connections(
    acc: &mut Accumulator,
    tls: bool,
    listeners: &[ParsedListener],
) -> Option<usize> {
    if acc.io_threads == Some(0) && tls {
        acc.errors.push(
            "mqttiumd_io_threads 0 (single-owner, experimental) does not support TLS".to_owned(),
        );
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
                    "a CONNECT that carries a user name is refused on this listener: it has no password_file and another listener verifies names (an identity is never accepted where it cannot be verified)",
                )
            } else if names_carry_rights(&scope.acl_file) {
                Some(
                    "user names are not verified on this listener scope (no password_file): any client can claim any name, and the rights the access file gives that name",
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
                "listener {} ({}): mqttiumd_tls_max_handshakes {handshakes} is above this listener's max_connections {max}: at most {max} TLS handshakes are in progress at once there",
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
    if let Some(refusal) = acc.settings.bounds.tls_handshake_refusal(any_tls) {
        acc.errors.push(refusal);
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::Limits;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-cfg-{name}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// `mqttiumd_io_threads 0` selects the single-owner mode, as
    /// `--io-threads 0` does.
    #[test]
    fn io_threads_zero_is_the_single_owner_mode() {
        let dir = temp_dir("io-threads-zero");
        let conf = dir.join("mosquitto.conf");
        fs::write(
            &conf,
            "listener 1884 127.0.0.1\nallow_anonymous true\nmqttiumd_io_threads 0\n",
        )
        .unwrap();
        let (report, parsed) = check_file(&conf).unwrap();
        assert!(report.ok, "unexpected errors: {:?}", report.errors);
        assert_eq!(parsed.unwrap().io_threads, Some(0));
        fs::write(
            &conf,
            "listener 1884 127.0.0.1\nallow_anonymous true\nmqttiumd_io_threads 33\n",
        )
        .unwrap();
        let (report, _) = check_file(&conf).unwrap();
        assert!(!report.ok);
    }

    #[test]
    fn valid_loopback_mosquitto_conf_parses_with_explicit_classifications() {
        let dir = temp_dir("valid-loopback");
        let conf = dir.join("mosquitto.conf");
        fs::write(
            &conf,
            "\
# Loopback Mosquitto profile
listener 1884 127.0.0.1
protocol mqtt
allow_anonymous true
max_connections 512
persistence true
persistence_location ./data
persistence_file broker.sqlite
autosave_interval 30
log_dest file ./events.jsonl
log_type notice
mqttiumd_io_threads 4
",
        )
        .unwrap();
        let (report, parsed) = check_file(&conf).unwrap();
        assert!(report.ok, "unexpected errors: {:?}", report.errors);
        let parsed = parsed.unwrap();
        assert_eq!(parsed.listeners.len(), 1);
        assert_eq!(parsed.listeners[0].port, 1884);
        assert_eq!(
            parsed.listeners[0].bind,
            BindTo::Address("127.0.0.1".parse().unwrap())
        );
        assert_eq!(parsed.connections, Some(512));
        assert_eq!(parsed.storage_mode, StorageMode::Durable);
        // `persistence_file` names Mosquitto's file: the store adds a suffix.
        assert_eq!(
            parsed.db.unwrap(),
            dir.join("./data/broker.sqlite.mqttiumd.sqlite")
        );
        assert_eq!(parsed.events.unwrap(), dir.join("./events.jsonl"));
        assert_eq!(parsed.event_level, Level::Ops);
        assert_eq!(parsed.io_threads, Some(4));
        assert!(
            report
                .reports
                .iter()
                .any(|r| r.directive == "persistence" && r.status == DirectiveStatus::Translated)
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn unknown_and_unsafe_directives_block_without_silent_degradation() {
        let dir = temp_dir("blocking");

        // 1. Unknown directives (CFG-001), including removed options.
        let unknown = dir.join("unknown.conf");
        fs::write(
            &unknown,
            "listener 1883 127.0.0.1\nallow_anonymous true\nfrobnicate 1\nmqttiumd_delivery_shards 2\n",
        )
        .unwrap();
        let (rep, parsed) = check_file(&unknown).unwrap();
        assert!(!rep.ok);
        assert!(parsed.is_none());
        assert!(
            rep.reports
                .iter()
                .any(|r| r.directive == "frobnicate" && r.status == DirectiveStatus::Blocking)
        );
        assert!(rep.reports.iter().any(|r| {
            r.directive == "mqttiumd_delivery_shards" && r.status == DirectiveStatus::Blocking
        }));

        // Every line of a bridge is said to be one, not only its first.
        let bridge = dir.join("bridge.conf");
        let lines = "connection up\naddress 192.0.2.1\ntopic # both 0\nremote_username u\nremote_password p\ncleansession true\ntry_private true\nbridge_attempt_unsubscribe false\n";
        fs::write(&bridge, lines).unwrap();
        let (rep, _) = check_file(&bridge).unwrap();
        let said: Vec<_> = rep.reports.iter().map(|r| r.reason.as_str()).collect();
        assert_eq!(said.len(), lines.lines().count());
        assert!(
            said.iter().all(|reason| reason.contains("bridging")),
            "{said:?}"
        );

        // 2. A password file that cannot be read refuses the configuration;
        // several listeners are not refused.
        let multi = dir.join("multi.conf");
        fs::write(
            &multi,
            "listener 1883 127.0.0.1\nlistener 1884 127.0.0.1\npassword_file /etc/pw\n",
        )
        .unwrap();
        let (rep, parsed) = check_file(&multi).unwrap();
        assert!(!rep.ok);
        assert!(parsed.is_none());
        assert!(
            rep.reports
                .iter()
                .all(|r| r.directive != "listener" || r.status != DirectiveStatus::Blocking)
        );

        // 7. Contradictions with `persistence false` are refused.
        for (name, body) in [
            (
                "pf_durable.conf",
                "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\nmqttiumd_storage_mode durable\n",
            ),
            (
                "pf_snap.conf",
                "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\nmqttiumd_snapshot_interval 15\n",
            ),
            (
                "pf_existing.conf",
                "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\nmqttiumd_existing_db true\n",
            ),
        ] {
            let p = dir.join(name);
            fs::write(&p, body).unwrap();
            let (rep, parsed) = check_file(&p).unwrap();
            assert!(!rep.ok, "{name} must be refused");
            assert!(parsed.is_none());
        }

        let _ = fs::remove_dir_all(&dir);
    }

    /// `log_type` says what is written. That nothing goes on without its
    /// record is asked by `mqttiumd_event_level audit` alone, wherever the
    /// two stand.
    #[test]
    fn log_type_asks_for_the_detail_and_the_native_level_for_the_guarantee() {
        let dir = temp_dir("log-type");
        let conf = dir.join("mosquitto.conf");
        for (lines, level) in [
            ("log_type notice", Level::Ops),
            ("log_type debug", Level::Detail),
            ("log_type all", Level::Detail),
            ("log_type all\nlog_type error", Level::Detail),
            ("log_type error\nlog_type all", Level::Detail),
            ("mqttiumd_event_level audit", Level::Audit),
            ("mqttiumd_event_level audit\nlog_type all", Level::Audit),
            ("log_type all\nmqttiumd_event_level audit", Level::Audit),
            ("mqttiumd_event_level audit\nlog_type error", Level::Audit),
        ] {
            let text = format!("listener 1884 127.0.0.1\nallow_anonymous true\n{lines}\n");
            fs::write(&conf, text).unwrap();
            let (report, parsed) = check_file(&conf).unwrap();
            assert!(report.ok, "{lines}: {report:?}");
            assert_eq!(parsed.unwrap().event_level, level, "{lines}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistence_false_ignores_autosave_interval_and_requires_no_db_path() {
        let dir = temp_dir("pf-autosave");
        let conf = dir.join("mosquitto.conf");
        fs::write(
            &conf,
            "\
listener 1886 127.0.0.1
allow_anonymous true
persistence false
autosave_interval 30
log_dest file ./events.jsonl
",
        )
        .unwrap();
        let (rep, parsed) = check_file(&conf).unwrap();
        assert!(rep.ok, "errors: {:?}", rep.errors);
        let parsed = parsed.unwrap();
        assert_eq!(
            parsed.storage_mode,
            StorageMode::Volatile {
                snapshot_interval: None
            }
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn include_dir_loads_conf_files_in_lexicographical_order_and_volatile_mode_translates() {
        let dir = temp_dir("include");
        let inc = dir.join("conf.d");
        fs::create_dir_all(&inc).unwrap();
        fs::write(
            inc.join("01-base.conf"),
            "mqttiumd_storage_mode volatile\nautosave_interval 15\n",
        )
        .unwrap();
        fs::write(
            inc.join("02-net.conf"),
            "listener 1885 127.0.0.1\nallow_anonymous true\n",
        )
        .unwrap();
        fs::write(inc.join("ignored.txt"), "not a conf file\n").unwrap();
        let main = dir.join("main.conf");
        fs::write(
            &main,
            "include_dir conf.d\nmqttiumd_db ./state.sqlite\nmqttiumd_events ./ev.jsonl\n",
        )
        .unwrap();
        let (rep, parsed) = check_file(&main).unwrap();
        assert!(rep.ok, "errors: {:?}", rep.errors);
        let parsed = parsed.unwrap();
        assert_eq!(parsed.listeners[0].port, 1885);
        assert_eq!(
            parsed.storage_mode,
            StorageMode::Volatile {
                snapshot_interval: Some(Duration::from_secs(15))
            }
        );
        let _ = fs::remove_dir_all(&dir);
    }

    // --- L17 slice E ---

    fn statuses(report: &ConfigReport) -> Vec<(String, DirectiveStatus)> {
        report
            .reports
            .iter()
            .map(|r| (r.directive.clone(), r.status))
            .collect()
    }

    fn check(dir: &Path, name: &str, body: &str) -> (ConfigReport, Option<ParsedConfig>) {
        let conf = dir.join(name);
        fs::write(&conf, body).unwrap();
        check_file(&conf).unwrap()
    }

    /// `log_timestamp` decides whether journal records carry `time` (on
    /// without it, as in Mosquitto); `log_timestamp_format` is accepted and
    /// not applied, and the start says that the time stays RFC 3339 UTC.
    #[test]
    fn log_timestamp_is_applied_and_its_format_is_not() {
        let dir = temp_dir("log-timestamp");
        for (directive, carried) in [
            ("", true),
            ("log_timestamp true\n", true),
            ("log_timestamp false\n", false),
        ] {
            let (report, parsed) = check(
                &dir,
                "m.conf",
                &format!(
                    "listener 1883 127.0.0.1\nallow_anonymous true\n{directive}log_timestamp_format %Y-%m-%dT%H:%M:%S\n"
                ),
            );
            assert!(report.ok, "{:?}", report.errors);
            assert_eq!(
                parsed.unwrap().settings.log_timestamp,
                carried,
                "{directive:?}"
            );
            let format = report
                .reports
                .iter()
                .find(|r| r.directive == "log_timestamp_format")
                .unwrap();
            assert_eq!(format.status, DirectiveStatus::Translated);
            assert!(report.warnings.iter().any(|w| w.contains("not applied")));
            assert!(
                format.reason.contains("not applied") && format.reason.contains("RFC 3339 UTC"),
                "{}",
                format.reason
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Every directive of the common files has a status; none blocks.
    #[test]
    fn the_common_directives_start_with_their_status() {
        let dir = temp_dir("common-directives");
        let (report, parsed) = check(
            &dir,
            "m.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\npid_file {d}/m.pid\nlog_dest stdout\nlog_dest stderr\nlog_dest syslog\nlog_facility 5\nlog_timestamp true\nlog_timestamp_format %Y-%m-%dT%H:%M:%S\nconnection_messages false\nsys_interval 10\nmax_queued_messages 3\nmax_queued_bytes 0\ncheck_retain_source false\nmax_inflight_messages 20\nmessage_size_limit 65536\nmax_packet_size 65536\nlog_type all\n",
                d = dir.display()
            ),
        );
        assert!(report.ok, "{:?} {:?}", report.errors, statuses(&report));
        use DirectiveStatus::{Equivalent, Translated};
        let expected = [
            ("pid_file", Equivalent),
            ("log_dest", Translated),
            ("log_facility", Equivalent),
            ("log_timestamp", Translated),
            ("log_timestamp_format", Translated),
            ("connection_messages", Equivalent),
            ("sys_interval", Translated),
            ("max_queued_messages", Equivalent),
            ("max_queued_bytes", Equivalent),
            ("check_retain_source", Equivalent),
            ("max_inflight_messages", Translated),
            ("message_size_limit", Translated),
            ("max_packet_size", Equivalent),
        ];
        let got = statuses(&report);
        for (directive, status) in expected {
            assert!(
                got.iter().any(|(d, s)| d == directive && *s == status),
                "{directive}: {got:?}"
            );
        }
        let parsed = parsed.unwrap();
        assert_eq!(
            parsed.sinks,
            [
                Target::Stdout,
                Target::Stderr,
                Target::syslog(FACILITY_LOCAL0 + 5)
            ]
        );
        let settings = &parsed.settings;
        assert_eq!(settings.pid_file, Some(dir.join("m.pid")));
        assert!(!settings.connection_messages);
        assert_eq!(settings.max_queued_messages, 3);
        assert!(!settings.check_retain_source);
        assert_eq!(settings.capacities.exchanges, Some(20));
        assert_eq!(settings.message_size_limit, Some(65_536));
        assert_eq!(settings.max_packet_size, Some(65_536));
        // No store and no file named: the journal goes to the sinks.
        assert_eq!(parsed.journal_file(), None);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A line of an ordinary file that asks for what this broker does starts
    /// it. One that changes nothing though it asks for something is said at
    /// the start; one that asks for what the broker does not do is refused
    /// with its reason.
    #[test]
    fn a_line_that_asks_for_what_the_broker_does_is_accepted() {
        use DirectiveStatus::{Blocking, Equivalent, Translated};
        let dir = temp_dir("lines-already-true");
        for (line, status, reason) in [
            ("set_tcp_nodelay true", Equivalent, "on every connection"),
            ("set_tcp_nodelay 1", Equivalent, "on every connection"),
            ("set_tcp_nodelay false", Translated, "all the same"),
            ("set_tcp_nodelay yes", Blocking, "`true` or `false`"),
            ("queue_qos0_messages false", Equivalent, "is not kept"),
            (
                "queue_qos0_messages true",
                Blocking,
                "keeps no QoS 0 message",
            ),
            ("queue_qos0_messages 1", Blocking, "keeps no QoS 0 message"),
            ("allow_duplicate_messages 0", Equivalent, "one copy"),
            ("allow_duplicate_messages true", Translated, "all the same"),
            ("upgrade_outgoing_qos false", Equivalent, "the lower of"),
            ("upgrade_outgoing_qos true", Blocking, "the lower of"),
            ("use_username_as_clientid false", Equivalent, "ClientID"),
            ("use_username_as_clientid true", Blocking, "ClientID"),
            ("autosave_on_changes false", Equivalent, "not counted"),
            (
                "autosave_on_changes true",
                Translated,
                "before it is acknowledged",
            ),
            (
                "disable_client_cert_date_checks false",
                Equivalent,
                "are checked",
            ),
            (
                "disable_client_cert_date_checks true",
                Blocking,
                "always checks",
            ),
            ("enable_control_api false", Equivalent, "no `$CONTROL`"),
            ("enable_control_api true", Blocking, "no `$CONTROL`"),
            ("proxy_protocol_v2_require_tls false", Equivalent, "PROXY"),
            ("proxy_protocol_v2_require_tls true", Blocking, "PROXY"),
            ("max_inflight_bytes 0", Equivalent, "no such bound"),
            (
                "max_inflight_bytes 1000",
                Blocking,
                "`max_inflight_messages`",
            ),
            ("max_inflight_bytes many", Blocking, "number of bytes"),
            ("memory_limit 0", Equivalent, "no such bound"),
            ("memory_limit 1000000", Blocking, "whole memory"),
            ("max_topic_alias 0", Equivalent, "Topic Alias Maximum 0"),
            ("max_topic_alias 10", Equivalent, "Topic Alias Maximum 10"),
            ("max_topic_alias 65536", Blocking, "0..=65535"),
            ("max_topic_alias_broker 0", Equivalent, "without an alias"),
            ("max_topic_alias_broker 10", Translated, "without an alias"),
            ("packet_buffer_size 4096", Translated, "4096 bytes"),
            ("packet_buffer_size 255", Blocking, "256..=65535"),
            ("websockets_log_level 0", Translated, "`log_type`"),
            ("retry_interval 20", Translated, "as in Mosquitto 2.1"),
            ("dhparamfile dh.pem", Translated, "as in Mosquitto 2.1"),
            ("crlfile crl.pem", Translated, "no client certificate"),
            ("capath certs", Translated, "no client certificate"),
            (
                "require_certificate false",
                Equivalent,
                "no client certificate",
            ),
            ("log_type subscribe", Translated, "names a subscription"),
            ("log_type unsubscribe", Translated, "names a subscription"),
            ("log_type websockets", Translated, "as all the others"),
            ("log_type none", Equivalent, "no journal"),
            ("log_type internal", Blocking, "unsupported log_type"),
            (
                "retained_persistence maybe",
                Blocking,
                "retained_persistence expects",
            ),
        ] {
            let (report, parsed) = check(
                &dir,
                "m.conf",
                &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{line}\n"),
            );
            assert_eq!(report.ok, status != Blocking, "{line}: {:?}", report.errors);
            assert_eq!(parsed.is_some(), report.ok, "{line}");
            let name = line.split(' ').next().unwrap();
            let got = report.reports.iter().find(|r| r.directive == name).unwrap();
            assert_eq!(got.status, status, "{line}: {}", got.reason);
            assert!(got.reason.contains(reason), "{line}: {}", got.reason);
            assert_eq!(
                report
                    .warnings
                    .iter()
                    .any(|w| w.contains(name) || w.contains(line)),
                status == Translated,
                "{line}: {:?}",
                report.warnings
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// `crlfile` and `capath` serve to check client certificates: a listener
    /// that asks for them would lose their effect, and is refused.
    #[test]
    fn a_list_of_revoked_certificates_is_never_passed_over() {
        let dir = temp_dir("revoked-certificates");
        for line in ["crlfile crl.pem", "capath certs"] {
            let name = line.split(' ').next().unwrap();
            let named = |texts: &[String]| texts.iter().any(|text| text.contains(name));
            let tls =
                "listener 8883 127.0.0.1\nallow_anonymous true\ncertfile s.pem\nkeyfile k.pem\n";
            let (report, _) = check(&dir, "m.conf", &format!("{tls}{line}\n"));
            assert!(report.ok && named(&report.warnings), "{:?}", report.errors);
            let pinned = "listener 8883 127.0.0.1\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
            for body in [
                format!("{pinned}{line}\n"),
                pinned.replace("certfile", &format!("{line}\ncertfile")),
                // It would belong to no listener.
                format!("{line}\nlistener 1883 127.0.0.1\n"),
            ] {
                let (report, parsed) = check(&dir, "m.conf", &body);
                assert!(parsed.is_none() && named(&report.errors), "{body}");
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// `log_type none` takes back what the lines above it ask for; one below
    /// it asks again. The destinations are left as written.
    #[test]
    fn log_type_none_takes_back_the_lines_above_it() {
        let own = "listener 1883\nlog_dest stdout\n";
        for (lines, none, level) in [
            ("log_type none\n", true, None),
            ("log_type all\nlog_type none\n", true, None),
            (
                "log_type all\nlog_type none\nlog_type error\n",
                false,
                Some(Level::Ops),
            ),
            (
                "log_type none\nlog_type subscribe\n",
                false,
                Some(Level::Ops),
            ),
            (
                "log_type none\nlog_type debug\n",
                false,
                Some(Level::Detail),
            ),
            (
                "mqttiumd_event_level audit\nlog_type none\nlog_type all\n",
                false,
                Some(Level::Audit),
            ),
        ] {
            let parsed = accepted("log-type-none", &format!("{own}{lines}"));
            assert_eq!(parsed.settings.log_type_none, none, "{lines}");
            assert_eq!(parsed.sinks, [Target::Stdout], "{lines}");
            if let Some(level) = level {
                assert_eq!(parsed.event_level, level, "{lines}");
            }
        }
    }

    /// `socket_domain` leaves a listener the addresses of one family. An
    /// address of the other one is refused, as is a line that no listener
    /// started here would read; a broker without a listener of its own serves
    /// both loopback addresses all the same, as Mosquitto does.
    #[test]
    fn a_listener_binds_one_family() {
        let bind = |lines: &str| accepted("family", lines).listeners[0].bind.clone();
        let at = |ip: &str| BindTo::Address(ip.parse().unwrap());
        let host = |family| BindTo::Host("localhost".to_owned(), Some(family));
        assert_eq!(bind("listener 1884\nsocket_domain ipv4\n"), at("0.0.0.0"));
        assert_eq!(bind("listener 1884\nsocket_domain ipv6\n"), at("::"));
        assert_eq!(bind("socket_domain ipv6\nport 1884\n"), at("::"));
        assert_eq!(
            bind("listener 1884 localhost\nsocket_domain ipv4\n"),
            host(Family::Ipv4)
        );
        assert_eq!(
            bind("listener 1884 127.0.0.1\nsocket_domain ipv4\n"),
            at("127.0.0.1")
        );
        let (report, parsed) = parse("family-local", "socket_domain ipv4\n");
        assert_eq!(parsed.unwrap().listeners[0].bind, BindTo::Loopback);
        assert!(
            report.warnings[0].contains("no effect"),
            "{:?}",
            report.warnings
        );
        for (lines, why) in [
            (
                "listener 1884 127.0.0.1\nsocket_domain ipv6\n",
                "its address is",
            ),
            (
                "socket_domain ipv4\nlistener 1884\n",
                "applies to no listener",
            ),
        ] {
            let report = refused("family-refused", lines);
            assert!(
                report.errors.iter().any(|e| e.contains(why)),
                "{:?}",
                report.errors
            );
        }
        refused("family-unknown", "listener 1884\nsocket_domain unix\n");
    }

    /// `log_type subscribe` keeps the level that another line asks for,
    /// before it or after it.
    #[test]
    fn log_type_subscribe_lowers_no_level() {
        let dir = temp_dir("log-type-subscribe");
        for (lines, level) in [
            ("log_type subscribe\n", Level::Ops),
            ("log_type debug\nlog_type subscribe\n", Level::Detail),
            ("log_type unsubscribe\nlog_type all\n", Level::Detail),
        ] {
            let (_, parsed) = check(
                &dir,
                "m.conf",
                &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{lines}"),
            );
            assert_eq!(parsed.unwrap().event_level, level, "{lines:?}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// `retained_persistence` is another name of `persistence`: the last of
    /// the two lines decides.
    #[test]
    fn retained_persistence_is_persistence() {
        let dir = temp_dir("retained-persistence");
        for (lines, durable) in [
            ("retained_persistence true\n", true),
            ("retained_persistence false\n", false),
            ("persistence false\nretained_persistence true\n", true),
            ("retained_persistence true\npersistence false\n", false),
        ] {
            let (report, parsed) = check(
                &dir,
                "m.conf",
                &format!(
                    "listener 1883 127.0.0.1\nallow_anonymous true\npersistence_location {}\n{lines}",
                    dir.display()
                ),
            );
            assert!(report.ok, "{lines:?}: {:?}", report.errors);
            assert_eq!(
                parsed.unwrap().storage_mode == StorageMode::Durable,
                durable,
                "{lines:?}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// `max_connections` belongs to the listener it follows (a listener
    /// setting in Mosquitto); the broker's bound is their sum.
    #[test]
    fn max_connections_is_a_listener_setting() {
        let dir = temp_dir("max-connections");
        let (report, parsed) = check(
            &dir,
            "m.conf",
            "listener 1883 127.0.0.1\nmax_connections 5\nallow_anonymous true\n",
        );
        assert!(report.ok, "{:?}", statuses(&report));
        let parsed = parsed.unwrap();
        assert_eq!(parsed.listeners[0].max_connections, Some(5));
        assert_eq!(parsed.connections, Some(5));
        let (_, parsed) = check(
            &dir,
            "n.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\n",
        );
        assert_eq!(parsed.unwrap().listeners[0].max_connections, None);
        let _ = fs::remove_dir_all(&dir);
    }

    /// `protocol websockets` and `websockets_origin` belong to the listener
    /// they follow; the size of a request is one for all.
    #[test]
    fn a_websocket_listener_asks_what_its_lines_say() {
        let dir = temp_dir("websockets");
        let start = "listener 1883 127.0.0.1\nallow_anonymous true\n";
        let websocket = |lines: &str| {
            let (report, parsed) = check(&dir, "w.conf", &format!("{start}{lines}"));
            assert!(report.ok, "{lines}: {:?}", statuses(&report));
            let listeners = parsed.unwrap().listeners;
            let asked = listeners.into_iter().map(|listener| listener.websocket);
            (asked.collect::<Vec<_>>(), report)
        };
        let asks = |request_bytes, origins: &[&str]| {
            Some(WebSocket {
                request_bytes,
                origins: origins.iter().map(|&origin| origin.to_owned()).collect(),
            })
        };
        assert_eq!(websocket("").0, [None]);
        assert_eq!(websocket("protocol mqtt\n").0, [None]);
        assert_eq!(websocket("protocol websockets\n").0, [asks(4_096, &[])]);
        // The origins may come first, and the size from any place in the file.
        let (asked, _) = websocket(
            "websockets_origin https://a\nprotocol websockets\nwebsockets_origin https://b:8443\n\
             listener 1884\nprotocol websockets\nlistener 1885\nwebsockets_headers_size 65535\n",
        );
        let both = asks(65_535, &["https://a", "https://b:8443"]);
        assert_eq!(asked, [both, asks(65_535, &[]), None]);
        assert_eq!(
            websocket("protocol websockets\npacket_buffer_size 256\n")
                .1
                .warnings,
            [""; 0]
        );
        let (asked, report) = websocket("websockets_origin https://a\npacket_buffer_size 256\n");
        assert_eq!(asked, [None]);
        let mut lines = report.reports.iter();
        let origin = lines.find(|r| r.directive == "websockets_origin");
        assert!(origin.unwrap().reason.contains("no effect"), "{origin:?}");
        let [origin, size] = &report.warnings[..] else {
            panic!("{:?}", report.warnings);
        };
        assert!(origin.starts_with("websockets_origin https://a: no effect"));
        assert!(size.starts_with("packet_buffer_size 256: no listener"));
        for (line, why) in [
            ("protocol mqtt-sn", "`mqtt` or `websockets`"),
            ("packet_buffer_size 255", "256..=65535"),
            (
                "websockets_headers_size 65536",
                "websockets_headers_size must",
            ),
            ("http_dir /srv", "web server"),
        ] {
            let (report, _) = check(&dir, "x.conf", &format!("{start}{line}\n"));
            assert!(!report.ok, "{line}");
            let last = report.reports.last().unwrap();
            assert_eq!(last.status, DirectiveStatus::Blocking, "{line}");
            assert!(last.reason.contains(why), "{line}: {}", last.reason);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// `protocol http_api` is the web page of Mosquitto's own state, which its
    /// Docker image opens on port 9883: the listener is not opened, the start
    /// says so, and the others serve.
    #[test]
    fn a_listener_of_the_web_page_is_not_opened() {
        let dir = temp_dir("web-page");
        let mqtt = "listener 1883\nallow_anonymous true\n";
        for (lines, port) in [
            // The file of the image of Mosquitto 2.1.
            (
                "listener 9883\nprotocol http_api\nhttp_dir /usr/share/mosquitto/dashboard\n",
                9883,
            ),
            // In the other order, with files that nobody reads.
            (
                "listener 9884 127.0.0.1\nhttp_dir /srv\ncertfile /absent\nkeyfile /absent\nprotocol http_api\n",
                9884,
            ),
        ] {
            for text in [format!("{mqtt}{lines}"), format!("{lines}{mqtt}")] {
                let (report, parsed) = check(&dir, "page.conf", &text);
                assert!(report.ok, "{text}: {report:?}");
                let served: Vec<u16> = parsed.unwrap().listeners.iter().map(|on| on.port).collect();
                assert_eq!(served, [1883], "{text}");
                let [warning] = &report.warnings[..] else {
                    panic!("{text}: {:?}", report.warnings);
                };
                assert!(
                    warning.starts_with(&format!("listener {port} (")),
                    "{warning}"
                );
                assert!(warning.contains("is not opened"), "{warning}");
                for directive in ["listener", "http_dir"] {
                    let line = report
                        .reports
                        .iter()
                        .rfind(|r| r.directive == directive && r.reason.contains("not opened"));
                    let line = line.unwrap_or_else(|| panic!("{directive}: {report:?}"));
                    assert_eq!(line.status, DirectiveStatus::Translated);
                }
            }
        }
        // The last `protocol` of a listener is its own.
        let (report, parsed) = check(
            &dir,
            "page.conf",
            &format!("{mqtt}protocol http_api\nprotocol mqtt\n"),
        );
        assert!(report.ok && report.warnings.is_empty(), "{report:?}");
        assert_eq!(parsed.unwrap().listeners.len(), 1);
        // Nobody could connect; and the files of a listener that serves MQTT
        // are asked of a web server.
        for (text, why) in [
            (
                "listener 9883\nprotocol http_api\n".to_owned(),
                "no listener serves MQTT",
            ),
            ("protocol http_api\n".to_owned(), "no listener serves MQTT"),
            (
                format!("protocol http_api\n{mqtt}"),
                "applies to no listener",
            ),
        ] {
            let (report, parsed) = check(&dir, "page.conf", &text);
            assert!(!report.ok && parsed.is_none(), "{text}");
            assert!(
                report.errors.iter().any(|e| e.contains(why)),
                "{text}: {report:?}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn max_topic_alias_is_a_listener_setting() {
        let dir = temp_dir("max-topic-alias");
        let first = "listener 1883 127.0.0.1\nallow_anonymous true\n";
        let maxima = |lines: &str| {
            let (report, parsed) = check(&dir, "a.conf", &format!("{first}{lines}"));
            let listeners = parsed.filter(|_| report.ok).map(|parsed| parsed.listeners);
            listeners.map(|all| {
                all.iter()
                    .map(|one| one.max_topic_alias)
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(maxima(""), Some(vec![None]));
        assert_eq!(
            maxima("max_topic_alias 0\nlistener 1884 127.0.0.1\nmax_topic_alias 65535\n"),
            Some(vec![Some(0), Some(65_535)])
        );
        assert_eq!(
            maxima("max_topic_alias 4\nlistener 1884 127.0.0.1\n"),
            Some(vec![Some(4), None])
        );
        for refused in ["-1", "65536", "ten", ""] {
            assert_eq!(maxima(&format!("max_topic_alias {refused}\n")), None);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// `global_max_clients` bounds the connections: as many as the sessions
    /// where `max_connections` is not set (or `-1`), and never more, with a
    /// warning that names both. Its `-1` is the broker's default.
    #[test]
    fn global_max_clients_bounds_the_connections() {
        let dir = temp_dir("global-max-clients");
        let limits = |lines: &str| {
            let (report, parsed) = check(
                &dir,
                "g.conf",
                &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{lines}"),
            );
            assert!(report.ok, "{lines}: {:?}", report.errors);
            let parsed = parsed.unwrap();
            (
                parsed.settings.applied().capacities.sessions,
                Limits::of(parsed.connections, &parsed.settings.applied().capacities).connections,
                report.warnings,
            )
        };
        let unset = Limits::unset(&Capacities::DEFAULT).connections;
        let default = Capacities::DEFAULT.sessions;
        assert_eq!(limits(""), (default, unset, vec![]));
        assert_eq!(limits("global_max_clients -1\n"), (default, unset, vec![]));
        assert_eq!(limits("max_connections -1\n"), (default, unset, vec![]));
        assert_eq!(limits("global_max_clients 5\n"), (5, 5, vec![]));
        assert_eq!(
            limits("global_max_clients 5\nmax_connections 3\n"),
            (5, 3, vec![])
        );
        let (sessions, connections, warnings) = limits("global_max_clients 5\nmax_connections 9\n");
        assert_eq!((sessions, connections), (5, 5));
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        for directive in ["global_max_clients", "max_connections"] {
            assert!(warnings[0].contains(directive), "{warnings:?}");
        }
        assert_eq!(
            limits("global_max_clients 9000\nmax_connections 9000\n"),
            (9_000, 9_000, vec![])
        );
        // The smaller of the two holds, whatever the order.
        for (lines, connections) in [
            ("global_max_connections 7\n", 7),
            ("global_max_connections 7\nmax_connections 9\n", 7),
            ("max_connections 5\nglobal_max_connections 7\n", 5),
            ("max_connections 5\nglobal_max_connections -1\n", 5),
            ("global_max_connections -1\n", unset),
        ] {
            assert_eq!(limits(lines), (default, connections, vec![]), "{lines}");
        }
        // Not written, the sessions are those of the start, which lowers the
        // connections to them.
        assert_eq!(
            limits("global_max_connections 5000\n"),
            (default, 5_000, vec![])
        );
        let (started, warning) = Limits::new(5_000).within_sessions(&Capacities::DEFAULT);
        assert_eq!(started.connections, 4_096);
        assert!(warning.is_some_and(|warning| warning.contains("global_max_clients")));
        let (report, parsed) = check(
            &dir,
            "g.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\nmqttiumd_max_stored_messages 80\nmqttiumd_max_wills 11\n",
        );
        assert!(!report.ok && parsed.is_none());
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Mosquitto's own bounds (`max_packet_size` at least 20) and this
    /// version's ceiling of 1 MiB refuse to start, naming it.
    #[test]
    fn limits_above_the_ceiling_or_below_mosquittos_floor_refuse() {
        let dir = temp_dir("limits-refused");
        for line in [
            "max_packet_size 0",
            "max_packet_size 19",
            "max_packet_size 2000000",
            "message_size_limit 2000000",
            "log_dest dlt",
            "max_inflight_messages 70000",
            // Mosquitto bounds queued bytes; this version does not.
            "max_queued_bytes 1",
        ] {
            let (report, parsed) = check(
                &dir,
                "l.conf",
                &format!("listener 1883 127.0.0.1\nallow_anonymous true\n{line}\n"),
            );
            assert!(!report.ok && parsed.is_none(), "{line} must refuse");
        }
        let (report, parsed) = check(
            &dir,
            "l.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\nmessage_size_limit 1048576\nmax_packet_size 1048584\n",
        );
        assert!(report.ok, "{:?}", statuses(&report));
        assert_eq!(parsed.unwrap().settings.message_size_limit, Some(1_048_576));
        let _ = fs::remove_dir_all(&dir);
    }

    /// The Debian package's default file starts unmodified: its log file is
    /// the journal, its store lives in `persistence_location`.
    #[test]
    fn the_debian_default_conf_starts() {
        let dir = temp_dir("debian");
        fs::create_dir_all(dir.join("conf.d")).unwrap();
        fs::write(dir.join("conf.d/README"), "not a conf file\n").unwrap();
        let (report, parsed) = check(
            &dir,
            "mosquitto.conf",
            &format!(
                "# Place your local configuration in /etc/mosquitto/conf.d/\n\npersistence true\npersistence_location {d}/lib/\n\nlog_dest file {d}/log/mosquitto.log\n\ninclude_dir {d}/conf.d\n",
                d = dir.display()
            ),
        );
        assert!(report.ok, "{:?} {:?}", report.errors, statuses(&report));
        let parsed = parsed.unwrap();
        assert_eq!(parsed.db, Some(dir.join("lib/mqttiumd.sqlite")));
        assert_eq!(parsed.journal_file(), Some(dir.join("log/mosquitto.log")));
        assert!(parsed.sinks.is_empty());
        assert_eq!(parsed.settings.max_queued_messages, 1_000);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Without `log_dest`, a store's journal goes beside it; without a
    /// store either, to standard error (no file, no sink named).
    #[test]
    fn the_journal_goes_beside_the_store_or_to_standard_error() {
        let dir = temp_dir("journal-default");
        let (_, parsed) = check(
            &dir,
            "s.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {}/\n",
                dir.display()
            ),
        );
        let parsed = parsed.unwrap();
        assert_eq!(
            parsed.journal_file(),
            Some(dir.join("mqttiumd.events.jsonl"))
        );
        let (_, parsed) = check(
            &dir,
            "v.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\npersistence false\n",
        );
        let parsed = parsed.unwrap();
        assert_eq!(parsed.journal_file(), None);
        assert!(parsed.sinks.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    /// The start-up report warns where any client can claim any user name
    /// and the claim carries rights (no listener verifies names and the
    /// access file has a `user` section or a `%u` pattern), and of a
    /// password file any user may read (world-readable only, as Mosquitto
    /// 2.1.4); neither refuses a start.
    #[test]
    fn the_report_warns_of_unverified_names_and_world_readable_files() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("warnings");
        let acl = dir.join("acl");
        fs::write(&acl, "pattern read sensors/#\npattern read %u/#\n").unwrap();
        let (report, _) = check(
            &dir,
            "acl.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\nacl_file {}\n",
                acl.display()
            ),
        );
        let patterns: Vec<_> = report
            .warnings
            .iter()
            .filter(|w| w.contains("does not contain '%c' or '%u'"))
            .collect();
        assert_eq!(patterns.len(), 1, "{:?}", report.warnings);
        assert!(patterns[0].contains("sensors/#"));
        // A `%u` pattern: a claimed name carries rights.
        assert!(
            report.warnings.iter().any(|w| w.contains("not verified")),
            "{:?}",
            report.warnings
        );
        // Without an access file, or with one that names no user and has
        // no `%u` pattern, a claimed name gives nothing: no warning, a
        // development listener on the loopback included.
        let (report, _) = check(
            &dir,
            "a.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\n",
        );
        assert!(report.ok);
        assert!(
            !report.warnings.iter().any(|w| w.contains("not verified")),
            "{:?}",
            report.warnings
        );
        for (rules, warned) in [
            ("topic read public/#\npattern read %c/#\n", false),
            ("user alice\ntopic read alice/#\n", true),
            ("pattern write users/%u/#\n", true),
        ] {
            fs::write(&acl, rules).unwrap();
            let (report, _) = check(
                &dir,
                "u.conf",
                &format!(
                    "listener 1883\nallow_anonymous true\nacl_file {}\n",
                    acl.display()
                ),
            );
            assert!(report.ok, "{rules}");
            assert_eq!(
                report
                    .warnings
                    .iter()
                    .filter(|w| w.contains("any client can claim any name"))
                    .count(),
                usize::from(warned),
                "{rules}: {:?}",
                report.warnings
            );
        }
        let passwd = dir.join("passwd");
        fs::write(&passwd, "").unwrap();
        for (mode, warned) in [(0o644, true), (0o640, false), (0o600, false)] {
            fs::set_permissions(&passwd, fs::Permissions::from_mode(mode)).unwrap();
            let (report, _) = check(
                &dir,
                "p.conf",
                &format!(
                    "listener 1883 127.0.0.1\npassword_file {}\n",
                    passwd.display()
                ),
            );
            assert_eq!(
                report.warnings.iter().any(|w| w.contains("world readable")),
                warned,
                "{mode:o}: {:?}",
                report.warnings
            );
            assert!(!report.warnings.iter().any(|w| w.contains("not verified")));
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// The store's files with a mode wider than 0600 are made 0600 and
    /// named with their former mode; a narrower one, and a file beside the
    /// store that is not one of its files, are left as they are.
    #[test]
    fn store_files_wider_than_0600_are_tightened() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("store-modes");
        let db = dir.join("s.sqlite");
        let files = [
            ("s.sqlite", 0o644, true),
            ("s.sqlite-wal", 0o660, true),
            ("s.sqlite.writer-lock", 0o604, true),
            ("s.sqlite.mlog", 0o400, false),
            ("s.sqlite.mlog.next", 0o600, false),
            ("s.sqlite.backup", 0o644, false),
        ];
        for (name, mode, _) in files {
            fs::write(dir.join(name), b"x").unwrap();
            fs::set_permissions(dir.join(name), fs::Permissions::from_mode(mode)).unwrap();
        }
        let modes = tighten_store_files(&db);
        assert!(modes.warnings.is_empty(), "{:?}", modes.warnings);
        let want: Vec<(PathBuf, u32)> = files
            .iter()
            .filter(|(_, _, tightened)| *tightened)
            .map(|(name, mode, _)| (dir.join(name), *mode))
            .collect();
        assert_eq!(modes.tightened, want);
        for (name, mode, tightened) in files {
            let now = fs::metadata(dir.join(name)).unwrap().permissions().mode() & 0o7777;
            assert_eq!(now, if tightened { 0o600 } else { mode }, "{name}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// A store file the broker cannot change (it is not its owner: here
    /// the database is a link to a world-readable file of another user)
    /// keeps its mode and its world-readable warning. Not run as root,
    /// who can change any file.
    #[test]
    fn a_store_file_of_another_owner_keeps_its_warning() {
        use std::os::unix::fs::MetadataExt;
        let me = nix::unistd::geteuid().as_raw();
        if me == 0 {
            return;
        }
        let Some(other) = ["/etc/hostname", "/etc/os-release", "/etc/passwd"]
            .into_iter()
            .map(Path::new)
            .find(|path| {
                fs::metadata(path).is_ok_and(|meta| {
                    meta.is_file() && meta.uid() != me && meta.mode() & 0o004 != 0
                })
            })
        else {
            return;
        };
        let before = fs::metadata(other).unwrap().mode() & 0o7777;
        let dir = temp_dir("store-modes-other");
        let db = dir.join("s.sqlite");
        std::os::unix::fs::symlink(other, &db).unwrap();
        let modes = tighten_store_files(&db);
        assert!(modes.tightened.is_empty(), "{:?}", modes.tightened);
        assert_eq!(modes.warnings.len(), 1, "{:?}", modes.warnings);
        assert!(
            modes.warnings[0].contains("world readable")
                && modes.warnings[0].contains(&db.display().to_string()),
            "{:?}",
            modes.warnings
        );
        assert_eq!(fs::metadata(other).unwrap().mode() & 0o7777, before);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A Mosquitto database where Mosquitto would read it is reported and
    /// never opened: the store has a name of its own, and the file is
    /// left as it was.
    #[test]
    fn mosquitto_db_found_not_read() {
        let dir = temp_dir("mosquitto-db");
        let found = dir.join("mosquitto.db");
        let bytes = b"\x00\xb5\x00mosquitto db fixture".to_vec();
        fs::write(&found, &bytes).unwrap();
        let (report, parsed) = check(
            &dir,
            "p.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {}/\n",
                dir.display()
            ),
        );
        assert!(report.ok, "a Mosquitto database never refuses a start");
        let found_lines = |report: &ConfigReport| {
            report
                .warnings
                .iter()
                .filter(|w| w.contains("is not read"))
                .count()
        };
        assert_eq!(found_lines(&report), 1, "{:?}", report.warnings);
        let parsed = parsed.unwrap();
        assert_eq!(parsed.settings.mosquitto_db, Some(found.clone()));
        assert_ne!(parsed.db.as_deref(), Some(found.as_path()));
        assert_eq!(fs::read(&found).unwrap(), bytes);
        // `persistence_file` names Mosquitto's file; the store adds a suffix.
        let (report, parsed) = check(
            &dir,
            "q.conf",
            &format!(
                "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {}/\npersistence_file mosquitto.db\n",
                dir.display()
            ),
        );
        assert_eq!(found_lines(&report), 1);
        assert_eq!(
            parsed.unwrap().db,
            Some(dir.join("mosquitto.db.mqttiumd.sqlite"))
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// `use_identity_as_username` and `use_subject_as_username` as
    /// Mosquitto 2.1.4 reads them: `false`, its default, changes nothing
    /// where it means what the listener does; `true` has no effect on a
    /// listener without TLS. On a TLS listener without client certificates
    /// `true` would identify clients by a certificate this broker does not
    /// ask for, and on the pinned-certificate listener `false` would
    /// identify them by their User Name: both refuse, saying why.
    #[test]
    fn certificate_identity_settings_are_read_as_mosquitto_reads_them() {
        let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
        let server_only = "listener 8883\ncertfile s.pem\nkeyfile k.pem\n";
        let plain = "listener 1883\nallow_anonymous true\n";
        for option in ["use_identity_as_username", "use_subject_as_username"] {
            for (name, body) in [
                ("plain-false", format!("{plain}{option} false\n")),
                ("plain-true", format!("{plain}{option} true\n")),
                ("tls-false", format!("{server_only}{option} false\n")),
                ("pinned-true", format!("{pinned}{option} true\n")),
                (
                    "pinned-false-true",
                    format!("{pinned}{option} false\nuse_identity_as_username true\n"),
                ),
            ] {
                let parsed = accepted(&format!("{option}-{name}"), &body);
                let pinned_listener =
                    matches!(parsed.listeners[0].transport, ListenerTransport::Pinned(_));
                assert_eq!(
                    pinned_listener,
                    name.starts_with("pinned"),
                    "{option}-{name}"
                );
            }
            let report = refused(
                &format!("{option}-tls-true"),
                &format!("{server_only}{option} true\n"),
            );
            assert!(
                report.errors.iter().any(|e| e.contains(option)
                    && e.contains("client certificate")
                    && e.contains("require_certificate true")),
                "{option}: {:?}",
                report.errors
            );
            let report = refused(
                &format!("{option}-pinned-false"),
                &format!("{pinned}{option} false\n"),
            );
            assert!(
                report
                    .errors
                    .iter()
                    .any(|e| e.contains(option) && e.contains("User Name")),
                "{option}: {:?}",
                report.errors
            );
        }
    }

    /// `use_identity_as_username` or `use_subject_as_username` before the
    /// first `listener` line, without `port`, applies to the default
    /// listener, which is not started: refused like the other settings
    /// written there, whatever the kind of the first listener and the
    /// value. With `port`, the default listener is started and plain: the
    /// line is accepted and changes nothing there.
    #[test]
    fn certificate_identity_settings_before_the_first_listener_are_not_lost() {
        let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
        let server_only = "listener 8883\ncertfile s.pem\nkeyfile k.pem\n";
        let plain = "listener 1883\nallow_anonymous true\n";
        for option in ["use_identity_as_username", "use_subject_as_username"] {
            for value in ["true", "false"] {
                for (kind, first) in [("plain", plain), ("tls", server_only), ("pinned", pinned)] {
                    let name = format!("{option}-{value}-before-{kind}");
                    let report = refused(&name, &format!("{option} {value}\n{first}"));
                    assert!(
                        report
                            .errors
                            .iter()
                            .any(|e| e.contains(&format!("`{option}` before the first `listener`"))),
                        "{name}: {:?}",
                        report.errors
                    );
                }
                for (kind, first) in [("plain", plain), ("tls", server_only)] {
                    let parsed = accepted(
                        &format!("{option}-{value}-with-port-before-{kind}"),
                        &format!("port 1884\nallow_anonymous true\n{option} {value}\n{first}"),
                    );
                    assert_eq!(parsed.listeners.len(), 2);
                }
            }
        }
    }

    /// Access files that differ across listeners: `check-config` reports
    /// the refusal the start gives, with the same message.
    #[test]
    fn access_files_that_differ_are_refused_by_check_config_as_at_start() {
        let dir = temp_dir("acl-differ");
        let acl = dir.join("acl");
        fs::write(&acl, "topic readwrite #\n").unwrap();
        let (report, parsed) = check(
            &dir,
            "differ.conf",
            &format!(
                "per_listener_settings true\nlistener 1883 127.0.0.1\nallow_anonymous true\nacl_file {}\nlistener 1884 127.0.0.1\nallow_anonymous true\n",
                acl.display()
            ),
        );
        let message = "listener port 1883 (address 127.0.0.1) has acl_file";
        assert!(!report.ok, "{:?}", report.errors);
        assert!(parsed.is_none());
        assert!(
            report.errors.iter().any(|e| e.starts_with(message)
                && e.contains("every listener must have the same acl_file")),
            "{:?}",
            report.errors
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// One name for the store: `mqttiumd.sqlite` without `persistence_file`,
    /// `NAME.mqttiumd.sqlite` with `persistence_file NAME`, in
    /// `persistence_location` or, without one, in the working directory.
    #[test]
    fn the_store_has_one_name_with_or_without_a_location() {
        let dir = temp_dir("store-name");
        let head = "listener 1883 127.0.0.1\nallow_anonymous true\npersistence true\n";
        let located = format!("persistence_location {}/\n", dir.display());
        for (name, tail, store) in [
            ("located", located.clone(), dir.join("mqttiumd.sqlite")),
            (
                "located-named",
                format!("{located}persistence_file broker.db\n"),
                dir.join("broker.db.mqttiumd.sqlite"),
            ),
            ("working", String::new(), PathBuf::from("mqttiumd.sqlite")),
            (
                "working-named",
                "persistence_file broker.db\n".to_owned(),
                PathBuf::from("broker.db.mqttiumd.sqlite"),
            ),
        ] {
            let (_, parsed) = check(&dir, &format!("{name}.conf"), &format!("{head}{tail}"));
            assert_eq!(parsed.unwrap().db, Some(store), "{name}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// The 2.1 plugin form of the password and access files is read as
    /// the old directives: the same status for the same file.
    #[test]
    fn the_plugin_form_reads_as_the_old_directives() {
        let dir = temp_dir("plugin-form");
        for (old, plugin, option) in [
            (
                "password_file",
                "mosquitto_password_file.so",
                "plugin_opt_password_file",
            ),
            ("acl_file", "mosquitto_acl_file.so", "plugin_opt_acl_file"),
        ] {
            let file = dir.join("f");
            fs::write(&file, "").unwrap();
            let (old_report, _) = check(
                &dir,
                "o.conf",
                &format!(
                    "listener 1883 127.0.0.1\nallow_anonymous true\n{old} {}\n",
                    file.display()
                ),
            );
            let (new_report, _) = check(
                &dir,
                "n.conf",
                &format!(
                    "listener 1883 127.0.0.1\nallow_anonymous true\nplugin /usr/lib/aarch64-linux-gnu/mosquitto/{plugin}\n{option} {}\n",
                    file.display()
                ),
            );
            let status = |report: &ConfigReport, directive: &str| {
                report
                    .reports
                    .iter()
                    .find(|r| r.directive == directive)
                    .map(|r| r.status)
            };
            assert_eq!(
                status(&new_report, "plugin"),
                Some(DirectiveStatus::Equivalent)
            );
            // The option is recorded under the directive it is read as.
            let _ = option;
            assert_eq!(status(&new_report, old), status(&old_report, old));
            assert_eq!(new_report.ok, old_report.ok);
        }
        // Any other plugin is refused.
        let (report, _) = check(
            &dir,
            "x.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\nplugin /usr/lib/x/mosquitto_dynamic_security.so\n",
        );
        assert!(!report.ok);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A password or access file in the plugin form belongs to one listener,
    /// that of its `plugin` line: a file where it could belong to another one,
    /// to every one, or come beside a second one is refused.
    #[test]
    fn a_plugin_and_its_file_stand_together_under_one_listener() {
        let dir = temp_dir("plugin-listener");
        fs::create_dir(dir.join("inc")).unwrap();
        let own = "per_listener_settings true\n";
        let (a, b) = ("listener 1884 127.0.0.1\n", "listener 1885 127.0.0.1\n");
        for (old, other) in [("password_file", "acl_file"), ("acl_file", "password_file")] {
            for name in ["f", "g"] {
                fs::write(dir.join(name), "").unwrap();
            }
            let plugin = format!("plugin /usr/lib/mosquitto/mosquitto_{old}.so\n");
            let other = format!("plugin /usr/lib/mosquitto/mosquitto_{other}.so\n");
            let (option, plain) = (format!("plugin_opt_{old} f\n"), format!("{old} g\n"));
            fs::write(dir.join("inc").join("a.conf"), &option).unwrap();
            let together = "in the same file and under the same listener";
            // The file, and the reason of its refusal; or the listeners that
            // have the plugin's file.
            for (body, expected) in [
                (format!("{own}{a}{plugin}{option}"), Ok(vec![1884])),
                (format!("{own}{a}{plugin}{option}{b}"), Ok(vec![1884])),
                (format!("{own}{a}{b}{plugin}{option}"), Ok(vec![1885])),
                (format!("{plugin}{a}{option}{b}"), Ok(vec![1884, 1885])),
                (
                    format!("global_{plugin}{a}{b}{option}"),
                    Ok(vec![1884, 1885]),
                ),
                (
                    format!("{own}{a}{plain}{b}{plugin}{option}"),
                    Ok(vec![1885]),
                ),
                (format!("{own}{a}{plugin}{b}{option}"), Err(together)),
                (
                    format!("{own}{a}{b}global_{plugin}{option}"),
                    Err("under each `listener`"),
                ),
                (format!("{own}{a}{plugin}{other}{option}{b}"), Err(together)),
                (format!("{own}{a}{other}{option}{b}"), Err(together)),
                (format!("{own}{a}{plugin}{b}"), Err(together)),
                (format!("{own}{a}{option}{b}"), Err(together)),
                (
                    format!("{own}{a}{plugin}{option}{option}{b}"),
                    Err(together),
                ),
                (
                    format!("{own}{a}{plugin}include_dir inc\n{b}"),
                    Err(together),
                ),
                (
                    format!("{own}{a}{plugin}{option}{plugin}{option}{b}"),
                    Err("given twice"),
                ),
                (
                    format!("{own}{a}{plain}{plugin}{option}{b}"),
                    Err("given twice"),
                ),
                (
                    format!("{own}{a}{plugin}{option}{plain}{b}"),
                    Err("given twice"),
                ),
                (format!("{plugin}{option}{a}{plain}"), Err("given twice")),
                (format!("{plugin}{own}{a}{option}{b}"), Err("must precede")),
            ] {
                let (report, parsed) = check(&dir, "m.conf", &body);
                let Err(reason) = expected else {
                    // Access files that differ between listeners are refused
                    // in every form.
                    let differ = report
                        .errors
                        .iter()
                        .any(|e| e.contains("the same acl_file"));
                    if old == "acl_file" && differ {
                        assert_eq!(expected.map(|given| given.len()), Ok(1), "{body}");
                        let mut lines = report.reports.iter();
                        assert!(
                            lines.all(|r| r.status != DirectiveStatus::Blocking),
                            "{body}"
                        );
                        continue;
                    }
                    let parsed = parsed.unwrap_or_else(|| {
                        panic!("{body}{:?} {:?}", report.errors, report.reports)
                    });
                    let file = Some(dir.join("f"));
                    let given = parsed.listeners.iter().filter(|listener| {
                        let rules = &listener.security;
                        rules.password_file == file || rules.acl_file == file
                    });
                    let given: Vec<u16> = given.map(|listener| listener.port).collect();
                    assert_eq!(Ok(given), expected, "{body}");
                    continue;
                };
                assert!(parsed.is_none(), "{body}");
                let mut refusals = report.reports.iter();
                assert!(
                    refusals.any(|r| r.status == DirectiveStatus::Blocking
                        && r.reason.contains(reason)),
                    "{body}{:?}",
                    report.reports
                );
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    // --- L17 slice D ---

    fn parse(name: &str, body: &str) -> (ConfigReport, Option<ParsedConfig>) {
        let dir = temp_dir(name);
        let conf = dir.join("mosquitto.conf");
        fs::write(&conf, body).unwrap();
        let result = check_file(&conf).unwrap();
        let _ = fs::remove_dir_all(&dir);
        result
    }

    fn accepted(name: &str, body: &str) -> ParsedConfig {
        let (report, parsed) = parse(name, body);
        assert!(
            report.ok,
            "{name}: {:?} {:?}",
            report.errors, report.reports
        );
        parsed.unwrap()
    }

    fn refused(name: &str, body: &str) -> ConfigReport {
        let (report, parsed) = parse(name, body);
        assert!(!report.ok && parsed.is_none(), "{name} was accepted");
        report
    }

    /// A comment after a value changes nothing where Mosquitto does not read
    /// it: the line has the status and the reason of the bare one, served or
    /// refused.
    #[test]
    fn a_comment_after_a_value_changes_nothing() {
        let lines = [
            "allow_anonymous true",
            "allow_duplicate_messages true",
            "allow_zero_length_clientid true",
            "autosave_interval 30",
            "autosave_on_changes false",
            "check_retain_source true",
            "connection_messages true",
            "disable_client_cert_date_checks true",
            "enable_control_api false",
            "global_max_clients 100",
            "global_max_connections 100",
            "listener 1884",
            "listener 1884 127.0.0.1",
            "listener_allow_anonymous true",
            "log_dest stdout",
            "log_facility 5",
            "log_timestamp true",
            "log_type error",
            "max_connections 10",
            "max_inflight_bytes 0",
            "max_inflight_messages 20",
            "max_keepalive 120",
            "max_packet_size 1000",
            "max_qos 1",
            "max_queued_bytes 0",
            "max_queued_messages 1000",
            "max_topic_alias 10",
            "max_topic_alias_broker 10",
            "memory_limit 0",
            "message_size_limit 1000",
            "packet_buffer_size 4096",
            "per_listener_settings true",
            "persistence false",
            "persistent_client_expiration 1d",
            "port 1884",
            "protocol mqtt",
            "proxy_protocol_v2_require_tls false",
            "queue_qos0_messages true",
            "require_certificate false",
            "retain_available false",
            "retained_persistence false",
            "set_tcp_nodelay true",
            "socket_domain ipv4",
            "sys_interval 0",
            "upgrade_outgoing_qos false",
            "use_identity_as_username false",
            "use_subject_as_username false",
            "use_username_as_clientid false",
            "websockets_headers_size 4096",
            "websockets_log_level 0",
        ];
        for name in COMMENT_ALLOWED {
            assert!(
                lines.iter().any(|l| l.split(' ').next() == Some(name)),
                "{name} is not played"
            );
        }
        let said = |line: &str| {
            let (report, _) = parse("comment", &format!("listener 1883\n{line}\n"));
            let of_line: Vec<_> = report
                .reports
                .into_iter()
                .filter(|r| r.line == 2)
                .map(|r| (r.status, r.reason))
                .collect();
            assert!(!of_line.is_empty(), "{line}");
            (of_line, report.warnings)
        };
        let off = accepted("comment-off", "listener 1883\nsys_interval 0 # none\n");
        assert_eq!(off.settings.sys_interval, 0);
        for line in lines {
            for comment in [" # why", "   #why", " #", " # one # two"] {
                assert_eq!(
                    said(&format!("{line}{comment}")),
                    said(line),
                    "{line}{comment}"
                );
            }
        }
    }

    /// Where Mosquitto reads the line to its end, `#` is a character of the
    /// value; and it is one inside a word.
    #[test]
    fn a_comment_is_part_of_a_value_that_is_a_whole_line() {
        let open = "listener 1884\nallow_anonymous true\n";
        let dir = temp_dir("comment-kept");
        let journal = dir.join("a # b.log");
        let parsed = accepted(
            "comment-path",
            &format!(
                "{open}persistence true\npersistence_location data # 1/\nlog_dest file {}\n",
                journal.display()
            ),
        );
        assert_eq!(parsed.events.unwrap(), journal);
        let tab = format!("{open}log_dest file\t{}\n", journal.display());
        assert_eq!(accepted("comment-tab", &tab).events.unwrap(), journal);
        assert!(
            parsed
                .db
                .as_ref()
                .unwrap()
                .to_str()
                .unwrap()
                .contains("data # 1"),
            "{:?}",
            parsed.db
        );
        for line in [
            "allow_anonymous # true",
            "allow_anonymous true# why",
            "allow_anonymous true yes # why",
            "accept_protocol_versions 4 # not 3",
            "mqttiumd_io_threads 2 # why",
        ] {
            refused("comment-refused", &format!("listener 1884\n{line}\n"));
        }
    }

    /// With `per_listener_settings true`, a rule belongs to the listener that
    /// its own file names last, by `listener`, `port` or `bind_address`, as in
    /// Mosquitto 2.1.4 on the same files. A rule of no listener is refused, as
    /// there; so is `per_listener_settings false` after `true`, which Mosquitto
    /// does not follow.
    #[test]
    fn a_rule_belongs_to_the_listener_that_its_file_names_last() {
        for open in ["allow_anonymous true\n", "listener_allow_anonymous true\n"] {
            entered_by_a_rule_of_its_listener(open);
        }
    }

    /// Who enters with the line `open` at each place of a file.
    fn entered_by_a_rule_of_its_listener(open: &str) {
        let own = "per_listener_settings true\n";
        let a = "listener 1884 127.0.0.1\n";
        let b = "listener 1885 127.0.0.1\n";
        let default = "port 1885\nbind_address 127.0.0.1\n";
        let files: [&[&str]; 4] = [&[], &[open], &[a, open], &[b]];
        // The main file, the included ones, and the ports that anonymous
        // clients enter: none of them, where the start is refused.
        for (main, included, expected) in [
            (
                format!("{own}{a}port 1885\n{open}"),
                files[0],
                Some(&[1885][..]),
            ),
            (
                format!("{own}{a}bind_address 127.0.0.1\n{open}"),
                files[0],
                Some(&[1883]),
            ),
            (format!("{own}{default}{open}{a}"), files[0], Some(&[1885])),
            (format!("{own}{a}{open}{default}"), files[0], Some(&[1884])),
            (format!("{own}{a}include_dir inc\n"), files[1], None),
            (
                format!("{own}{default}{a}include_dir inc\n"),
                files[1],
                None,
            ),
            (
                format!("{own}{b}include_dir inc\n"),
                files[2],
                Some(&[1884]),
            ),
            (
                format!("{own}{a}include_dir inc\n{open}"),
                files[3],
                Some(&[1884]),
            ),
            (
                format!("{own}per_listener_settings false\n{a}{open}{b}"),
                files[0],
                None,
            ),
            (
                format!("per_listener_settings false\n{own}{a}{open}{b}"),
                files[0],
                Some(&[1884]),
            ),
            (format!("{own}{own}{a}{open}{b}"), files[0], Some(&[1884])),
        ] {
            let dir = temp_dir("rule-of-its-listener");
            fs::create_dir(dir.join("inc")).unwrap();
            fs::write(dir.join("inc").join("a.conf"), included.concat()).unwrap();
            let (report, parsed) = check(&dir, "m.conf", &main);
            let entered = parsed.map(|parsed| -> Vec<u16> {
                let listeners = parsed.listeners.iter().zip(&parsed.auth);
                listeners
                    .filter(|(_, rules)| rules.allow_anonymous)
                    .map(|(listener, _)| listener.port)
                    .collect()
            });
            assert_eq!(
                entered.as_deref(),
                expected,
                "{main}{included:?} {:?} {:?}",
                report.errors,
                report.reports
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// With `per_listener_settings true`, every rule whose file names no
    /// listener above it is refused, in an included file as in the main one,
    /// whether or not `port` starts the default listener, and so is the limit
    /// of a listener that does not start.
    #[test]
    fn a_rule_whose_file_names_no_listener_is_refused() {
        let own = "per_listener_settings true\n";
        let a = "listener 1884 127.0.0.1\n";
        let default = "port 1885\nbind_address 127.0.0.1\n";
        let dir = temp_dir("rule-of-no-listener");
        fs::create_dir(dir.join("inc")).unwrap();
        fs::write(dir.join("p"), "").unwrap();
        let inc = "include_dir inc\n";
        for line in SECURITY_RULES {
            let value = match line {
                "allow_anonymous" | "allow_zero_length_clientid" => "true",
                _ => "p",
            };
            let rule = format!("{line} {value}\n");
            fs::write(dir.join("inc").join("a.conf"), &rule).unwrap();
            for main in [
                format!("{own}{a}{inc}"),
                format!("{own}{default}{a}{inc}"),
                format!("{own}{rule}{default}"),
                format!("{own}{rule}{a}"),
            ] {
                let (report, parsed) = check(&dir, "m.conf", &main);
                assert!(parsed.is_none(), "{main}{rule}");
                let refusal = report.reports.iter().find(|r| r.directive == line);
                assert!(
                    refusal.is_some_and(|r| r.status == DirectiveStatus::Blocking
                        && r.reason.contains("above it in the same file")),
                    "{main}{rule}{refusal:?}"
                );
            }
        }
        fs::write(dir.join("inc").join("a.conf"), "max_connections 5\n").unwrap();
        for (main, starts) in [
            (format!("{own}{a}{inc}"), false),
            (format!("max_connections 5\n{a}"), false),
            (format!("max_connections -1\n{a}"), true),
            (format!("max_topic_alias 5\n{a}"), false),
            (format!("{default}max_topic_alias 5\n{a}"), true),
            (format!("{default}{a}{inc}"), true),
            (format!("{default}max_connections 5\n{a}"), true),
        ] {
            let (report, parsed) = check(&dir, "m.conf", &main);
            assert_eq!(parsed.is_some(), starts, "{main}{:?}", report.errors);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Several listeners, plain TCP on every interface and TLS without
    /// client certificate, each with what it binds and its floor.
    #[test]
    fn several_listeners_plain_off_loopback_and_tls_without_client_certificate() {
        let parsed = accepted(
            "several",
            "listener 1883\nallow_anonymous true\nlistener 8883 192.0.2.7\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\ntls_version tlsv1.2\nlistener 8884\ncertfile s.pem\nkeyfile k.pem\nrequire_certificate false\nlistener 8885\ncertfile s.pem\nkeyfile k.pem\ntls_version tlsv1.3\nlistener 1884 localhost\n",
        );
        let shape: Vec<_> = parsed
            .listeners
            .iter()
            .map(|l| {
                let floor = match &l.transport {
                    ListenerTransport::Plain => None,
                    ListenerTransport::ServerOnly { floor, .. } => Some(*floor),
                    ListenerTransport::Pinned(_) => panic!("pinned"),
                };
                (l.port, l.bind.clone(), floor)
            })
            .collect();
        assert_eq!(
            shape,
            [
                (1883, BindTo::Every, None),
                (
                    8883,
                    BindTo::Address("192.0.2.7".parse().unwrap()),
                    Some(TlsFloor::Tls12)
                ),
                (8884, BindTo::Every, Some(TlsFloor::Tls12)),
                (8885, BindTo::Every, Some(TlsFloor::Tls13)),
                (1884, BindTo::Host("localhost".to_owned(), None), None),
            ]
        );
        // `allow_anonymous` is the broker's without per_listener_settings.
        assert!(
            parsed
                .listeners
                .iter()
                .all(|l| l.security.allow_anonymous == Some(true))
        );
    }

    /// The defaults: no listener is Mosquitto's local-only mode (loopback,
    /// anonymous); a listener or `port` turns anonymous access off unless
    /// written; `port` and `listener` together give two listeners.
    #[test]
    fn listener_defaults_follow_mosquitto() {
        let local = accepted("local-only", "persistence false\n");
        assert_eq!(local.listeners.len(), 1);
        assert_eq!(local.listeners[0].bind, BindTo::Loopback);
        assert_eq!(local.listeners[0].port, 1883);
        assert_eq!(local.listeners[0].security.allow_anonymous, Some(true));
        assert_eq!(
            local.listeners[0].security.allow_zero_length_clientid,
            Some(true)
        );
        assert_eq!(
            local.listeners[0].security.auto_id_prefix.as_deref(),
            Some("auto-")
        );

        let bare = accepted("bare", "listener 1883\n");
        assert_eq!(bare.listeners[0].bind, BindTo::Every);
        assert_eq!(bare.listeners[0].security.allow_anonymous, Some(false));

        let both = accepted("port-and-listener", "port 1884\nlistener 8883 127.0.0.1\n");
        let ports: Vec<_> = both
            .listeners
            .iter()
            .map(|l| (l.port, l.bind.clone()))
            .collect();
        assert_eq!(
            ports,
            [
                (1884, BindTo::Every),
                (8883, BindTo::Address("127.0.0.1".parse().unwrap()))
            ]
        );
        let bound = accepted("bind-address", "bind_address 127.0.0.1\n");
        assert_eq!(bound.listeners[0].port, 1883);
    }

    /// `per_listener_settings true` scopes the security settings to the
    /// listener they follow; without it the last one applies everywhere;
    /// it must precede them.
    #[test]
    fn per_listener_anonymous_scoped() {
        let parsed = accepted(
            "per-listener",
            "per_listener_settings true\nlistener 21904 127.0.0.1\nallow_anonymous true\nallow_zero_length_clientid false\nlistener 21905 127.0.0.1\nallow_anonymous false\nauto_id_prefix pfx-\n",
        );
        let scopes: Vec<_> = parsed
            .listeners
            .iter()
            .map(|l| {
                (
                    l.security.allow_anonymous,
                    l.security.allow_zero_length_clientid,
                    l.security.auto_id_prefix.clone(),
                )
            })
            .collect();
        assert_eq!(
            scopes,
            [
                (Some(true), Some(false), Some("auto-".to_owned())),
                (Some(false), Some(true), Some("pfx-".to_owned())),
            ]
        );
        let global = accepted(
            "global",
            "listener 21904 127.0.0.1\nallow_anonymous true\nlistener 21905 127.0.0.1\nallow_anonymous false\n",
        );
        assert!(
            global
                .listeners
                .iter()
                .all(|l| l.security.allow_anonymous == Some(false))
        );
        let late = refused(
            "late",
            "allow_anonymous true\nper_listener_settings true\nlistener 1883\n",
        );
        assert!(late.reports.iter().any(
            |r| r.directive == "per_listener_settings" && r.status == DirectiveStatus::Blocking
        ));
        // `false` changes no scope, wherever it is.
        accepted(
            "late-false",
            "allow_anonymous true\nper_listener_settings false\nlistener 1883\n",
        );
    }

    /// Every mix of `per_listener_settings`, `allow_anonymous` before and
    /// after the listeners, and `listener_allow_anonymous`: who gets in
    /// without a User Name, as Mosquitto 2.1.4 decides it on the same files.
    /// A listener's own line goes before the broker's; without a line it is
    /// closed. Two lines about one listener that contradict each other are
    /// refused, where Mosquitto keeps the last.
    #[test]
    fn a_listener_of_its_own_mind_on_anonymous_clients() {
        const VALUES: [Option<bool>; 3] = [None, Some(false), Some(true)];
        let line = |name: &str, value: Option<bool>| {
            value.map_or_else(String::new, |value| format!("{name} {value}\n"))
        };
        let contradict = |a: Option<bool>, b: Option<bool>| a.is_some() && b.is_some() && a != b;
        let dir = temp_dir("own-anonymous");
        let mut started = 0;
        for mix in 0..3_usize.pow(6) {
            let value = |place: u32| VALUES[mix / 3_usize.pow(place) % 3];
            let (scoped, before) = (value(0), value(1));
            let (first, after_first) = (value(2), value(3));
            let (second, after_second) = (value(4), value(5));
            let body = [
                line("per_listener_settings", scoped),
                line("allow_anonymous", before),
                "listener 1883 127.0.0.1\n".to_owned(),
                line("listener_allow_anonymous", first),
                line("allow_anonymous", after_first),
                "listener 1884 127.0.0.1\n".to_owned(),
                line("listener_allow_anonymous", second),
                line("allow_anonymous", after_second),
            ]
            .concat();
            let expected = if scoped == Some(true) {
                (before.is_none()
                    && !contradict(first, after_first)
                    && !contradict(second, after_second))
                .then(|| [first.or(after_first), second.or(after_second)])
            } else {
                let broker = after_second.or(after_first).or(before);
                Some([first.or(broker), second.or(broker)])
            }
            .map(|listeners| listeners.map(|value| value == Some(true)));
            let (report, parsed) = check(&dir, "m.conf", &body);
            let got = parsed.map(|parsed| {
                assert_eq!(parsed.auth.len(), 2);
                [0, 1].map(|index| {
                    let open = parsed.auth[index].allow_anonymous;
                    assert_eq!(parsed.listeners[index].security.allow_anonymous, Some(open));
                    open
                })
            });
            assert_eq!(got, expected, "{body}{:?}", report.errors);
            started += usize::from(got.is_some());
        }
        // 486 without `per_listener_settings true`, and 7 mixes of 9 on each
        // of two listeners with it.
        assert_eq!(started, 486 + 49);
        let _ = fs::remove_dir_all(&dir);
    }

    /// `listener_allow_anonymous` belongs to the listener that it follows:
    /// refused without one, or when two lines of a listener contradict each
    /// other. The report of an `allow_anonymous false` speaks of the
    /// listeners that it decides for.
    #[test]
    fn listener_allow_anonymous_needs_its_listener() {
        for (body, reason) in [
            ("listener_allow_anonymous true\n", "follows the `listener`"),
            (
                "listener_allow_anonymous true\nlistener 1883\n",
                "follows the `listener`",
            ),
            (
                "listener_allow_anonymous false\nport 1883\n",
                "follows the `listener`",
            ),
            (
                "listener 1883\nlistener_allow_anonymous yes\n",
                "`true` or `false`",
            ),
            (
                "listener 1883\nlistener_allow_anonymous false\nlistener_allow_anonymous true\n",
                "says the contrary",
            ),
            (
                "listener 1883\nlistener_allow_anonymous true\nlistener_allow_anonymous false\n",
                "says the contrary",
            ),
        ] {
            let report = refused("own-anonymous-refused", body);
            assert!(
                report.reports.iter().any(|r| {
                    r.directive == "listener_allow_anonymous"
                        && r.status == DirectiveStatus::Blocking
                        && r.reason.contains(reason)
                }),
                "{body}: {:?}",
                report.reports
            );
        }
        let port = accepted(
            "own-anonymous-port",
            "port 1883\nlistener_allow_anonymous 1\n",
        );
        assert_eq!(port.listeners[0].security.allow_anonymous, Some(true));

        let said = |body: &str| -> Vec<String> {
            accepted("own-anonymous-said", body)
                .reports
                .into_iter()
                .filter(|r| r.directive.ends_with("allow_anonymous"))
                .map(|r| r.reason)
                .collect()
        };
        let open = "listener 1883\nlistener_allow_anonymous true\n";
        let one = said(&format!("allow_anonymous false\n{open}"));
        assert!(one[0].contains("each listener has its own"), "{one:?}");
        assert!(one[1].contains("accepted on this listener"), "{one:?}");
        let two = said(&format!("allow_anonymous false\n{open}listener 1884\n"));
        assert!(two[0].contains("no client can connect"), "{two:?}");
        let closed = said("allow_anonymous true\nlistener 1883\nlistener_allow_anonymous false\n");
        assert!(closed[1].contains("no client can connect"), "{closed:?}");
    }

    /// A pinned-certificate listener takes no anonymous client: its own line
    /// decides, not the broker's.
    #[test]
    fn a_pinned_listener_reads_its_own_anonymous_line() {
        let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
        accepted(
            "pinned-own-false",
            &format!("allow_anonymous true\n{pinned}listener_allow_anonymous false\n"),
        );
        let report = refused(
            "pinned-own-true",
            &format!("allow_anonymous false\n{pinned}listener_allow_anonymous true\n"),
        );
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.contains("cannot be combined with pinned client certificates")),
            "{:?}",
            report.errors
        );
    }

    /// `accept_protocol_versions`: each list of Mosquitto's own test that
    /// leaves a version this broker serves starts it, whatever the order and
    /// the blanks, and says that MQTT 3.1 is not served when it is asked for.
    #[test]
    fn the_versions_that_a_listener_accepts() {
        for (list, v311, v5) in [
            ("3,4,5", true, true),
            ("5,4,3", true, true),
            ("3 ,4, 5", true, true),
            (",   3   ,    4  ,   5    ", true, true),
            ("4", true, false),
            ("5", false, true),
            ("3,4", true, false),
            ("3,5", false, true),
            ("4\t5", true, true),
        ] {
            let (report, parsed) = parse(
                "versions",
                &format!(
                    "listener 1883\nallow_anonymous true\naccept_protocol_versions {list}\nlistener 1884\n"
                ),
            );
            let parsed = parsed.unwrap_or_else(|| panic!("{list}: {:?}", report.reports));
            assert_eq!(
                parsed
                    .listeners
                    .iter()
                    .map(|l| l.versions)
                    .collect::<Vec<_>>(),
                [Versions { v311, v5 }, Versions::default()],
                "{list}"
            );
            assert_eq!(
                report.warnings.iter().any(|w| w.contains("MQTT 3.1 (3)")),
                list.contains('3'),
                "{list}: {:?}",
                report.warnings
            );
        }
        for (body, reason) in [
            ("listener 1883\naccept_protocol_versions 3\n", "nobody"),
            ("listener 1883\naccept_protocol_versions ,\n", "a list of"),
            ("listener 1883\naccept_protocol_versions 4,6\n", "a list of"),
            ("listener 1883\naccept_protocol_versions 45\n", "a list of"),
            (
                "accept_protocol_versions 4\nlistener 1883\n",
                "follows the `listener`",
            ),
        ] {
            let report = refused("versions-refused", body);
            assert!(
                report
                    .reports
                    .iter()
                    .any(|r| r.status == DirectiveStatus::Blocking && r.reason.contains(reason)),
                "{body}: {:?}",
                report.reports
            );
        }
    }

    /// TLS: the floor values, the pinned-certificate listener alone, TLS
    /// 1.2 restated on it, and the refusals that keep a setting from being
    /// lost.
    #[test]
    fn tls_version_and_the_pinned_listener() {
        let report = refused(
            "tls11",
            "listener 8883\ncertfile s.pem\nkeyfile k.pem\ntls_version tlsv1.1\n",
        );
        assert!(
            report
                .reports
                .iter()
                .any(|r| r.directive == "tls_version" && r.status == DirectiveStatus::Blocking)
        );
        let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\ntls_version tlsv1.2\n";
        let (report, parsed) = parse("pinned12", pinned);
        assert!(report.ok, "{:?}", report.errors);
        assert!(matches!(
            parsed.unwrap().listeners[0].transport,
            ListenerTransport::Pinned(_)
        ));
        assert!(
            report
                .reports
                .iter()
                .any(|r| r.directive == "tls_version" && r.status == DirectiveStatus::Translated)
        );
        let combined = refused("pinned-and-plain", &format!("{pinned}listener 1883\n"));
        assert!(
            combined
                .errors
                .iter()
                .any(|e| e.contains("cannot be combined with another listener"))
        );
        refused("no-key", "listener 8883\ncertfile s.pem\n");
        refused(
            "pins-without-certificates",
            "listener 8883\ncertfile s.pem\nkeyfile k.pem\nmqttiumd_identities ids.json\n",
        );
        refused(
            "required-without-pins",
            "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\n",
        );
        // Before the first `listener`, without `port`: no listener takes it.
        let stray = refused("stray", "certfile s.pem\nlistener 1883\n");
        assert!(
            stray
                .errors
                .iter()
                .any(|e| e.contains("`certfile` before the first `listener`"))
        );
        refused("unix", "listener 0 /run/mosquitto.sock\n");
    }

    /// An access file on the pinned-certificate listener is refused, in
    /// the broker's scope or in the listener's own: its sessions have no
    /// user name, so its rules would apply the anonymous ones to every
    /// certificate.
    #[test]
    fn the_pinned_listener_refuses_an_access_file() {
        let dir = temp_dir("pinned-acl-rules");
        let rules = dir.join("acl");
        fs::write(&rules, "topic read #\n").unwrap();
        let pinned = "listener 8883\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate true\nmqttiumd_identities ids.json\n";
        for (name, body) in [
            (
                "pinned-acl-global",
                format!("acl_file {}\n{pinned}", rules.display()),
            ),
            (
                "pinned-acl-listener",
                format!(
                    "per_listener_settings true\n{pinned}acl_file {}\n",
                    rules.display()
                ),
            ),
        ] {
            let report = refused(name, &body);
            assert!(
                report
                    .errors
                    .iter()
                    .any(|e| e
                        .contains("`acl_file` cannot be combined with pinned client certificates")),
                "{name}: {:?}",
                report.errors
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// The reason a directive's report gives, in the configuration `body`.
    fn reason(name: &str, body: &str, directive: &str) -> String {
        let (report, _) = parse(name, body);
        report
            .reports
            .iter()
            .find(|r| r.directive == directive)
            .map(|r| r.reason.clone())
            .unwrap_or_default()
    }

    /// `allow_anonymous true` admits anonymous clients wherever it applies:
    /// a plain listener off the loopback addresses and a TLS listener alike.
    #[test]
    fn allow_anonymous_true_says_what_it_admits() {
        let said = reason(
            "anonymous-everywhere",
            "listener 1883\nallow_anonymous true\n",
            "allow_anonymous",
        );
        assert!(said.contains("anonymous clients"), "{said}");
        assert!(!said.contains("loopback"), "{said}");
    }

    /// A refused plugin or pre-shared key names what the broker reads
    /// instead: the password and access files.
    #[test]
    fn a_refused_plugin_or_psk_names_what_is_read_instead() {
        for (directive, line) in [
            ("plugin", "plugin /usr/lib/mosquitto_dynamic_security.so"),
            ("global_plugin", "global_plugin /usr/lib/other.so"),
            ("auth_plugin", "auth_plugin /usr/lib/auth.so"),
            ("psk_file", "psk_file /etc/mosquitto/psk"),
            ("psk_hint", "psk_hint hint"),
        ] {
            let body = format!("listener 1883\n{line}\n");
            refused(directive, &body);
            let said = reason(directive, &body, directive);
            assert!(said.contains("password_file"), "{directive}: {said}");
            assert!(!said.contains("mqttiumd_identities"), "{directive}: {said}");
        }
    }

    /// `user` and the ClientID settings are read.
    #[test]
    fn user_and_client_id_settings_are_read() {
        let parsed = accepted(
            "user",
            "user broker\nallow_zero_length_clientid false\nauto_id_prefix x-\nlistener 1883\n",
        );
        assert_eq!(parsed.user.as_deref(), Some("broker"));
        assert_eq!(
            parsed.listeners[0].security.allow_zero_length_clientid,
            Some(false)
        );
        assert_eq!(
            parsed.listeners[0].security.auto_id_prefix.as_deref(),
            Some("x-")
        );
        refused(
            "long-prefix",
            &format!("auto_id_prefix {}\n", "p".repeat(65)),
        );
    }

    /// The two time bounds `mqttiumd_tls_handshake_timeout` and
    /// `mqttiumd_connect_timeout`, in seconds, as a file writes them.
    fn handshake_and_connect(handshake: u64, connect: u64) -> String {
        format!("mqttiumd_tls_handshake_timeout {handshake}\nmqttiumd_connect_timeout {connect}\n")
    }

    /// A TLS handshake timeout not shorter than the CONNECT timeout refuses
    /// the configuration when a TLS listener exists, naming both settings
    /// and their values: the CONNECT deadline counts from the start of the
    /// handshake. Without a TLS listener, or shorter, it is accepted.
    #[test]
    fn a_tls_handshake_timeout_not_shorter_than_the_connect_timeout_is_refused_with_tls() {
        let tls = "listener 8883\ncertfile s.pem\nkeyfile k.pem\nallow_anonymous true\n";
        let plain = "listener 1883\nallow_anonymous true\n";
        for (handshake, connect) in [(3, 3), (5, 3), (30, 1)] {
            let report = refused(
                "handshake-relation",
                &format!("{}{tls}", handshake_and_connect(handshake, connect)),
            );
            let message = format!(
                "mqttiumd_tls_handshake_timeout {handshake} s must be shorter than mqttiumd_connect_timeout {connect} s on a broker with a TLS listener: the CONNECT deadline counts from the start of the TLS handshake"
            );
            assert!(report.errors.contains(&message), "{:?}", report.errors);
            accepted(
                "handshake-relation-plain",
                &format!("{}{plain}", handshake_and_connect(handshake, connect)),
            );
        }
        accepted(
            "handshake-relation-shorter",
            &format!("{}{tls}", handshake_and_connect(2, 3)),
        );
    }

    /// The start-up report does not warn of a short CONNECT timeout (a
    /// takeover's successor has its budget extended by the closing flush
    /// of the connection it replaces), and warns of an explicit
    /// `mqttiumd_tls_max_handshakes` above a TLS listener's
    /// `max_connections` (the smaller bound holds there); the start goes on.
    #[test]
    fn the_report_warns_of_bounds_a_relation_makes_shorter() {
        for connect in [1, 2, 3] {
            let (report, parsed) = parse(
                "connect-warning",
                &format!(
                    "mqttiumd_connect_timeout {connect}\nlistener 1883\nallow_anonymous true\n"
                ),
            );
            assert!(report.ok && parsed.is_some(), "{:?}", report.errors);
            assert!(
                !report
                    .warnings
                    .iter()
                    .any(|w| w.starts_with("mqttiumd_connect_timeout")),
                "{connect} s: {:?}",
                report.warnings
            );
        }
        let warning = "listener 8883 (address 127.0.0.1): mqttiumd_tls_max_handshakes 16 is above this listener's max_connections 10: at most 10 TLS handshakes are in progress at once there";
        let tls = "listener 8883 127.0.0.1\ncertfile s.pem\nkeyfile k.pem\nallow_anonymous true\nmax_connections 10\n";
        let plain = "listener 8883 127.0.0.1\nallow_anonymous true\nmax_connections 10\n";
        for (body, warned) in [
            (format!("mqttiumd_tls_max_handshakes 16\n{tls}"), true),
            (format!("mqttiumd_tls_max_handshakes 10\n{tls}"), false),
            // The default (64) is not the operator's: the smaller bound holds unwarned.
            (tls.to_owned(), false),
            (format!("mqttiumd_tls_max_handshakes 16\n{plain}"), false),
        ] {
            let (report, parsed) = parse("handshakes-warning", &body);
            assert!(report.ok && parsed.is_some(), "{:?}", report.errors);
            assert_eq!(
                report.warnings.iter().any(|w| w == warning),
                warned,
                "{body}: {:?}",
                report.warnings
            );
        }
    }
}
