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
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};

use crate::codec::ANNOUNCED_PACKET_BYTES;

/// The largest payload this version carries (a fixed limit).
const MAX_PAYLOAD_BYTES: u32 = crate::writer::MAX_PAYLOAD as u32;
use crate::events::Level;
use crate::events::sink::{FACILITY_DAEMON, FACILITY_LOCAL0, Target};
use crate::runtime::{Config, Limits};
use crate::security::TlsFiles;
use crate::settings::Settings;
use crate::writer::{Hooks, StorageMode};

/// Maximum size of a single configuration file (256 KiB).
pub const MAX_CONFIG_FILE_BYTES: usize = 256 * 1024;
/// Maximum total directives/lines parsed across the main file and includes.
pub const MAX_CONFIG_LINES: usize = 4_096;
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

/// Validated configuration ready to construct a runtime [`Config`].
#[derive(Clone)]
pub struct ParsedConfig {
    pub db: Option<PathBuf>,
    pub require_existing_db: bool,
    pub storage_mode: StorageMode,
    pub listen: SocketAddr,
    pub events: Option<PathBuf>,
    /// The journal's outputs besides its file (`log_dest stdout|stderr|syslog`).
    pub sinks: Vec<Target>,
    pub event_level: Level,
    pub limits: Limits,
    pub tls: Option<TlsFiles>,
    pub io_threads: Option<usize>,
    pub delivery_shards: Option<usize>,
    pub settings: Settings,
    /// The listeners, in the order of the file, each with its effective
    /// security scope.
    pub listeners: Vec<ParsedListener>,
    pub reports: Vec<DirectiveReport>,
    /// The authentication settings of each listener, by listener index.
    pub auth: Vec<crate::auth::gate::ListenerAuth>,
}

/// One listener of a configuration. Today's configuration has one, carried
/// by `ParsedConfig::listen` and `ParsedConfig::tls`.
#[derive(Clone)]
pub struct ParsedListener {
    pub listen: SocketAddr,
    pub tls: Option<TlsFiles>,
    /// The security settings in force on this listener: its own with
    /// `per_listener_settings true`, the broker's otherwise.
    pub security: SecurityScope,
    /// `max_connections` of this listener; `None`: the broker's bound only.
    pub max_connections: Option<usize>,
}

/// The security settings of one scope: the whole broker
/// (`per_listener_settings false`, the default) or one listener
/// (`per_listener_settings true`), as Mosquitto scopes them. `None` is a
/// setting the file does not give; its default is applied where it is
/// used. Each directive family fills only its own fields.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SecurityScope {
    /// `allow_anonymous`.
    pub allow_anonymous: Option<bool>,
    /// `password_file`.
    pub password_file: Option<PathBuf>,
    /// `acl_file`.
    pub acl_file: Option<PathBuf>,
    /// `allow_zero_length_clientid` (default true).
    pub allow_zero_length_clientid: Option<bool>,
    /// `auto_id_prefix` (default `auto-`).
    pub auto_id_prefix: Option<String>,
}

impl ParsedConfig {
    /// Disk storage or snapshotting needs a database path.
    fn needs_db(&self) -> bool {
        matches!(
            self.storage_mode,
            StorageMode::Durable
                | StorageMode::Log
                | StorageMode::Volatile {
                    snapshot_interval: Some(_),
                }
        ) || self.require_existing_db
    }

    /// The options a launch must still be given, because this file names
    /// neither the path they give. The same conditions as
    /// [`ParsedConfig::into_runtime_config`], which refuses without them.
    #[must_use]
    pub fn launch_requires(&self) -> Vec<&'static str> {
        let mut missing = Vec::new();
        if self.needs_db() && self.db.is_none() {
            missing.push("--db");
        }
        missing
    }

    /// The journal file: the one named, or one beside the store
    /// (`<db>` with the extension `events.jsonl`). Neither: the journal
    /// goes to its sinks, standard error by default.
    #[must_use]
    pub fn journal_file(&self) -> Option<PathBuf> {
        self.events.clone().or_else(|| {
            self.needs_db()
                .then(|| self.db.as_ref().map(|db| db.with_extension("events.jsonl")))
                .flatten()
        })
    }

    /// Finalizes into a runnable [`Config`], requiring `--db` when disk
    /// storage or snapshotting is active.
    pub fn into_runtime_config(self, hooks: Hooks) -> Result<Config, String> {
        let access = crate::auth::acl::policy_of(&self)?;
        let events = self.journal_file();
        let needs_db = self.needs_db();
        let db = if needs_db {
            self.db.ok_or_else(|| {
                "database path missing (set persistence_location/mqttiumd_db or --db)".to_owned()
            })?
        } else {
            self.db.unwrap_or_default()
        };
        Ok(Config {
            db,
            require_existing_db: self.require_existing_db,
            storage_mode: self.storage_mode,
            listen: self.listen,
            events,
            sinks: self.sinks,
            event_level: self.event_level,
            limits: self.limits,
            hooks,
            tls: self.tls,
            delivery_shards: self.delivery_shards.unwrap_or(0),
            settings: self.settings,
            auth: self.auth,
            access,
            reload: None,
        })
    }
}

/// What the directives of one listener set.
#[derive(Default)]
struct ListenerAcc {
    listener_set: bool,
    legacy_port: Option<u16>,
    legacy_bind: Option<IpAddr>,
    listen: Option<SocketAddr>,
    certfile: Option<PathBuf>,
    keyfile: Option<PathBuf>,
    cafile: Option<PathBuf>,
    require_certificate: Option<bool>,
    identities: Option<PathBuf>,
    /// This listener's security settings, in force with
    /// `per_listener_settings true`.
    security: SecurityScope,
    /// `max_connections` of this listener (a listener setting in
    /// Mosquitto, whatever `per_listener_settings` says).
    max_connections: Option<usize>,
}

#[derive(Default)]
struct Accumulator {
    /// The listeners, in the order of the file: one today.
    listeners: Vec<ListenerAcc>,
    /// `per_listener_settings`: the security settings belong to the
    /// listener they follow, not to the broker.
    per_listener_settings: bool,
    /// Whether a security setting was read: `per_listener_settings` must
    /// precede them, or their scope would change after they were read.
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
    delivery_shards: Option<usize>,
    reports: Vec<DirectiveReport>,
    errors: Vec<String>,
    total_lines: usize,
    included_files: usize,
    seen_files: BTreeSet<PathBuf>,
}

impl Accumulator {
    /// The listener the directives read now apply to.
    fn listener(&mut self) -> &mut ListenerAcc {
        if self.listeners.is_empty() {
            self.listeners.push(ListenerAcc::default());
        }
        let last = self.listeners.len() - 1;
        &mut self.listeners[last]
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

    /// The security settings in force on the listener `index`.
    fn effective_scope(&self, index: usize) -> &SecurityScope {
        match self.listeners.get(index) {
            Some(listener) if self.per_listener_settings => &listener.security,
            _ => &self.security,
        }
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

fn parse_bool(raw: &str) -> Option<bool> {
    match raw {
        "true" => Some(true),
        "false" => Some(false),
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
        let rest = parts.next().map(str::trim).unwrap_or("");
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
                    if let Err(err) = parse_file(acc, &entry_path, depth + 1) {
                        acc.errors.push(err);
                    }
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
                let known = directive_listener(acc, &line)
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

/// Listener and transport security directives. Whether `directive` belongs to this family.
fn directive_listener(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        path,
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    let _ = (path, base_dir, line_no, rest);
    match directive {
        "per_listener_settings" => match parse_bool(rest) {
            Some(_) if acc.security_set => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "per_listener_settings must precede every security setting (allow_anonymous, password_file, acl_file, allow_zero_length_clientid, auto_id_prefix)",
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
            if acc.listener().listener_set {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "multiple listeners are not supported (single listener per broker)",
                );
                return true;
            }
            if acc.listener().legacy_port.is_some() || acc.listener().legacy_bind.is_some() {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "cannot mix `listener` with legacy `port` or `bind_address`",
                );
                return true;
            }
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            if tokens.is_empty() || tokens.len() > 2 {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "listener syntax is `listener PORT [BIND_IP]`",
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
            let (ip, status, reason) = if let Some(addr_str) = tokens.get(1) {
                match addr_str.parse::<IpAddr>() {
                    Ok(ip) => (
                        ip,
                        DirectiveStatus::Equivalent,
                        format!("single TCP listener on {ip}:{port}"),
                    ),
                    Err(_) => {
                        acc.record(
                            path,
                            line_no,
                            directive,
                            DirectiveStatus::Blocking,
                            "listener bind address must be a literal IPv4 or IPv6 address",
                        );
                        return true;
                    }
                }
            } else {
                (
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    DirectiveStatus::Translated,
                    format!(
                        "single TCP listener on 127.0.0.1:{port} (omitted bind IP narrowed to loopback; specify explicit bind IP for non-loopback TLS)"
                    ),
                )
            };
            acc.listener().listener_set = true;
            acc.listener().listen = Some(SocketAddr::new(ip, port));
            acc.record(path, line_no, directive, status, reason);
        }
        "port" => {
            if acc.listener().listener_set {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "cannot mix legacy `port` with `listener`",
                );
                return true;
            }
            match rest.parse::<u16>() {
                Ok(port) => {
                    acc.listener().legacy_port = Some(port);
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Translated,
                        format!("legacy `port {port}` mapped to single listener"),
                    );
                }
                Err(_) => acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "invalid port number",
                ),
            }
        }
        "bind_address" => {
            if acc.listener().listener_set {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "cannot mix legacy `bind_address` with `listener`",
                );
                return true;
            }
            match rest.parse::<IpAddr>() {
                Ok(ip) => {
                    acc.listener().legacy_bind = Some(ip);
                    acc.record(
                        path,
                        line_no,
                        directive,
                        DirectiveStatus::Translated,
                        format!("legacy `bind_address {ip}` mapped to single listener"),
                    );
                }
                Err(_) => acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "bind_address must be a literal IPv4 or IPv6 address",
                ),
            }
        }
        "protocol" => {
            if rest == "mqtt" {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "native MQTT over TCP/TLS",
                );
            } else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!("protocol `{rest}` is unsupported (only `mqtt` is supported)"),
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
                format!("client CA bundle: {}", p.display()),
            );
        }
        "require_certificate" => match parse_bool(rest) {
            Some(true) => {
                acc.listener().require_certificate = Some(true);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "mandatory client certificates (mTLS)",
                );
            }
            Some(false) => {
                acc.listener().require_certificate = Some(false);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    "SEC-005: TLS without mandatory client certificates is forbidden",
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
            if rest == "tlsv1.3" {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    "TLS 1.3 enforced",
                );
            } else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!(
                        "SEC-005: tls_version `{rest}` is refused (only `tlsv1.3` is permitted)"
                    ),
                );
            }
        }
        "use_identity_as_username" => match parse_bool(rest) {
            Some(true) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Translated,
                "client certificate identity bound via `mqttiumd_identities` policy",
            ),
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "SEC-005: disabling certificate identity binding is forbidden",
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
        _ => return false,
    }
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
                acc.record(
                    path,
                    line_no,
                    directive,
                    if v {
                        DirectiveStatus::Translated
                    } else {
                        DirectiveStatus::Equivalent
                    },
                    if v {
                        "anonymous plain access permitted only on loopback without TLS (SEC-005)"
                    } else {
                        "anonymous access disabled; requires mTLS + mqttiumd_identities"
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
        "psk_file" | "psk_hint" | "plugin" | "auth_plugin" => {
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "CFG-002/SEC-005: `{directive}` is not supported natively; migrate credentials/ACLs to TLS 1.3 mTLS + `mqttiumd_identities`"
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
        base_dir,
        line_no,
        directive,
        rest,
    } = *line;
    let _ = (path, base_dir, line_no, rest);
    match directive {
        "allow_zero_length_clientid" => {
            acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "explicit non-empty ClientID is required by mqttiumd",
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
                acc.listener().max_connections = Some(Limits::MAX_CONNECTIONS);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    format!(
                        "unbounded Mosquitto `-1` mapped to bounded profile ceiling ({})",
                        Limits::MAX_CONNECTIONS
                    ),
                );
            }
            Ok(n) if (1..=Limits::MAX_CONNECTIONS as i64).contains(&n) => {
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
                    Limits::MAX_CONNECTIONS
                ),
            ),
        },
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
        "max_inflight_messages" => match rest.parse::<u16>() {
            Ok(n) => {
                acc.settings.inflight_311 = n;
                let window = acc.settings.applied().outgoing_window(None);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    format!(
                        "outgoing window of MQTT 3.1.1 clients = {window} (as Mosquitto; at most {}); an MQTT 5 client's own Receive Maximum is its outgoing window, at most {}; the Receive Maximum the broker announces stays {} (a fixed limit of this version)",
                        crate::settings::MAX_OUTGOING_WINDOW,
                        crate::settings::MAX_OUTGOING_WINDOW,
                        crate::receiving::MAXIMUM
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
                        format!("a session holds at most {n} + 2 x its outgoing window QoS 1/2 messages (as Mosquitto; {n} while offline); the next ones for it are skipped, the publisher answered as usual, and a session_queue_dropped record written")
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
                    format!(
                        "JSONL journal records to {kind}, through a bounded queue that never waits for a reader (records it cannot hold are dropped, counted and announced)"
                    ),
                );
            } else if kind == "none" && target.is_empty() {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "no log stream; the journal beside the store, if any, is kept",
                );
            } else {
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Blocking,
                    format!(
                        "log_dest `{rest}` is unsupported (supported: file PATH, stdout, stderr, syslog, none)"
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
            Some(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Translated,
                "journal records are ordered by their sequence number and carry no wall-clock time",
            ),
            None => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "log_timestamp expects `true` or `false`",
            ),
        },
        "log_timestamp_format" => acc.record(
            path,
            line_no,
            directive,
            DirectiveStatus::Translated,
            "journal records carry no wall-clock time to format",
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
        "sys_interval" => match rest.parse::<u32>() {
            Ok(0) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Equivalent,
                "no $SYS tree",
            ),
            Ok(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Translated,
                "no $SYS tree in this version: the journal's `counters` records carry the broker's statistics",
            ),
            Err(_) => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                "sys_interval expects a number of seconds",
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
        "log_type" => match rest {
            "error" | "warning" | "notice" | "information" => {
                if acc.event_level != Some(Level::Audit) {
                    acc.event_level = Some(Level::Ops);
                }
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "mapped to JSONL event level `ops`",
                );
            }
            "debug" | "all" => {
                acc.event_level = Some(Level::Audit);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Translated,
                    "mapped to JSONL event level `audit`",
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
        "connection" | "address" | "topic" | "bridge_protocol_version" | "bridge_cafile" => {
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
        "persistence" => match parse_bool(rest) {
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
                "persistence expects `true` or `false`",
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
        "mqttiumd_delivery_shards" => match rest.parse::<usize>() {
            Ok(n) if n <= crate::delivery_shard::MAX_DELIVERY_SHARDS => {
                acc.delivery_shards = Some(n);
                acc.record(
                    path,
                    line_no,
                    directive,
                    DirectiveStatus::Equivalent,
                    format!("resident delivery shards = {n}"),
                );
            }
            _ => acc.record(
                path,
                line_no,
                directive,
                DirectiveStatus::Blocking,
                format!(
                    "mqttiumd_delivery_shards expects 0..={}",
                    crate::delivery_shard::MAX_DELIVERY_SHARDS
                ),
            ),
        },
        _ => return false,
    }
    true
}

/// Parses and validates a `mosquitto.conf`-compatible file without opening any
/// socket or database.
/// The address of the listener (legacy `port`/`bind_address` included).
fn resolve_listeners(acc: &mut Accumulator) -> SocketAddr {
    if let Some(addr) = acc.listener().listen {
        addr
    } else if acc.listener().legacy_port.is_some() || acc.listener().legacy_bind.is_some() {
        SocketAddr::new(
            acc.listener()
                .legacy_bind
                .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            acc.listener().legacy_port.unwrap_or(1883),
        )
    } else {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1883)
    }
}

/// The transport security of the listener (SEC-005, CFG-002).
fn resolve_security(acc: &mut Accumulator, listen: SocketAddr) -> Option<TlsFiles> {
    let any_tls = acc.listener().certfile.is_some()
        || acc.listener().keyfile.is_some()
        || acc.listener().cafile.is_some()
        || acc.listener().identities.is_some()
        || acc.listener().require_certificate.is_some();

    let explicit_listener = acc.listener().listener_set
        || acc.listener().legacy_port.is_some()
        || acc.listener().legacy_bind.is_some();

    if any_tls {
        if acc.effective_scope(0).allow_anonymous == Some(true) {
            acc.errors.push(
                "SEC-005: `allow_anonymous true` cannot be combined with TLS / mTLS".to_owned(),
            );
        }
        if acc.listener().require_certificate != Some(true) {
            acc.errors.push(
                "SEC-005: TLS listener requires explicit `require_certificate true`".to_owned(),
            );
        }
        match (
            acc.listener().certfile.clone(),
            acc.listener().keyfile.clone(),
            acc.listener().cafile.clone(),
            acc.listener().identities.clone(),
        ) {
            (Some(cert), Some(key), Some(client_ca), Some(identities)) => Some(TlsFiles {
                cert,
                key,
                client_ca,
                identities,
            }),
            _ => {
                acc.errors.push(
                    "SEC-005: TLS listener requires `certfile`, `keyfile`, `cafile`, `require_certificate true`, and `mqttiumd_identities`"
                        .to_owned(),
                );
                None
            }
        }
    } else {
        if acc.effective_scope(0).password_file.is_some() {
            // Credentials decide: `allow_anonymous` unset is false.
        } else if acc.effective_scope(0).allow_anonymous == Some(false) {
            acc.errors.push(
                "CFG-002: `allow_anonymous false` requires TLS 1.3 mTLS (`certfile`, `keyfile`, `cafile`, `require_certificate true`, `mqttiumd_identities`)"
                    .to_owned(),
            );
        } else if explicit_listener && acc.effective_scope(0).allow_anonymous.is_none() {
            acc.errors.push(
                "SEC-005/CFG-002: explicit listener defaults to `allow_anonymous false`; set explicit `allow_anonymous true` on loopback or configure TLS 1.3 mTLS (`certfile`, `keyfile`, `cafile`, `require_certificate true`, `mqttiumd_identities`)"
                    .to_owned(),
            );
        }
        if !listen.ip().is_loopback() {
            acc.errors.push(format!(
                "SEC-005: plain listener on non-loopback address {} is refused without TLS 1.3 mTLS",
                listen.ip()
            ));
        }
        None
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
    } else if let Some(dir) = acc.persistence_location.clone() {
        let file = acc.persistence_file.as_deref().map_or_else(
            || "mqttiumd.sqlite".to_owned(),
            |name| format!("{name}{STORE_SUFFIX}"),
        );
        Some(dir.join(file))
    } else {
        acc.persistence_file
            .as_deref()
            .map(|name| PathBuf::from(format!("{name}{STORE_SUFFIX}")))
    };
    // A Mosquitto database where Mosquitto would read it: never opened.
    if let Some(dir) = &acc.persistence_location {
        let name = acc.persistence_file.as_deref().unwrap_or("mosquitto.db");
        let found = dir.join(name);
        if fs::symlink_metadata(&found).is_ok() {
            acc.warnings.push(format!(
                "a Mosquitto database was found at {} and is not read: sessions, subscriptions and retained messages start empty",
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
fn directive_plugin(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let as_directive = match line.directive {
        "plugin" | "global_plugin" => {
            let name = Path::new(line.rest)
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            let reads = match name {
                "mosquitto_password_file.so" => "password_file",
                "mosquitto_acl_file.so" => "acl_file",
                _ => return false,
            };
            acc.record(
                line.path,
                line.line_no,
                line.directive,
                DirectiveStatus::Equivalent,
                format!("{name}: its `plugin_opt_{reads}` is read as `{reads}`"),
            );
            return true;
        }
        "plugin_opt_password_file" => "password_file",
        "plugin_opt_acl_file" => "acl_file",
        _ => return false,
    };
    let translated = Line {
        directive: as_directive,
        ..*line
    };
    directive_auth(acc, &translated) || directive_acl(acc, &translated)
}

/// The limits: the connection bound and what the experimental
/// single-owner mode refuses.
fn resolve_limits(acc: &mut Accumulator, tls: bool) -> Limits {
    // The experimental single-owner mode serves plain TCP without delivery
    // shards; the rest is refused, not half supported.
    if acc.io_threads == Some(0) {
        if tls {
            acc.errors.push(
                "mqttiumd_io_threads 0 (single-owner, experimental) does not support TLS"
                    .to_owned(),
            );
        }
        if acc.delivery_shards.is_some_and(|shards| shards > 0) {
            acc.errors.push(
                "mqttiumd_io_threads 0 (single-owner, experimental) requires mqttiumd_delivery_shards 0"
                    .to_owned(),
            );
        }
    }
    let default_limits = if cfg!(feature = "test-hooks") {
        Limits::BOUNDED
    } else {
        Limits::DEFAULT
    };
    // The broker's bound: the sum of the listeners' own, when every one
    // sets one; otherwise the profile's.
    let per_listener: Option<usize> = acc
        .listeners
        .iter()
        .map(|listener| listener.max_connections)
        .sum();
    per_listener
        .filter(|_| !acc.listeners.is_empty())
        .map(|n| Limits::new(n.min(Limits::MAX_CONNECTIONS)))
        .unwrap_or(default_limits)
}

/// The start-up report's warnings about the security scopes: a scope where
/// any client can claim any user name (no password file verifies them,
/// anonymous access allowed), and a password or access file any user may
/// read (Mosquitto warns and starts; so does this).
fn resolve_warnings(acc: &mut Accumulator, listen: SocketAddr, pinned: bool) {
    let count = acc.listeners.len().max(1);
    let mut files: Vec<PathBuf> = Vec::new();
    let mut acls: Vec<PathBuf> = Vec::new();
    for index in 0..count {
        let scope = acc.effective_scope(index).clone();
        if !pinned && scope.password_file.is_none() && scope.allow_anonymous == Some(true) {
            acc.warnings.push(format!(
                "listener {listen}: user names are not verified on this listener scope (no password_file): any client can claim any name"
            ));
        }
        if let Some(file) = &scope.acl_file
            && !acls.contains(file)
        {
            acls.push(file.clone());
        }
        for file in [scope.password_file, scope.acl_file].into_iter().flatten() {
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
fn resolve_auth(acc: &mut Accumulator, pinned: bool) -> Vec<crate::auth::gate::ListenerAuth> {
    use crate::auth::passwd::PasswordFile;
    let mut read: Vec<(PathBuf, std::sync::Arc<PasswordFile>)> = Vec::new();
    let count = acc.listeners.len().max(1);
    let mut scopes = Vec::with_capacity(count);
    for index in 0..count {
        let scope = acc.effective_scope(index).clone();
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

    let listen = resolve_listeners(&mut acc);
    let tls = resolve_security(&mut acc, listen);
    let (storage_mode, db) = resolve_storage(&mut acc);
    let limits = resolve_limits(&mut acc, tls.is_some());
    let auth = resolve_auth(&mut acc, tls.is_some());
    resolve_warnings(&mut acc, listen, tls.is_some());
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
        let listeners = vec![ParsedListener {
            listen,
            tls: tls.clone(),
            security: acc.effective_scope(0).clone(),
            max_connections: acc.listeners.first().and_then(|l| l.max_connections),
        }];
        Some(ParsedConfig {
            db,
            require_existing_db: acc.require_existing_db,
            storage_mode,
            listen,
            events: acc.events,
            sinks: acc.sinks,
            event_level: acc.event_level.unwrap_or(default_level),
            limits,
            tls,
            io_threads: acc.io_threads,
            delivery_shards: acc.delivery_shards,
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
    Ok((report, parsed))
}

#[cfg(test)]
mod tests {
    use super::*;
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
        // The experimental mode refuses delivery shards in the file too.
        fs::write(
            &conf,
            "listener 1884 127.0.0.1\nallow_anonymous true\nmqttiumd_io_threads 0\nmqttiumd_delivery_shards 1\n",
        )
        .unwrap();
        let (report, parsed) = check_file(&conf).unwrap();
        assert!(!report.ok);
        assert!(parsed.is_none());
        assert!(
            report
                .errors
                .iter()
                .any(|e| e.contains("single-owner, experimental")),
            "{:?}",
            report.errors
        );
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
mqttiumd_delivery_shards 2
",
        )
        .unwrap();
        let (report, parsed) = check_file(&conf).unwrap();
        assert!(report.ok, "unexpected errors: {:?}", report.errors);
        let parsed = parsed.unwrap();
        assert_eq!(parsed.listen, "127.0.0.1:1884".parse().unwrap());
        assert_eq!(parsed.limits.connections, 512);
        assert_eq!(parsed.storage_mode, StorageMode::Durable);
        // `persistence_file` names Mosquitto's file: the store adds a suffix.
        assert_eq!(
            parsed.db.unwrap(),
            dir.join("./data/broker.sqlite.mqttiumd.sqlite")
        );
        assert_eq!(parsed.events.unwrap(), dir.join("./events.jsonl"));
        assert_eq!(parsed.event_level, Level::Ops);
        assert_eq!(parsed.io_threads, Some(4));
        assert_eq!(parsed.delivery_shards, Some(2));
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

        // 1. Unknown directive (CFG-001).
        let unknown = dir.join("unknown.conf");
        fs::write(
            &unknown,
            "listener 1883 127.0.0.1\nallow_anonymous true\nfrobnicate 1\n",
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

        // 2. Non-loopback plain listener refused (SEC-005).
        let exposed = dir.join("exposed.conf");
        fs::write(&exposed, "listener 1883 0.0.0.0\nallow_anonymous true\n").unwrap();
        let (rep, parsed) = check_file(&exposed).unwrap();
        assert!(!rep.ok);
        assert!(parsed.is_none());

        // 3. TLS without require_certificate true refused (SEC-005).
        let weak_tls = dir.join("weak_tls.conf");
        fs::write(
            &weak_tls,
            "listener 8883 0.0.0.0\ncertfile s.pem\nkeyfile k.pem\ncafile ca.pem\nrequire_certificate false\n",
        )
        .unwrap();
        let (rep, parsed) = check_file(&weak_tls).unwrap();
        assert!(!rep.ok);
        assert!(parsed.is_none());

        // 4. multi-listener refused (CFG-002); a password file that cannot be
        // read refuses the configuration.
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
                .filter(|r| r.status == DirectiveStatus::Blocking)
                .count()
                >= 1
        );

        // 5. Explicit listener without allow_anonymous defaults to anonymous disabled (Mosquitto 2.x / SEC-005).
        let implicit_anon = dir.join("implicit_anon.conf");
        fs::write(&implicit_anon, "listener 1883 127.0.0.1\n").unwrap();
        let (rep, parsed) = check_file(&implicit_anon).unwrap();
        assert!(
            !rep.ok,
            "explicit listener without allow_anonymous must be refused"
        );
        assert!(parsed.is_none());

        // 6. Legacy port without allow_anonymous is likewise refused.
        let legacy_implicit = dir.join("legacy_implicit.conf");
        fs::write(&legacy_implicit, "port 1883\n").unwrap();
        let (rep, parsed) = check_file(&legacy_implicit).unwrap();
        assert!(!rep.ok);
        assert!(parsed.is_none());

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
        let runtime_cfg = parsed.into_runtime_config(Hooks::default()).unwrap();
        assert_eq!(
            runtime_cfg.storage_mode,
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
        assert_eq!(parsed.listen, "127.0.0.1:1885".parse().unwrap());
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
        assert_eq!(settings.inflight_311, 20);
        assert_eq!(settings.message_size_limit, Some(65_536));
        assert_eq!(settings.max_packet_size, Some(65_536));
        // No store and no file named: the journal goes to the sinks.
        assert_eq!(parsed.journal_file(), None);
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
        assert_eq!(parsed.limits.connections, 5);
        let (_, parsed) = check(
            &dir,
            "n.conf",
            "listener 1883 127.0.0.1\nallow_anonymous true\n",
        );
        assert_eq!(parsed.unwrap().listeners[0].max_connections, None);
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
            "log_dest topic",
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
        let config = parsed.into_runtime_config(Hooks::default()).unwrap();
        assert_eq!(config.events, None);
        let _ = fs::remove_dir_all(&dir);
    }

    /// The start-up report warns where any client can claim any user name,
    /// and of a password file any user may read (world-readable only, as
    /// Mosquitto 2.1.4); neither refuses a start.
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
        let (report, _) = check(&dir, "a.conf", "listener 1883 127.0.0.1\nallow_anonymous true\n");
        assert!(report.ok);
        assert!(
            report.warnings.iter().any(|w| w.contains("not verified")),
            "{:?}",
            report.warnings
        );
        let passwd = dir.join("passwd");
        fs::write(&passwd, "").unwrap();
        for (mode, warned) in [(0o644, true), (0o640, false), (0o600, false)] {
            fs::set_permissions(&passwd, fs::Permissions::from_mode(mode)).unwrap();
            let (report, _) = check(
                &dir,
                "p.conf",
                &format!("listener 1883 127.0.0.1\npassword_file {}\n", passwd.display()),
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
}
