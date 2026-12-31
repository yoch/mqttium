//! The files of a configuration, their lines, and which family of directives takes each.

use super::*;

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

pub(super) fn parse_file(acc: &mut Accumulator, path: &Path, depth: usize) -> Result<(), String> {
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
pub(super) fn include(acc: &mut Accumulator, line: &Line<'_>, depth: usize) {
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
pub(super) const COMMENT_ALLOWED: [&str; 49] = [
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
pub(super) struct Line<'a> {
    pub(super) path: &'a Path,
    pub(super) base_dir: &'a Path,
    pub(super) line_no: usize,
    pub(super) directive: &'a str,
    pub(super) rest: &'a str,
}

impl Line<'_> {
    /// The path `raw`, from the directory of the file where it is not whole.
    pub(super) fn file(&self, raw: &str) -> PathBuf {
        self.base_dir.join(raw)
    }
}

/// Maximum size of a single configuration file (256 KiB).
pub const MAX_CONFIG_FILE_BYTES: usize = 256 * 1024;

/// Maximum total directives/lines parsed across the main file and includes.
pub const MAX_CONFIG_LINES: usize = 4_096;

/// The directives that set a `SecurityScope`: that of the listener they
/// follow with `per_listener_settings true`.
pub(super) const SECURITY_RULES: [&str; 9] = [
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
