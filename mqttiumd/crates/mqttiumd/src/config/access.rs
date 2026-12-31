//! Who may connect, under which name, and what a client may do.

use super::*;

/// Authentication directives: anonymous access, password files, plugins. Whether `directive` belongs to this family.
pub(super) fn directive_auth(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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
pub(super) fn directive_acl(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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
pub(super) fn directive_clientid(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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
pub(super) fn directive_plugin(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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

/// The authentication settings of each listener, from its effective scope:
/// its password file read (a file that cannot be read, or a line of it that
/// refuses it, refuses the configuration, naming the file and the line,
/// never a hash; a file named by several scopes is read once). The
/// pinned-certificate listener offers no credentials.
pub(super) fn resolve_auth(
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

/// The longest `auto_id_prefix`: an assigned ClientID (the prefix and 36
/// characters) stays within the stored ClientID bound.
pub const MAX_AUTO_ID_PREFIX: usize = 64;
