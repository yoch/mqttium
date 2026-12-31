//! How the broker is run: its journal, its threads, and the directives that ask for nothing here.

use super::*;

/// What becomes of the value of a directive that asks for something else than
/// what the broker does.
pub(super) enum Other {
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
pub(super) fn directive_without_setting(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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

/// Operations: logging, journal, bridges. Whether `directive` belongs to this family.
pub(super) fn directive_ops(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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

/// mqttiumd-specific runtime directives. Whether `directive` belongs to this family.
pub(super) fn directive_native(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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

/// The start-up report's warnings about the security scopes: a scope where
/// no password file verifies user names under anonymous access (when no
/// listener verifies names, any client can claim any name there, warned
/// where the access file gives a name rights; once one does, a CONNECT
/// that carries a name there is refused:
/// `auth::gate::claimed_name_is_principal`), and a password or access file
/// any user may read (Mosquitto warns and starts; so does this).
pub(super) fn resolve_warnings(acc: &mut Accumulator, listeners: &[ParsedListener]) {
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
