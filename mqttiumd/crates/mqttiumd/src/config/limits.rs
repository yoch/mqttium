//! The limits of the protocol, of the sessions and of the memory.

use super::*;

/// Protocol and capacity limits. Whether `directive` belongs to this family.
pub(super) fn directive_limits(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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

/// A native setting with explicit bounds (`settings::NATIVE`): a value
/// outside them refuses the configuration and names them.
pub(super) fn directive_bounded(acc: &mut Accumulator, line: &Line<'_>) -> bool {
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

/// The largest payload this version carries (a fixed limit).
const MAX_PAYLOAD_BYTES: u32 = mqttiumd_wire::MAX_PAYLOAD as u32;
