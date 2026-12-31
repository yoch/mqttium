//! What a run says of itself once it can serve: its events, the readiness line
//! and what each socket exposes.
use super::*;

/// The details of the `ready` event.
pub(super) fn readiness(
    runtime: &Runtime<'_>,
    address: SocketAddr,
    storage_mode: crate::stored_memory::StorageMode,
) -> serde_json::Value {
    let limits = &runtime.limits;
    let capacities = limits.capacities();
    let sqlite_schema = if runtime.listeners.iter().any(|l| l.mode.is_pinned()) {
        mqttiumd_store_sqlite::SECURE_SCHEMA_VERSION
    } else {
        mqttiumd_store_sqlite::SCHEMA_VERSION
    };
    let profile = profile(runtime);
    let pi_candidate_limit =
        mqttiumd_core::owner::outgoing_pi_candidate_limit(capacities.delivery_rows(), u16::MAX);
    let pi_bitmap_bits = mqttiumd_core::owner::OUTGOING_PI_BITMAP_BITS;
    let mut readiness = json!({
        "details": {
            "address": address.to_string(),
            "epoch": runtime.epoch.get().to_string(),
            "incarnation": runtime.incarnation.get().to_string(),
            "max_connections": limits.connections,
            "max_connections_bound": limits.connections_bound,
            "max_sessions": capacities.sessions,
            "max_packet_bytes": net::MAX_PACKET_BYTES,
            "max_client_id_bytes": limits.settings.max_client_id_bytes,
            "max_topic_bytes": limits.settings.max_topic_bytes,
            "max_payload_bytes": crate::writer::MAX_PAYLOAD,
            "receive_maximum": limits.settings.window(),
            "max_exchange_slots": capacities.exchange_slots(),
            "input_slots": net::INPUT_SLOTS,
            "output_slots": net::OUTPUT_SLOTS,
            "writer_slots": crate::writer::QUEUE,
            "commands_in_flight": limits.in_flight,
            "max_timers": limits.timers,
            "receipt_slots": crate::capacities::MAX_RECEIPTS,
            "partial_packet_ms": limits.settings.bounds.partial_packet.as_millis() as u64,
            "connect_ms": limits.settings.bounds.connect.as_millis() as u64,
            "write_ms": limits.settings.bounds.write.as_millis() as u64,
            "remembered_connections": 8,
            "max_subscriptions": capacities.subscriptions,
            "max_targets": capacities.receivers,
            "outgoing_per_connection": mqttiumd_core::owner::MAX_OUTGOING_WINDOW,
            "outgoing_metadata": limits.outgoing_bindings,
            "outgoing_packet_identifier_max": u16::MAX,
            "outgoing_packet_identifier_probe_limit": pi_candidate_limit,
            "outgoing_payload_bytes": limits.settings.outgoing_bytes,
            "work_page_items": 8,
            "work_scan_ms": 100,
            "wildcard_subscriptions": true,
            "no_local": true,
            "shared_subscriptions": true,
            "subscription_identifiers": true,
            "sqlite_schema": sqlite_schema,
            "retained_available": true,
            "retained_topics": capacities.retained_messages,
            "profile": profile,
        },
    });
    if let Some(details) = readiness["details"].as_object_mut() {
        let listeners = runtime.listeners.iter();
        let aliases: Vec<_> = listeners.map(|l| l.max_topic_alias).collect();
        details.insert("topic_alias_maximum".into(), json!(aliases));
        // Keep the ready event compatible with existing journal readers.
        details.insert("delivery_shards".into(), json!(0));
        details.insert("storage_mode".into(), json!(storage_mode.mode_name()));
        details.insert(
            "durability_guarantee".into(),
            json!(storage_mode.durability_guarantee()),
        );
        details.insert(
            "snapshot_interval_secs".into(),
            json!(storage_mode.snapshot_interval_secs()),
        );
        // The handshake budget of each TLS listener and its bound, when
        // the run has one (records 0067, 0082).
        if runtime.listeners.iter().any(|l| l.tls.is_some()) {
            details.insert(
                "max_handshakes".into(),
                json!(limits.settings.tls_max_handshakes),
            );
            details.insert(
                "handshake_ms".into(),
                json!(limits.settings.bounds.tls_handshake.as_millis() as u64),
            );
        }
        details.insert(
            "auth_per_source".into(),
            json!(limits.settings.auth_per_source),
        );
        details.insert("single_owner".into(), json!(crate::net::single_owner()));
        details.insert(
            "outgoing_packet_identifier_bitmap_bits".into(),
            json!(pi_bitmap_bits),
        );
        details.insert(
            "outgoing_packet_identifier_fallback_probes".into(),
            json!(pi_candidate_limit.saturating_sub(usize::from(pi_bitmap_bits))),
        );
        details.insert(
            "qos0_window".into(),
            json!(mqttiumd_core::owner::QOS0_WINDOW),
        );
        details.insert(
            "qos0_output_reserve".into(),
            json!(net::QOS0_OUTPUT_RESERVE),
        );
        details.insert(
            "session_expiry_timer_slots".into(),
            json!(capacities.sessions),
        );
        details.insert(
            "session_expiry_per_turn".into(),
            json!(SESSION_EXPIRY_PER_TURN),
        );
    }
    readiness
}

/// The name of what the listeners ask of a client.
fn profile(runtime: &Runtime<'_>) -> &'static str {
    if runtime.listeners.iter().any(|l| l.mode.is_pinned()) {
        "mtls-will-pubsub-v1"
    } else {
        "tcp-will-pubsub-v1"
    }
}

/// The `tls_profile` event of a run with client certificates, and
/// `will_capabilities`.
pub(super) fn capabilities(runtime: &Runtime<'_>, events: &Events) -> Result<(), Failure> {
    let limits = &runtime.limits;
    let capacities = limits.capacities();
    if let Some(security) = &runtime.security {
        events
            .emit(
                "tls_profile",
                json!({
                    "details": {
                        "version": "TLS1.3",
                        "client_certificate": "required",
                        "policy_fingerprint": hex_domain(security.policy.storage().fingerprint),
                        "max_handshakes": limits.settings.tls_max_handshakes,
                        "handshake_ms": limits.settings.bounds.tls_handshake.as_millis() as u64,
                        "handshake_bytes": security::HANDSHAKE_BYTES,
                        "certificate_bytes": limits.settings.client_chain.certificate_bytes,
                        "chain_bytes": security::CHAIN_BYTES,
                        "chain_certificates": limits.settings.client_chain.certificates,
                        "tls_buffer_bytes": security::TLS_BUFFER_BYTES,
                        "resumption": false,
                        "early_data": false,
                    },
                }),
            )
            .map_err(event_failure)?;
    }
    events
        .emit(
            "will_capabilities",
            json!({
                "details": {
                    "will": true,
                    // The highest Will QoS accepted: 0, 1 and 2 are.
                    "will_qos": 2,
                    "will_retain": true,
                    "will_delay_interval": u32::MAX,
                    "will_message_expiry": true,
                    "max_will_intents": capacities.wills,
                    "max_will_receipt_bytes": 8388608,
                },
            }),
        )
        .map_err(event_failure)?;
    Ok(())
}

/// The readiness line, the first of the standard output.
pub(super) fn say_ready(
    runtime: &Runtime<'_>,
    address: SocketAddr,
    storage_mode: crate::stored_memory::StorageMode,
) {
    let profile = profile(runtime);
    let mode = if crate::net::single_owner() {
        "single-owner"
    } else {
        "threaded"
    };
    let reason = crate::net::io_mode_reason();
    let io = format!(", io={mode} ({reason})");
    match storage_mode {
        crate::stored_memory::StorageMode::Durable => {
            crate::console::out(format_args!("mqttiumd ready {address} ({profile}{io})"));
        }
        crate::stored_memory::StorageMode::Log => {
            crate::console::out(format_args!(
                "mqttiumd ready {address} ({profile}, storage=log, durability={}{io})",
                storage_mode.durability_guarantee()
            ));
        }
        crate::stored_memory::StorageMode::Volatile { .. } => {
            crate::console::out(format_args!(
                "mqttiumd ready {address} ({profile}, storage=volatile, durability={}{io})",
                storage_mode.durability_guarantee()
            ));
        }
    }
}

/// The start-up report: what each socket exposes, and how. It
/// follows the readiness line, which stays the first.
/// A reader that stopped after the readiness line (a closed pipe)
/// never stops the broker.
pub(super) fn say_listeners(runtime: &Runtime<'_>, bound: &[(security::ListenerId, SocketAddr)]) {
    use std::io::Write as _;
    let mut out = std::io::stdout().lock();
    for (id, address) in bound {
        if let Some(listener) = runtime.listeners.get(id.index()) {
            let _ = writeln!(
                out,
                "mqttiumd listener {address}: {}",
                listener_mode(listener)
            );
        }
    }
    let _ = out.flush();
}

/// Warns where the system does not say what waits in a socket.
#[cfg(target_os = "linux")]
pub(super) fn warn_of_unread_sockets(
    sockets: &[(security::ListenerId, TcpListener)],
    events: &Events,
) -> Result<(), Failure> {
    if !sockets
        .iter()
        .all(|(_, socket)| crate::net::diag::answers(socket))
    {
        let warning = "the system does not say what waits in a socket (module tcp_diag): a \
                       client that falls silent while the broker does not read it is found \
                       only once it is read";
        crate::console::err(format_args!("mqttiumd: warning: {warning}"));
        events
            .emit("startup_warning", json!({"details": {"warning": warning}}))
            .map_err(event_failure)?;
    }
    Ok(())
}
