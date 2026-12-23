//! A retained Will published during a constant flow of retained QoS 0
//! messages: the owner holds one such command at a time and the Will
//! waits for it (record 0071), for that one and not for the end of the
//! flow. On the real writer and SQLite store.
use super::*;

const WILL: &[u8] = b"atelier/presence/status";
/// The messages the publisher has sent before the Will is owed: more than
/// the store commits, one at a time, while a Will is read and admitted.
const SENT: usize = 200;

/// The retained payload of `topic` in the store.
fn stored(directory: &Path, topic: &[u8]) -> bool {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .retained
        .contains_key(topic)
}

/// The messages of the flow the owner has not admitted yet.
fn waiting(runtime: &Runtime<'_>) -> usize {
    (runtime.inputs.all().chain(&runtime.deferred_inputs))
        .filter(|input| {
            matches!(
                input,
                Input::Packet {
                    packet: InboundPacket::Publish { .. },
                    ..
                }
            )
        })
        .count()
}

#[test]
fn a_retained_will_is_published_before_the_end_of_a_retained_qos0_flow() {
    with_runtime(1024, |runtime, directory| {
        let (dying, mut dying_client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            clean_start: true,
            expiry: SessionExpiry::OnDisconnect,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: true,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(WILL, 1024).unwrap(),
                payload: SharedBytes::copy_from(b"offline", 1024).unwrap(),
            }),
            ..connect_packet(b"presence")
        };
        runtime.connect(dying, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut dying_client).0, 0x20);
        let (publisher, _publishing) = connected(runtime, b"retained-flow");
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| r.owner.will_discovery_owed());
        for _ in 0..SENT {
            runtime
                .packet(publisher, 0x31, vec![0, 1, b'r', 0, b'v'])
                .unwrap();
        }
        assert!(waiting(runtime) > SENT / 2);
        until(runtime, |r| waiting(r) == 0 || stored(directory, WILL));
        assert!(
            waiting(runtime) != 0,
            "the retained Will waited for the end of the flow"
        );
        // The flow goes on after it, to its end.
        until(runtime, |r| waiting(r) == 0 && r.inflight.is_empty());
        assert!(stored(directory, b"r"));
    });
}
