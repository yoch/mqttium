//! A CONNECT held by a policy reload is forgotten with its connection: a
//! client of a touched principal that connects, is held, and goes before
//! its deadline leaves nothing behind, so clients that reconnect and go
//! during a long event never hold more CONNECTs (their Wills included)
//! than there are live connections.

use super::reconcile_schedules::{narrowing_rules, until_reconciled};
use super::*;

fn held_count(runtime: &Runtime<'_>) -> usize {
    runtime.reload_held_count()
}

#[test]
fn a_held_connect_goes_with_its_connection() {
    with_runtime(128, |runtime, _directory| {
        // The event is not driven: it stays under way.
        runtime.reload_begin_rules(narrowing_rules());
        const CLIENTS: usize = 8;
        for round in 0..CLIENTS {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                will: Some(mqttiumd_contract::will::WillSpec {
                    retain: false,
                    qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                    topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
                    payload: SharedBytes::copy_from(&[0; 512], 1024).unwrap(),
                    properties: Default::default(),
                }),
                ..connect_packet(format!("gone-{round}").as_bytes())
            };
            runtime.connect(generation, connect).unwrap();
            pump(runtime);
            assert!(runtime.reload_holds(generation), "the CONNECT was not held");
            drop(client);
            until(runtime, |r| !r.peers.contains_key(&generation));
            assert!(
                held_count(runtime) <= runtime.peers.len(),
                "round {round}: {} CONNECTs held for {} live connections",
                held_count(runtime),
                runtime.peers.len()
            );
            assert!(
                !runtime.reload_holds(generation),
                "round {round}: the CONNECT of a gone connection is still held"
            );
        }
        assert_eq!(
            held_count(runtime),
            0,
            "the held CONNECTs outlived their connections"
        );
        until_reconciled(runtime, |r| r.reload.event.is_none());
    });
}

/// Two CONNECTs held at once: the one whose connection goes is forgotten,
/// the other stays held with its ClientID reserved, and is released, with
/// one CONNACK, once the event ends.
#[test]
fn a_held_connect_that_goes_leaves_the_other_held() {
    with_runtime(128, |runtime, _directory| {
        runtime.reload_begin_rules(narrowing_rules());
        let (kept, mut kept_client) = peer(runtime);
        let (gone, gone_client) = peer(runtime);
        let with_will = |client: &[u8]| codec::Connect {
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                topic: SharedBytes::copy_from(b"will", 1024).unwrap(),
                payload: SharedBytes::copy_from(&[0; 16], 1024).unwrap(),
                properties: Default::default(),
            }),
            ..connect_packet(client)
        };
        runtime.connect(kept, with_will(b"held-kept")).unwrap();
        runtime.connect(gone, with_will(b"held-gone")).unwrap();
        pump(runtime);
        assert!(runtime.reload_holds(kept) && runtime.reload_holds(gone));
        drop(gone_client);
        until(runtime, |r| !r.peers.contains_key(&gone));
        assert!(
            !runtime.reload_holds(gone),
            "the gone CONNECT is still held"
        );
        assert!(runtime.reload_holds(kept), "the live CONNECT was forgotten");
        assert!(
            runtime.reload_holds_client(b"held-kept"),
            "the live CONNECT's ClientID is no longer reserved"
        );
        assert!(!runtime.reload_holds_client(b"held-gone"));
        assert_eq!(held_count(runtime), 1);
        until_reconciled(runtime, |r| r.reload.event.is_none());
        // Released once: one CONNACK, and none after it, the run served
        // all along (the reads do not block it).
        kept_client
            .set_read_timeout(Some(Duration::from_millis(5)))
            .unwrap();
        let mut connacks = 0;
        let mut quiet_until = None;
        let deadline = Instant::now() + PATIENCE;
        while Instant::now() < deadline && quiet_until.is_none_or(|until| Instant::now() < until) {
            pump(runtime);
            if let Ok((first, _)) = try_read_frame(&mut kept_client)
                && first == 0x20
            {
                connacks += 1;
                quiet_until.get_or_insert(Instant::now() + Duration::from_millis(200));
            }
        }
        assert_eq!(
            connacks, 1,
            "the held CONNECT was answered {connacks} times"
        );
    });
}
