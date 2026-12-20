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
