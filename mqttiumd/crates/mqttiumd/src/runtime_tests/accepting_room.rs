//! The messages being accepted, from their admission to the answer of the
//! store, have a room of their own (`Transit::accepting`): 4 MiB here, as on
//! the smallest machine.
use super::external_release::connected;
use super::page_admission::{Writers, page_state, received, served, with_writers};
use super::*;

/// A client sends six messages of almost 1 MiB at once. The fifth finds no room and
/// waits, without the coordinator's tick, for the store to answer for one of
/// those before it: each is acknowledged, in order.
#[test]
fn a_message_waits_for_the_room_of_those_being_accepted() {
    with_writers(Writers::Threaded, 1 << 26, 16, |runtime| {
        // A slow store does not end the client here (`mqttiumd_credit_timeout`).
        runtime.limits.settings.bounds.credit = 2 * PATIENCE;
        let (publisher, mut client) = connected(runtime, b"large", SessionExpiry::Never);
        for id in 1..=6u8 {
            let mut body = vec![0, 1, b'a' + id, 0, id, 0];
            // The largest packet, but for its header of four bytes.
            body.resize(codec::ANNOUNCED_PACKET_BYTES as usize - 4, b'p');
            runtime.packet(publisher, 0x33, body).unwrap();
        }
        let (mut waited, mut acknowledged) = (false, Vec::new());
        let (all, end) = served(runtime, PATIENCE, |runtime| {
            waited |= runtime.capacity_waiters > 0;
            for (kind, body) in received(&mut client) {
                assert_eq!(kind, 0x40, "PUBACK");
                acknowledged.push(body[1]);
            }
            acknowledged.len() == 6
        });
        assert!(all, "{acknowledged:?}: {}", page_state(runtime, &end));
        assert_eq!(acknowledged, [1, 2, 3, 4, 5, 6]);
        assert!(waited, "every message found room");
    });
}
