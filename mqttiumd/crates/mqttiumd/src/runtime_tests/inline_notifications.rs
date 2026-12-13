//! The notifications an inline dispatch leaves for the delivery shards are
//! handled outside the sink's vectors: a close made while they are handled
//! may drain the inputs again, and an inline step nested there must find
//! the vectors empty.
use super::*;

/// With delivery shards, X is attached and holds a tracked PINGRESP whose
/// receipt is not collected; Y has a PINGREQ queued. An inline dispatch
/// left an attach notification for X (a second one: X's route is already
/// installed, so the attach closes X, `shard_attached_twice`) and a work
/// notification for Y. Handling them closes X, whose close collects the
/// PINGRESP's receipt and drains again: Y's PINGREQ is stepped and
/// dispatched inline there. That must not fail, and Y's work notification
/// is handled once.
#[test]
fn a_close_while_shard_notifications_are_handled_meets_empty_sink_vectors() {
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, _| {
            let (x, mut x_client) = connected(runtime, b"inline-x");
            let (y, mut y_client) = connected(runtime, b"inline-y");
            until(runtime, |r| r.frames.is_empty());
            runtime.packet(x, 0xc0, Vec::new()).unwrap();
            runtime.drain_inputs().unwrap();
            assert_eq!(read_frame(&mut x_client).0, 0xd0);
            assert!(
                runtime
                    .frames
                    .values()
                    .any(|frame| frame.connection.generation == x),
                "X's PINGRESP is not tracked"
            );
            let x_key = ConnectionKey {
                session: runtime.peers[&x].session.expect("X's session"),
                generation: x,
            };
            let y_session = runtime.peers[&y].session.expect("Y's session");
            runtime.packet(y, 0xc0, Vec::new()).unwrap();
            runtime.sink_attach_ready.push(x_key);
            runtime.sink_work_targets.push(y_session);
            runtime.inline_shard_ready().unwrap();
            assert!(
                runtime
                    .peers
                    .get(&x)
                    .is_none_or(|peer| peer.retire_code().is_some()),
                "X was not closed by its second attach"
            );
            assert!(
                runtime.sink_attach_ready.is_empty()
                    && runtime.sink_work_targets.is_empty()
                    && runtime.sink_suback_ready.is_empty(),
                "a notification was left in the sink's vectors"
            );
            assert_eq!(read_frame(&mut y_client).0, 0xd0, "Y's PINGRESP");
        },
    );
}
