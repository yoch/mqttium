//! The answers of the store do not all reach the core by the same way, nor
//! always in the order in which the store did the commands: on the direct
//! (volatile) store that of a command on a message is taken at once, those of
//! the end of a session, of a read and of a page of a purge at the next pass
//! over the answers.
use super::reconcile_schedules::{narrowing_rules, queued_for_offline};
use super::settled_wait::{START, connected, quiesce, with_settling_store_in};
use super::*;

const VOLATILE: crate::stored_memory::StorageMode = crate::stored_memory::StorageMode::Volatile {
    snapshot_interval: None,
};

const SUBSCRIBE_T: [u8; 7] = [0, 1, 0, 0, 1, b't', 1];

/// A message is claimed for a client whose connection goes before the answer:
/// it is certainly never sent. It expires with the session, and the turn that
/// ends it comes when the store has ended the session and the core does not
/// know it yet.
#[test]
fn a_message_never_sent_that_expires_with_its_session_does_not_stop_the_broker() {
    with_settling_store_in(Limits::BOUNDED, VOLATILE, 128, |runtime, clock, _| {
        runtime.queue(Input::MaintainReceipts).unwrap();
        until(runtime, |r| r.owner.collection_ready());
        let minute = SessionExpiry::After(60);
        let (first, mut client) = connected(runtime, b"gone", minute);
        runtime.packet(first, 0x82, SUBSCRIBE_T.to_vec()).unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        runtime.close(first, "test_offline").unwrap();
        quiesce(runtime);
        let (source, mut publisher) = connected(runtime, b"publisher", SessionExpiry::Never);
        let message = vec![0, 1, b't', 0, 1, 5, 0x02, 0, 0, 0, 60, b'x'];
        runtime.packet(source, 0x32, message).unwrap();
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        runtime.test_controls.hold_delivery_claimed = true;
        let (second, _client) = connected(runtime, b"gone", minute);
        until(runtime, |r| !r.test_controls.held_results.is_empty());
        runtime.close(second, "test_offline").unwrap();
        quiesce(runtime);
        let claimed = runtime
            .test_controls
            .held_results
            .pop()
            .expect("the answer of the claim");
        runtime.inputs.push_back(claimed);
        quiesce(runtime);
        assert_eq!(runtime.owner.session_owners().count(), 2);

        clock.set(SessionClockReading {
            tick: START.tick + 61_000_000_000,
            ..START
        });
        // The traffic of the others asks for it every few passes.
        runtime.control_inputs.push_back(Input::MaintainReceipts);
        let pass = runtime.turn_at(Instant::now());
        assert!(pass.is_ok(), "the broker stops: {pass:?}");
        quiesce(runtime);
        assert_eq!(runtime.owner.session_owners().count(), 1);
    });
}

/// A client may read a topic no longer, and a page of the messages stored for
/// it is read just before they are removed. Both answers are taken together:
/// it receives none of them, and stays connected.
#[test]
fn a_page_read_before_a_reload_removes_its_messages_does_not_close_the_client() {
    with_runtime(128, |runtime, _| {
        let _publisher = queued_for_offline(runtime, 8);
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"narrowed"))
            .unwrap();
        until(runtime, |r| !r.stored_reads.in_flight.is_empty());
        runtime.reload_begin_rules(narrowing_rules());
        runtime.reload_progress(Instant::now()).unwrap();
        assert!(runtime.reload_pages().is_some_and(|(out, ..)| out));
        thread::sleep(Duration::from_millis(200));
        client
            .set_read_timeout(Some(Duration::from_millis(1)))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.reload.event.is_some() {
            assert!(Instant::now() < deadline, "the reload did not end");
            runtime.turn_at(Instant::now()).unwrap();
            while let Ok((first, _)) = try_read_frame(&mut client) {
                assert_ne!(first & 0xf0, 0x30, "a message that it may not read");
            }
        }
        let peer = runtime.peers.get(&generation);
        assert!(
            peer.is_some_and(|peer| peer.closing().is_none()),
            "the client is closed"
        );
    });
}
