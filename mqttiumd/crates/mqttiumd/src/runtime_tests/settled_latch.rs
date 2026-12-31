//! A closing record's settlement stays reached: once its generation's
//! inputs are disposed of and no release of its session is unresolved,
//! a successor resuming the session may start releases of its own, and
//! these never hold the earlier generation's last closing fact.
use super::business_room::{Mode, round};
use super::release_close::{connack, requested, until_gone, with_store};
use super::release_path::{
    at_pubrec, hold_the_last_reply_place, no_reply_room, release_the_room, serve_frames,
};
use super::*;

/// The core refuses every `ConnectionClosed` for want of result slots.
fn refuse_connection_closed(input: &Input) -> bool {
    matches!(input, Input::ConnectionClosed { .. })
}

/// A's exchange 7 is at PUBREC, and A's transport is lost: A's close is
/// settled (nothing of A is undisposed, no release is unresolved), but its
/// last closing fact (`ConnectionClosed`) is refused while the test says
/// so. B connects with A's Client Identifier and resumes the session; with
/// no reply room, B's PUBREL of 7 is recorded (`ReleaseRequested`): a
/// release of the session unresolved, B's. Once A's fact is no longer
/// refused, A's closing record retires while B's release is still held,
/// and B's release commits once the room returns.
fn a_successor_release_does_not_hold_a_settled_close(mode: Mode) {
    with_store(mode, 128, |runtime, _directory| {
        let label = format!("{mode:?}");
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (a, _a_client, session) =
            at_pubrec(runtime, mode, b"settled-latch", SessionExpiry::Never);
        runtime.test_controls.force_result_slots = Some(refuse_connection_closed);
        runtime.close(a, "transport_error").unwrap();
        until_gone(runtime, a, "the transport closed");
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert!(
            runtime.closing_generations.contains_key(&a),
            "{label}: A retired with its last fact refused; {}",
            runtime.rest_report()
        );
        let (b, mut b_client) = peer(runtime);
        runtime
            .connect(b, connect_packet(b"settled-latch"))
            .unwrap();
        let frames = serve_frames(
            runtime,
            &mut [&mut b_client],
            Duration::from_secs(5),
            |frames| connack(&frames[0]).is_some(),
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "{label}: B resumes the session: {frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            runtime.closing_generations.contains_key(&a),
            "{label}: A's last fact was not held back; {}",
            runtime.rest_report()
        );
        no_reply_room(runtime, mode);
        runtime.packet(b, 0x62, vec![0, 7]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert_eq!(requested(runtime), 1, "{label}: {}", runtime.rest_report());
        assert!(runtime.owner.releases_unresolved(session), "{label}");
        runtime.test_controls.force_result_slots = None;
        let deadline = Instant::now() + Duration::from_secs(2);
        while runtime.closing_generations.contains_key(&a) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.closing_generations.contains_key(&a),
            "{label}: B's release holds A's settled close; {}",
            runtime.rest_report()
        );
        assert_eq!(requested(runtime), 1, "{label}: B's release was not held");
        release_the_room(runtime);
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.owner.releases_unresolved(session) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.owner.releases_unresolved(session),
            "{label}: B's release never committed; {}",
            runtime.rest_report()
        );
        assert!(runtime.peers.contains_key(&b), "{label}: B closed");
    });
}

#[test]
fn direct_a_successor_release_does_not_hold_a_settled_close() {
    a_successor_release_does_not_hold_a_settled_close(Mode::Direct);
}

#[test]
fn threaded_a_successor_release_does_not_hold_a_settled_close() {
    a_successor_release_does_not_hold_a_settled_close(Mode::Threaded);
}
