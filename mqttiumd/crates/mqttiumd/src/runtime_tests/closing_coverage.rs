//! The closing record's paths the witnesses of its structure did not take:
//! a fresh publication and its PUBREL both DEFERRED when the transport is
//! lost (the seal itself sorts them); a generation sealed while its open
//! is outstanding, whose open commits after the seal, or fails after it;
//! and a close refused for a held release, which stays refused, the passes
//! still reaching a wait, after another connection's input makes a pass
//! productive.
use super::business_room::{Mode, round};
use super::ends_take_their_turn::at_its_limit;
use super::release_close::{
    detached, inspect, no_reply_room, record, releases_committed, requested, until_gone, with_store,
};
use super::release_path::{at_pubrec, hold_the_last_reply_place, release_the_room};
use super::settled_wait::{passes_until_wait, unmatched_publication};
use super::*;

/// The deferred inputs of `generation`.
fn deferred_of(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> usize {
    runtime
        .deferred_inputs
        .iter()
        .filter(|input| input_connection(input) == Some(generation))
        .count()
}

/// One exchange slot, which A's exchange 7 holds at PUBREC; no reply room.
/// A sends a new QoS 2 PUBLISH of 2 (it waits for the slot, deferred), the
/// PUBREL of 2, deferred behind it, and the PUBREL of 7, which its known
/// exchange records at once; then its transport is lost. The two wait for the
/// slot until the limit of an end (`EndWait`), then the seal sorts them: the
/// PUBLISH of 2 is discarded and suppresses the PUBREL of 2. Nothing of A
/// stays deferred; exchange 2 never exists; once the room returns, the
/// release of 7 commits before the detach.
fn a_deferred_fresh_publication_and_its_pubrel_at_the_seal(mode: Mode) {
    with_store(mode, 1, |runtime, directory| {
        let label = format!("{mode:?}");
        let _clients = hold_the_last_reply_place(runtime, mode);
        let (a, _a_client, session) =
            at_pubrec(runtime, mode, b"deferred-fresh", SessionExpiry::After(3600));
        no_reply_room(runtime, mode);
        runtime.packet(a, 0x34, publish_body(2)).unwrap();
        runtime.packet(a, 0x62, vec![0, 2]).unwrap();
        runtime.packet(a, 0x62, vec![0, 7]).unwrap();
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert_eq!(
            deferred_of(runtime, a),
            2,
            "{label}: the PUBLISH of 2 and its PUBREL wait deferred; {}",
            runtime.rest_report()
        );
        assert_eq!(requested(runtime), 1, "{label}: {}", runtime.rest_report());
        runtime.close(a, "transport_error").unwrap();
        at_its_limit(runtime, a);
        until_gone(runtime, a, "sealed at its limit");
        assert_eq!(
            deferred_of(runtime, a),
            0,
            "{label}: sealed with a deferred input"
        );
        for _ in 0..4 {
            round(runtime, Instant::now());
        }
        assert_eq!(requested(runtime), 1, "{label}: {}", runtime.rest_report());
        assert_eq!(
            runtime
                .owner
                .exchange(session, InboundPacketId::new(2).unwrap()),
            None,
            "{label}"
        );
        release_the_room(runtime);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !detached(directory, session) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(detached(directory, session), "{label}: no detach");
        assert_eq!(record(directory, session), None, "{label}");
        assert_eq!(releases_committed(directory), 1, "{label}");
        assert!(
            !inspect(directory)
                .inbound
                .contains_key(&(session, InboundPacketId::new(2).unwrap())),
            "{label}: exchange 2 exists"
        );
    });
}

#[test]
fn direct_a_deferred_fresh_publication_and_its_pubrel_at_the_seal() {
    a_deferred_fresh_publication_and_its_pubrel_at_the_seal(Mode::Direct);
}

#[test]
fn threaded_a_deferred_fresh_publication_and_its_pubrel_at_the_seal() {
    a_deferred_fresh_publication_and_its_pubrel_at_the_seal(Mode::Threaded);
}

/// Serves `runtime` without stepping its inputs until the answer of the
/// open `operation` is queued; returns its place in the control lane.
fn answer_queued(runtime: &mut Runtime<'_>, operation: OperationId) -> usize {
    let deadline = Instant::now() + PATIENCE;
    loop {
        runtime.writer_results().unwrap();
        if let Some(index) = runtime.control_inputs.iter().position(|input| {
            matches!(input, Input::StoreResult { operation: answered, .. } if *answered == operation)
        }) {
            return index;
        }
        assert!(Instant::now() < deadline, "the open was never answered");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A connects (its session to stay an hour when it closes); its open is submitted
/// and its transport is lost before the open's answer is applied: A is
/// sealed with its open outstanding (no session known yet). `commits`: the
/// open commits after the seal; its record learns the session, becomes its
/// incumbent, queues its closing facts and retires once they are applied:
/// the session is detached in the store and no incumbent is left.
/// Otherwise the open's answer is a certain rejection: the record retires
/// when the open resolves, and no session or incumbent is left.
fn an_open_sealed_before_its_answer(commits: bool) {
    with_store(Mode::Threaded, 128, |runtime, directory| {
        let (a, _a_client) = peer(runtime);
        let connect = codec::Connect {
            expiry: SessionExpiry::After(3600),
            ..connect_packet(b"sealed-open")
        };
        runtime.connect(a, connect).unwrap();
        let deadline = Instant::now() + PATIENCE;
        let operation = loop {
            if let Some(operation) = runtime
                .session_requests
                .values()
                .find(|request| request.connection == a)
                .and_then(|request| request.operation)
            {
                break operation;
            }
            assert!(Instant::now() < deadline, "A's open was never submitted");
            runtime.writer_results().unwrap();
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            thread::sleep(Duration::from_millis(1));
        };
        let index = answer_queued(runtime, operation);
        runtime.close(a, "transport_error").unwrap();
        let closing = &runtime.closing_generations[&a];
        assert!(
            closing.opening && closing.session.is_none(),
            "not sealed opening"
        );
        if !commits {
            let Some(Input::StoreResult {
                effect, operation, ..
            }) = runtime.control_inputs.remove(index)
            else {
                panic!("the open's answer");
            };
            runtime.control_inputs.push_back(Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    mqttiumd_contract::outcome::RejectReason::SessionCapacityExceeded,
                )),
            });
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.closing_generations.contains_key(&a) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.closing_generations.contains_key(&a),
            "commits {commits}: the record never retired; {}",
            runtime.rest_report()
        );
        assert!(
            runtime.incumbents.values().all(|old| *old != a),
            "commits {commits}: A is left an incumbent"
        );
        assert!(runtime.session_requests.is_empty(), "commits {commits}");
        if commits {
            let session = runtime.sessions[b"sealed-open".as_slice()].id;
            let deadline = Instant::now() + Duration::from_secs(5);
            while !detached(directory, session) && Instant::now() < deadline {
                round(runtime, Instant::now());
                thread::sleep(Duration::from_millis(1));
            }
            assert!(detached(directory, session), "the session was not detached");
        } else {
            assert!(
                !runtime.sessions.contains_key(b"sealed-open".as_slice()),
                "a session of the rejected open"
            );
        }
    });
}

#[test]
fn an_open_sealed_before_its_commit_retires_after_its_closing_facts() {
    an_open_sealed_before_its_answer(true);
}

#[test]
fn an_open_sealed_before_its_rejection_retires_when_it_resolves() {
    an_open_sealed_before_its_answer(false);
}

/// A close refused for a held release stays refused: A's PUBREL of 7 is
/// recorded for want of reply room and its transport is lost; its closing
/// facts are refused in their lane (the release is unresolved), and the
/// passes reach a wait. Another connection's input then makes a pass
/// productive, which forgets the lanes' refusals: A's close is refused
/// again, and the passes reach a wait again. Once the room returns, the
/// release commits, then the session is detached.
#[test]
fn a_close_refused_for_a_held_release_stays_refused_past_a_productive_pass() {
    with_store(Mode::Direct, 128, |runtime, directory| {
        let (other, _other_client) = connected(runtime, b"closing-other");
        let _clients = hold_the_last_reply_place(runtime, Mode::Direct);
        let (a, _a_client, session) = at_pubrec(
            runtime,
            Mode::Direct,
            b"closing-held",
            SessionExpiry::After(3600),
        );
        no_reply_room(runtime, Mode::Direct);
        runtime.packet(a, 0x62, vec![0, 7]).unwrap();
        runtime.close(a, "transport_error").unwrap();
        // The end lets the PUBREL be taken first, then waits for its transport.
        until_gone(runtime, a, "the transport closed");
        let held = |runtime: &Runtime<'_>| {
            !(runtime.closing_facts() == 0)
                && runtime.closing_generations.contains_key(&a)
                && requested(runtime) == 1
        };
        let passes = passes_until_wait(runtime);
        assert!(
            held(runtime),
            "a wait after {passes} passes: {}",
            runtime.rest_report()
        );
        runtime
            .packet(other, 0x30, unmatched_publication(1))
            .unwrap();
        let passes = passes_until_wait(runtime);
        assert!(
            held(runtime),
            "after a productive pass, a wait after {passes} passes: {}",
            runtime.rest_report()
        );
        assert!(!detached(directory, session), "detached before the release");
        release_the_room(runtime);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !detached(directory, session) && Instant::now() < deadline {
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            detached(directory, session),
            "no detach; {}",
            runtime.rest_report()
        );
        assert_eq!(releases_committed(directory), 1);
        assert!(runtime.closing_generations.is_empty(), "not retired");
    });
}
