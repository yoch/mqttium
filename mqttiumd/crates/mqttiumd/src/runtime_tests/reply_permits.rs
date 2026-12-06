//! The answers of the store that release refused inputs can always be
//! read: the control lane's answers (lifecycle and Will results, receipt
//! collections) are admitted end to end, a permit reserved before the
//! request is accepted and returned once the answer's input is disposed of.
//!
//! Each case runs on the direct store and on the threaded writer. The
//! answers and the collection are the store's own; what refuses the
//! lifecycle results is a forced refusal for result slots
//! (`force_result_slots`), as a result that needs a control receipt is
//! refused while they are all taken.
use super::*;
use super::settled_wait::with_settling_store;
use std::cell::Cell;

thread_local! {
    /// Whether the lifecycle results of this thread's runtime are refused.
    static REFUSED: Cell<bool> = const { Cell::new(false) };
}

/// A result the core refuses for result slots while `REFUSED` is set.
fn refused_result(input: &Input) -> bool {
    REFUSED.with(Cell::get) && matches!(input, Input::StoreResult { .. })
}

/// The two writers a case runs on.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Direct,
    Threaded,
}

fn with_mode(mode: Mode, test: impl FnOnce(&mut Runtime<'_>)) {
    REFUSED.with(|r| r.set(false));
    match mode {
        Mode::Direct => with_settling_store(
            Limits::BOUNDED,
            crate::writer::StorageMode::Durable,
            |runtime, _| test(runtime),
        ),
        Mode::Threaded => with_runtime(64, |runtime, _| test(runtime)),
    }
}

/// One served round of the coordinator, its deadlines due at `now`.
fn round(runtime: &mut Runtime<'_>, now: Instant) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.due_deadlines_at(now).unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// Rounds until `condition` holds or the patience is spent; whether it held.
fn rounds_until(
    runtime: &mut Runtime<'_>,
    now: impl Fn() -> Instant,
    condition: impl Fn(&Runtime<'_>) -> bool,
) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition(runtime) {
        if Instant::now() >= deadline {
            return false;
        }
        round(runtime, now());
        thread::sleep(Duration::from_millis(1));
    }
    true
}

/// The receipt window registered, then `publications` QoS 1 publications
/// acknowledged: their receipts, consumed, make the next maintenance a
/// collection. Returns the receipt span then.
fn consumed_receipts(runtime: &mut Runtime<'_>, publications: u16) -> usize {
    runtime.queue(Input::MaintainReceipts).unwrap();
    assert!(
        rounds_until(runtime, Instant::now, |r| r.owner.collection_ready()),
        "the receipt window was not registered"
    );
    let (publisher, mut client) = connected(runtime, b"receipts-publisher");
    for id in 1..=publications {
        let [high, low] = id.to_be_bytes();
        runtime
            .packet(publisher, 0x32, vec![0, 1, b'r', high, low, 0, b'v'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x40, "PUBACK {id}");
    }
    runtime.owner.receipt_status().expect("receipts are kept").1
}

/// `count` session opens whose answers the core refuses: they wait in the
/// control lane, and so do the answers to the resolutions their deadlines
/// ask for. Returns the clients and the most answers the lane held.
fn retained_opens(runtime: &mut Runtime<'_>, count: usize) -> (Vec<TcpStream>, usize) {
    runtime.force_result_slots = Some(refused_result);
    REFUSED.with(|r| r.set(true));
    let mut clients = Vec::new();
    for index in 0..count {
        let (generation, client) = peer(runtime);
        runtime
            .connect(
                generation,
                connect_packet(format!("retained-{index}").as_bytes()),
            )
            .unwrap();
        clients.push(client);
    }
    let mut most = 0;
    let held = rounds_until(runtime, Instant::now, |r| r.control_answers() >= count);
    assert!(
        held,
        "the {count} open answers were not retained: {}",
        runtime.control_answers()
    );
    // Each open's resolution deadline passes, several times over.
    for step in 1..=8u64 {
        let later = Instant::now() + Duration::from_secs(2 * step);
        for _ in 0..16 {
            round(runtime, later);
            most = most.max(runtime.control_answers());
            thread::sleep(Duration::from_millis(1));
        }
    }
    (clients, most)
}

/// The open major: a lane of refused lifecycle answers, the answers of
/// both the opens and the resolutions their deadlines ask for, holds the
/// receipt collection that releases them. The collection is the store's
/// own answer to the registration asked for behind them; it is read and
/// applied, and the refused results then go through.
fn a_real_collection_behind_retained_answers_is_applied(mode: Mode) {
    with_mode(mode, |runtime| {
        let _clients = released_by_a_real_collection(runtime, mode);
    });
}

/// The case above: sixteen opens refused, then released by the collection
/// asked for behind their answers, once it is applied. Their clients.
fn released_by_a_real_collection(runtime: &mut Runtime<'_>, mode: Mode) -> Vec<TcpStream> {
    let span = consumed_receipts(runtime, 80);
    let (clients, most) = retained_opens(runtime, 16);
    runtime.queue(Input::MaintainReceipts).unwrap();
    let applied = rounds_until(runtime, Instant::now, |r| {
        r.owner.receipt_status().is_some_and(|(_, now, _)| now < span)
    });
    let retained = runtime.control_answers();
    REFUSED.with(|r| r.set(false));
    runtime.force_result_slots = None;
    assert!(
        applied,
        "{mode:?}: the collection behind {retained} retained answers (at most {most}) was never applied"
    );
    clients
}

#[test]
fn direct_a_real_collection_behind_retained_answers_is_applied() {
    a_real_collection_behind_retained_answers_is_applied(Mode::Direct);
}

#[test]
fn threaded_a_real_collection_behind_retained_answers_is_applied() {
    a_real_collection_behind_retained_answers_is_applied(Mode::Threaded);
}

/// A full normal pool: the lifecycle answers the control lane retains are
/// those whose requests were admitted with room for their answer, sixteen
/// opens and at most four resolutions, however often the deadlines of the
/// refused opens ask for another resolution. The resolutions beyond wait
/// for a returned permit, none lost: once the refusals end, every open
/// goes through.
fn retained_answers_never_exceed_the_reserved_pools(mode: Mode) {
    with_mode(mode, |runtime| {
        let (_clients, most) = retained_opens(runtime, 16);
        REFUSED.with(|r| r.set(false));
        runtime.force_result_slots = None;
        let opened = rounds_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.control_answers() == 0
        });
        assert!(
            most <= 16 + 4,
            "{mode:?}: the control lane retained {most} answers"
        );
        assert!(opened, "{mode:?}: the refused opens did not go through");
    });
}

#[test]
fn direct_retained_answers_never_exceed_the_reserved_pools() {
    retained_answers_never_exceed_the_reserved_pools(Mode::Direct);
}

#[test]
fn threaded_retained_answers_never_exceed_the_reserved_pools() {
    retained_answers_never_exceed_the_reserved_pools(Mode::Threaded);
}

/// A lost Persist is recovered by resolution: once the collection has
/// released the refused opens and their resolution permits, an open whose
/// answer the store loses (`LOST_OPEN_ANSWERS`) is read back by the
/// resolution its deadline asks for, and its session opens.
fn a_lost_persist_is_recovered_by_resolution(mode: Mode) {
    with_mode(mode, |runtime| {
        let _clients = released_by_a_real_collection(runtime, mode);
        let client_id = format!("lost-open-{mode:?}-{:?}", thread::current().id());
        crate::writer::LOST_OPEN_ANSWERS
            .lock()
            .unwrap()
            .push(client_id.clone().into_bytes());
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(client_id.as_bytes()))
            .unwrap();
        let opened = rounds_until(
            runtime,
            || Instant::now() + Duration::from_secs(2),
            |r| r.sessions.contains_key(client_id.as_bytes()) && r.session_requests.is_empty(),
        );
        let lost = !crate::writer::LOST_OPEN_ANSWERS
            .lock()
            .unwrap()
            .iter()
            .any(|marked| marked.as_slice() == client_id.as_bytes());
        assert!(lost, "{mode:?}: the open's answer was not lost");
        assert!(opened, "{mode:?}: the lost open was not recovered");
        assert_eq!(read_frame(&mut client).0, 0x20, "{mode:?}: CONNACK");
    });
}

#[test]
fn direct_a_lost_persist_is_recovered_by_resolution() {
    a_lost_persist_is_recovered_by_resolution(Mode::Direct);
}

#[test]
fn threaded_a_lost_persist_is_recovered_by_resolution() {
    a_lost_persist_is_recovered_by_resolution(Mode::Threaded);
}

/// A late answer crossing shutdown: right after the collection released
/// the refused opens, resolutions asked for by their deadlines are still
/// unanswered or unread; their answers, late for operations already
/// settled, reach the owner before the shutdown's control barrier is
/// answered, and the shutdown completes with no answer left.
fn a_late_answer_crossing_shutdown_is_disposed_of(mode: Mode) {
    with_mode(mode, |runtime| {
        let _clients = released_by_a_real_collection(runtime, mode);
        let stopped = runtime.shutdown_sessions(Duration::from_secs(10));
        assert!(stopped.is_ok(), "{mode:?}: shutdown {stopped:?}");
        assert_eq!(runtime.control_answers(), 0, "{mode:?}: answers left");
    });
}

#[test]
fn direct_a_late_answer_crossing_shutdown_is_disposed_of() {
    a_late_answer_crossing_shutdown_is_disposed_of(Mode::Direct);
}

#[test]
fn threaded_a_late_answer_crossing_shutdown_is_disposed_of() {
    a_late_answer_crossing_shutdown_is_disposed_of(Mode::Threaded);
}

/// Injection, not what the store produces: thirty-two copies of a retained
/// open answer, placed in the direct store's control lane ahead of the
/// collection asked for behind them. The production writer answers each
/// request it executes once; only a test (or the duplication hooks) makes
/// copies. The collection is still read and applied.
#[test]
fn a_collection_behind_thirty_two_injected_copies_is_applied() {
    with_mode(Mode::Direct, |runtime| {
        let span = consumed_receipts(runtime, 80);
        let (_clients, _) = retained_opens(runtime, 1);
        let (effect, operation, reply) = runtime
            .control_inputs
            .iter()
            .find_map(|input| match input {
                Input::StoreResult {
                    effect,
                    operation,
                    reply,
                } => Some((*effect, *operation, *reply)),
                _ => None,
            })
            .expect("a retained open answer");
        let StoreHandle::Direct(direct) = &mut runtime.writer else {
            panic!("a direct store");
        };
        for _ in 0..32 {
            direct.push_control_response_for_test(ControlResponse::Lifecycle {
                effect,
                operation,
                reply,
            });
        }
        runtime.queue(Input::MaintainReceipts).unwrap();
        let applied = rounds_until(runtime, Instant::now, |r| {
            r.owner.receipt_status().is_some_and(|(_, now, _)| now < span)
        });
        let retained = runtime.control_answers();
        REFUSED.with(|r| r.set(false));
        runtime.force_result_slots = None;
        assert!(
            applied,
            "the collection behind {retained} retained answers was never applied"
        );
        let settled = rounds_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.control_answers() == 0
        });
        assert!(settled, "the open did not go through");
    });
}
