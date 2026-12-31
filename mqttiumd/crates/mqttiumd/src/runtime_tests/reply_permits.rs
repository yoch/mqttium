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
use super::settled_wait::with_settling_store;
use super::*;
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
            crate::stored_memory::StorageMode::Durable,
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

/// The receipt window registered, then QoS 1 publications acknowledged
/// until their consumed receipts make the maintenance a collection, whose
/// answers are held from then on (`hold_receipts_collected`): the
/// collection stays outstanding, and its retry deadline (the owner's
/// resolution delay, ten seconds) asks for it again. Returns the receipt
/// span then.
fn outstanding_collection(runtime: &mut Runtime<'_>) -> usize {
    runtime.queue(Input::MaintainReceipts).unwrap();
    assert!(
        rounds_until(runtime, Instant::now, |r| r.owner.collection_ready()),
        "the receipt window was not registered"
    );
    runtime.test_controls.hold_receipts_collected = true;
    let (publisher, mut client) = connected(runtime, b"receipts-publisher");
    let mut id = 0u16;
    let most = 2 * mqttiumd_contract::receipts::RECEIPT_COLLECTION_TRIGGER;
    while runtime.test_controls.held_results.is_empty() {
        id += 1;
        assert!(usize::from(id) < most, "no collection was asked for");
        let [high, low] = id.to_be_bytes();
        runtime
            .packet(publisher, 0x33, vec![0, 1, b'r', high, low, 0, b'v'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x40, "PUBACK {id}");
    }
    runtime.owner.receipt_status().expect("receipts are kept").1
}

/// The answers a test held, dropped: lost, their permits returned.
fn drop_held_answers(runtime: &mut Runtime<'_>) {
    for held in std::mem::take(&mut runtime.test_controls.held_results) {
        if let Input::StoreResult { effect, .. } | Input::ReceiptsCollected { effect, .. } = held {
            runtime.dispose_answer(effect).unwrap();
        }
    }
}

/// The answers held so far lost, the next retry of the outstanding
/// collection asked for and its answer applied (the receipt span below
/// `span`), within the patience.
fn collection_applied(runtime: &mut Runtime<'_>, span: usize) -> bool {
    runtime.test_controls.hold_receipts_collected = false;
    drop_held_answers(runtime);
    rounds_until(
        runtime,
        || Instant::now() + Duration::from_secs(11),
        |r| {
            r.owner
                .receipt_status()
                .is_some_and(|(_, now, _)| now < span)
        },
    )
}

/// `count` session opens whose answers the core refuses: they wait in the
/// control lane, and so do the answers to the resolutions their deadlines
/// ask for. Returns the clients and the most answers the lane held.
fn retained_opens(runtime: &mut Runtime<'_>, count: usize) -> (Vec<TcpStream>, usize) {
    runtime.test_controls.force_result_slots = Some(refused_result);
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
    // Each open's resolution deadlines pass: the prompt resolutions, then
    // those after the owner's resolution delay (ten seconds).
    for seconds in 1..=24u64 {
        let later = Instant::now() + Duration::from_secs(seconds);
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
/// own answer to the retry of a collection outstanding behind them; it is
/// read and applied, and the refused results then go through.
fn a_real_collection_behind_retained_answers_is_applied(mode: Mode) {
    with_mode(mode, |runtime| {
        let _clients = released_by_a_real_collection(runtime, mode);
    });
}

/// The case above: sixteen opens refused, then released by the collection
/// asked for behind their answers, once it is applied. Their clients.
fn released_by_a_real_collection(runtime: &mut Runtime<'_>, mode: Mode) -> Vec<TcpStream> {
    let span = outstanding_collection(runtime);
    let (clients, most) = retained_opens(runtime, 16);
    let applied = collection_applied(runtime, span);
    let retained = runtime.control_answers();
    let unread = runtime.writer.replies_queued();
    REFUSED.with(|r| r.set(false));
    runtime.test_controls.force_result_slots = None;
    assert!(
        applied,
        "{mode:?}: the collection behind {retained} retained answers (at most {most}) was never applied; answers unread in the store's lane: {unread}"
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
        runtime.test_controls.force_result_slots = None;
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
        let clients = released_by_a_real_collection(runtime, mode);
        // The opens' connections end: a place for one more.
        drop(clients);
        let ended = rounds_until(runtime, Instant::now, |r| {
            r.peers.len() <= 1 && r.session_requests.is_empty()
        });
        assert!(
            ended,
            "{mode:?}: the released opens' connections did not end"
        );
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
        assert!(
            lost,
            "{mode:?}: the open's answer was not lost; opened {opened}, requests {:?}, outbox {}, permits {:?}",
            runtime.session_requests.len(),
            runtime.owner.outbox().len(),
            crate::writer::permits::Pool::ALL.map(|pool| runtime.reply_pools.free(pool)),
        );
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
        let stopped = runtime.shutdown_within(Duration::from_secs(10));
        assert!(stopped.is_ok(), "{mode:?}: shutdown {stopped:?}");
        assert_eq!(runtime.control_answers(), 0, "{mode:?}: answers left");
        assert!(
            runtime.reply_permits_all_free(),
            "{mode:?}: reply permits held after shutdown"
        );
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
        let span = outstanding_collection(runtime);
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
                permit: crate::writer::ReplyPermit::none(),
            });
        }
        let applied = collection_applied(runtime, span);
        let retained = runtime.control_answers();
        let unread = runtime.writer.replies_queued();
        REFUSED.with(|r| r.set(false));
        runtime.test_controls.force_result_slots = None;
        assert!(
            applied,
            "the collection behind {retained} retained answers was never applied; answers unread in the store's lane: {unread}"
        );
        let settled = rounds_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.control_answers() == 0
        });
        assert!(settled, "the open did not go through");
    });
}

/// A frame that reports nothing when it is written (a PINGRESP), to fill
/// a connection's output queue.
pub(super) fn unreported() -> net::Write {
    net::Write {
        expiry: None,
        correlation: None,
        bytes: net::FrameBytes::from(vec![0xd0, 0]),
        payload: None,
        report: net::WriteReport::None,
        live: None,
    }
}

/// The permit major: a refused resolution must not fence the answers that
/// return the permits it waits for. In an effect box of sixteen places,
/// five opens' answers are refused (`REFUSED`) while their deadlines ask
/// for resolutions: four are admitted and their answers retained, which
/// holds every resolution permit, and the deadlines after the owner's
/// resolution delay ask for more. A connection whose output queue is full
/// then fills the box with PINGRESPs until its next PINGREQ is refused for
/// an effect slot. The refusals of the answers end: each needs places for
/// its session change, which only the PINGRESPs hold. Then only the wire
/// capacity is released: every open must be answered by its CONNACK.
fn a_refused_resolution_does_not_fence_the_answers_that_return_its_permit(mode: Mode) {
    with_mode(mode, |runtime| {
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        let (wire, _wire_client) = connected(runtime, b"wire-peer");
        let (mut clients, _) = retained_opens(runtime, 5);
        let resolve_free = runtime
            .reply_pools
            .free(crate::writer::permits::Pool::Resolve);
        let io = &runtime.peers[&wire].io;
        io.hold_output(true);
        while io.try_send_outgoing(unreported()).is_ok() {}
        let later = Instant::now() + Duration::from_secs(25);
        let mut pings = 0;
        while runtime.deferred_inputs.is_empty() && pings < 64 {
            runtime.packet(wire, 0xc0, Vec::new()).unwrap();
            round(runtime, later);
            pings += 1;
        }
        let filled = !runtime.deferred_inputs.is_empty();
        REFUSED.with(|r| r.set(false));
        runtime.test_controls.force_result_slots = None;
        for _ in 0..16 {
            round(runtime, later);
        }
        let held = runtime.session_requests.len();
        // Only the wire capacity is released.
        runtime.peers[&wire].io.hold_output(false);
        let opened = rounds_until(runtime, || later, |r| r.session_requests.is_empty());
        let report = format!(
            "{mode:?}: {} opens unanswered, {} effects in the box, refused resolutions {}, answers retained {}",
            runtime.session_requests.len(),
            runtime.owner.outbox().len(),
            runtime
                .owner
                .outbox()
                .pending()
                .filter(|effect| matches!(effect.effect(), Effect::ResolveAndFence { .. }))
                .count(),
            runtime.control_answers(),
        );
        assert_eq!(
            resolve_free, 0,
            "{mode:?}: the resolution permits were not all held"
        );
        assert!(filled, "{mode:?}: the PINGRESPs did not fill the box");
        assert!(
            held > 0,
            "{mode:?}: the opens went through before the release"
        );
        assert!(opened, "{report}");
        for client in &mut clients {
            assert_eq!(served_frame(runtime, client).0, 0x20, "{mode:?}: CONNACK");
        }
    });
}

#[test]
fn direct_a_refused_resolution_does_not_fence_the_answers_that_return_its_permit() {
    a_refused_resolution_does_not_fence_the_answers_that_return_its_permit(Mode::Direct);
}

#[test]
fn threaded_a_refused_resolution_does_not_fence_the_answers_that_return_its_permit() {
    a_refused_resolution_does_not_fence_the_answers_that_return_its_permit(Mode::Threaded);
}

/// `client`, connected, with a subscription: its session ends with its
/// connection. That end changes the routes, and a Will waits for it.
pub(super) fn leaving(
    runtime: &mut Runtime<'_>,
    client: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut stream) = peer(runtime);
    let connect = codec::Connect {
        expiry: SessionExpiry::OnDisconnect,
        ..connect_packet(client)
    };
    runtime.connect(generation, connect).unwrap();
    assert_eq!(
        served_frame(runtime, &mut stream).0,
        0x20,
        "the session did not open"
    );
    super::qos0_order::subscribe(runtime, generation, b'z', 0);
    assert_eq!(
        served_frame(runtime, &mut stream).0,
        0x90,
        "no subscription"
    );
    (generation, stream)
}

/// The Will of a connection lost, read from the store: its page, held back
/// from the lanes before any step reads it (`hold_will_page`), and the
/// Will's client.
pub(super) fn held_will_page(runtime: &mut Runtime<'_>) -> (Input, TcpStream) {
    let (generation, client) = peer(runtime);
    runtime
        .connect(
            generation,
            will_connect(b"permit-will", SessionExpiry::OnDisconnect),
        )
        .unwrap();
    assert!(
        rounds_until(runtime, Instant::now, |r| r.session_requests.is_empty()),
        "the Will's session did not open"
    );
    let cached = runtime.sessions[b"permit-will".as_slice()].clone();
    // Its connection is lost: the end commits with the Will owed.
    let outcome = runtime.owner.step(
        Input::EndSessionWill {
            connection: ConnectionKey {
                session: cached.id,
                generation,
            },
            opened_by: cached.opened_by,
            expiry: SessionExpiry::OnDisconnect,
            observed_at: runtime.session_now().unwrap(),
            publish: true,
        },
        TurnGrant {
            work_limit: WorkUnits::new(65536),
        },
    );
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
    runtime.test_controls.hold_will_page = true;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(index) = runtime
            .test_controls
            .held_results
            .iter()
            .position(|input| matches!(input, Input::WillPage { .. }))
        {
            return (runtime.test_controls.held_results.remove(index), client);
        }
        assert!(Instant::now() < deadline, "the Will is never read");
        round(runtime, Instant::now());
        if !runtime
            .control_inputs
            .iter()
            .any(|input| matches!(input, Input::DiscoverWills))
            && runtime.will_reads.is_none()
            && runtime.owner.lifecycle_count() == 0
            && runtime.owner.will_discovery_owed()
        {
            runtime.queue(Input::DiscoverWills).unwrap();
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// Whether the Will read was decided: no read, no admission, no deferral.
pub(super) fn will_decided(runtime: &Runtime<'_>) -> bool {
    let status = runtime.owner.will_status();
    !status.reading && !status.admission_pending && status.deferred.is_none()
}

/// A Will that waits for the session commands in flight must not fence the
/// answers that end them. In an effect box of sixteen places, the page of a
/// Will read while no lifecycle was in flight is taken up after the end of a
/// session, which moves the routes, and distinct opens, whose answers
/// are refused (`REFUSED`): they hold every Persist permit. A connection whose
/// output queue is full then fills the box with
/// PINGRESPs until its next PINGREQ is refused for an effect slot. The
/// refusals of the answers end: each needs places for its session change,
/// which only the PINGRESPs hold. Then only the wire capacity is released:
/// every open must be answered by its CONNACK and the Will decided.
fn a_will_that_waits_does_not_fence_the_answers_it_waits_for(mode: Mode) {
    const COMMANDS: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
    with_mode(mode, |runtime| {
        // Room for the connections of all these commands.
        runtime.set_limits(Limits {
            connections: 2 * COMMANDS,
            ..runtime.limits
        });
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(16).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{mode:?}: {renewed:?}");
        let (wire, _wire_client) = connected(runtime, b"wire-peer");
        let (ending, _ending_client) = leaving(runtime, b"persist-0");
        let (page, _will_client) = held_will_page(runtime);
        // Held by the test, within the runtime: its read stays correlated.
        runtime.test_controls.held_results.push(page);
        runtime.test_controls.force_result_slots = Some(refused_result);
        REFUSED.with(|r| r.set(true));
        runtime.close(ending, "test_close").unwrap();
        let mut clients = Vec::new();
        for index in 1..COMMANDS {
            let (generation, client) = peer(runtime);
            let connect = connect_packet(format!("persist-{index}").as_bytes());
            runtime.connect(generation, connect).unwrap();
            clients.push(client);
        }
        let retained = rounds_until(runtime, Instant::now, |r| r.control_answers() >= COMMANDS);
        let persist_free = runtime
            .reply_pools
            .free(crate::writer::permits::Pool::Persist);
        // The room the step of a retained open answer gives the core is the
        // permit its own disposition returns: a follow-up reuses it.
        let answer = runtime.control_inputs.iter().find_map(|input| match input {
            Input::StoreResult { effect, .. } => Some(*effect),
            _ => None,
        });
        let rooms = (
            runtime.persist_room(None).free,
            runtime.persist_room(answer).free,
        );
        // The Will's page is taken up behind the commands.
        let index = runtime
            .test_controls
            .held_results
            .iter()
            .position(|input| matches!(input, Input::WillPage { .. }))
            .expect("the page the test holds");
        let page = runtime.test_controls.held_results.remove(index);
        runtime.inputs.push_back(page);
        round(runtime, Instant::now());
        let io = &runtime.peers[&wire].io;
        io.hold_output(true);
        while io.try_send_outgoing(unreported()).is_ok() {}
        let mut pings = 0;
        // The Will's page waits in the line; a PINGREQ then waits behind it.
        while runtime.deferred_inputs.len() < 2 && pings < 64 {
            runtime.packet(wire, 0xc0, Vec::new()).unwrap();
            round(runtime, Instant::now());
            pings += 1;
        }
        let filled = runtime.deferred_inputs.len() == 2;
        REFUSED.with(|r| r.set(false));
        runtime.test_controls.force_result_slots = None;
        for _ in 0..16 {
            round(runtime, Instant::now());
        }
        let held = runtime.session_requests.len();
        // Only the wire capacity is released.
        runtime.peers[&wire].io.hold_output(false);
        let done = rounds_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && will_decided(r)
        });
        let report = format!(
            "{mode:?}: {} opens unanswered, Will {:?}, {} effects in the box, Will Persists in it {}, Persist permits free {}, answers retained {}",
            runtime.session_requests.len(),
            runtime.owner.will_status(),
            runtime.owner.outbox().len(),
            runtime
                .owner
                .outbox()
                .pending()
                .filter(|effect| matches!(effect.effect(), Effect::Persist { command } if matches!(command.recipe.get().inner_publication(), Recipe::WillPublication(_))))
                .count(),
            runtime
                .reply_pools
                .free(crate::writer::permits::Pool::Persist),
            runtime.control_answers(),
        );
        assert!(retained, "{mode:?}: the answers were not retained");
        assert_eq!(
            persist_free, 0,
            "{mode:?}: the Persist permits were not all held"
        );
        assert_eq!(
            rooms,
            (0, 1),
            "{mode:?}: the room of a step, without and with its own answer"
        );
        assert!(filled, "{mode:?}: the PINGRESPs did not fill the box");
        assert!(
            held > 0,
            "{mode:?}: the opens went through before the release"
        );
        assert!(done, "{report}");
        for client in &mut clients {
            assert_eq!(served_frame(runtime, client).0, 0x20, "{mode:?}: CONNACK");
        }
    });
}

#[test]
fn direct_a_will_that_waits_does_not_fence_the_answers_it_waits_for() {
    a_will_that_waits_does_not_fence_the_answers_it_waits_for(Mode::Direct);
}

#[test]
fn threaded_a_will_that_waits_does_not_fence_the_answers_it_waits_for() {
    a_will_that_waits_does_not_fence_the_answers_it_waits_for(Mode::Threaded);
}
