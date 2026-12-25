//! A session its connection explicitly ended is not resumed by a successor
//! whose CONNECT arrives while that end waits for an unrelated lifecycle
//! command: the end enters the lifecycle order before the successor's open.
use super::*;

fn round(runtime: &mut Runtime<'_>) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.due_deadlines_at(Instant::now()).unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// Serves the runtime for `within`, or until `done` holds for the frames
/// each client read; returns those frames.
fn serve(
    runtime: &mut Runtime<'_>,
    clients: &mut [&mut TcpStream],
    within: Duration,
    done: impl Fn(&[Vec<(u8, Vec<u8>)>]) -> bool,
) -> Vec<Vec<(u8, Vec<u8>)>> {
    let mut frames = vec![Vec::new(); clients.len()];
    let deadline = Instant::now() + within;
    while !done(&frames) && Instant::now() < deadline {
        round(runtime);
        for (client, seen) in clients.iter_mut().zip(frames.iter_mut()) {
            seen.extend(super::page_admission::received(client));
        }
        thread::sleep(Duration::from_millis(1));
    }
    frames
}

fn connack(frames: &[(u8, Vec<u8>)]) -> Option<Vec<u8>> {
    frames
        .iter()
        .find(|(kind, _)| *kind == 0x20)
        .map(|(_, body)| body.clone())
}

/// A, a persistent session with a subscription to `t` and no Will. The
/// effects are then held in the owner's box, and C, an unrelated Client
/// Identifier, opens a new persistent session (a batch-safe open): its
/// answer is held. A sends DISCONNECT with Session Expiry Interval 0: its
/// end waits for C's open, while its transport's close is applied. B then
/// requests A's Client Identifier with Clean Start false. Once the box is
/// released, B gets Session Present 0, and a publication of C to `t`
/// does not reach B: A's session and its subscription were ended, not
/// resumed.
#[test]
fn a_successor_does_not_resume_a_session_its_predecessor_ended() {
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = peer(runtime);
        runtime.connect(a, connect_packet(b"ended-a")).unwrap();
        let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0])
        );
        runtime
            .packet(a, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
            frames[0].iter().any(|(kind, _)| *kind == 0x90)
        });
        assert!(
            frames[0].iter().any(|(kind, _)| *kind == 0x90),
            "A's SUBACK: {frames:?}"
        );

        runtime.hold_effects = true;
        let (c, mut c_client) = peer(runtime);
        runtime.connect(c, connect_packet(b"ended-c")).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime
            .session_requests
            .values()
            .any(|request| request.connection == c && request.operation.is_some())
        {
            assert!(
                Instant::now() < deadline,
                "C's open was never submitted; {}",
                runtime.rest_report()
            );
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        runtime
            .packet(a, 0xe0, vec![0, 5, 0x11, 0, 0, 0, 0])
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&a) {
            assert!(Instant::now() < deadline, "A's transport never closed");
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..20 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        let (b, mut b_client) = peer(runtime);
        runtime.connect(b, connect_packet(b"ended-a")).unwrap();
        for _ in 0..50 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        runtime.hold_effects = false;

        let frames = serve(
            runtime,
            &mut [&mut b_client, &mut c_client],
            PATIENCE,
            |frames| connack(&frames[0]).is_some() && connack(&frames[1]).is_some(),
        );
        assert_eq!(
            connack(&frames[1]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "C's CONNACK: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "B resumed the session A ended: {frames:?}; {}",
            runtime.rest_report()
        );
        runtime.packet(c, 0x30, vec![0, 1, b't', 0, b'x']).unwrap();
        let frames = serve(
            runtime,
            &mut [&mut b_client],
            Duration::from_millis(300),
            |frames| frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
        );
        assert!(
            !frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
            "B received a publication through A's ended subscription: {frames:?}"
        );
        assert!(runtime.peers.contains_key(&b), "B closed");
    });
}

/// A persistent session `ended-a` with a subscription to `t` and no Will,
/// then, effects held in the owner's box, an unrelated open (C's) in
/// flight; A sends DISCONNECT with `disconnect` as its body and its
/// transport's close is applied; B then requests `ended-a` with Clean
/// Start false. Effects are still held. Returns B, C and their clients.
fn successor_behind_an_unrelated_open(
    runtime: &mut Runtime<'_>,
    disconnect: Vec<u8>,
) -> (
    ConnectionGeneration,
    TcpStream,
    ConnectionGeneration,
    TcpStream,
) {
    successor_behind_an_unrelated_open_at(runtime, SessionExpiry::Never, disconnect, || {})
}

/// As `successor_behind_an_unrelated_open`, with A's CONNECT requesting
/// `expiry`, and `before_successor` called once A's transport's close is
/// applied, before B's CONNECT.
fn successor_behind_an_unrelated_open_at(
    runtime: &mut Runtime<'_>,
    expiry: SessionExpiry,
    disconnect: Vec<u8>,
    before_successor: impl FnOnce(),
) -> (
    ConnectionGeneration,
    TcpStream,
    ConnectionGeneration,
    TcpStream,
) {
    successor_behind_an_open(runtime, expiry, disconnect, before_successor, false)
}

/// As `successor_behind_an_unrelated_open`, C's open exclusive: C's
/// session is stored and detached first, and C opens it again with Clean
/// Start, a destructive open that no other lifecycle operation joins
/// (record 0069, section 3). A's end then waits for C's open, whose
/// answer's step plans it, as any end did before lifecycle operations of
/// disjoint sessions were batched.
fn successor_behind_an_exclusive_open(
    runtime: &mut Runtime<'_>,
    disconnect: Vec<u8>,
) -> (
    ConnectionGeneration,
    TcpStream,
    ConnectionGeneration,
    TcpStream,
) {
    successor_behind_an_open(runtime, SessionExpiry::Never, disconnect, || {}, true)
}

fn successor_behind_an_open(
    runtime: &mut Runtime<'_>,
    expiry: SessionExpiry,
    disconnect: Vec<u8>,
    before_successor: impl FnOnce(),
    exclusive: bool,
) -> (
    ConnectionGeneration,
    TcpStream,
    ConnectionGeneration,
    TcpStream,
) {
    if exclusive {
        let (stored, mut stored_client) = peer(runtime);
        runtime.connect(stored, connect_packet(b"ended-c")).unwrap();
        let frames = serve(runtime, &mut [&mut stored_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert!(
            connack(&frames[0]).is_some(),
            "C's first CONNACK: {frames:?}"
        );
        runtime.close(stored, "test_lost").unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&stored)
            || !(runtime.closing_facts() == 0)
            || runtime.owner.lifecycle_count() != 0
        {
            assert!(
                Instant::now() < deadline,
                "C's first session never detached"
            );
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
    }
    let (a, mut a_client) = peer(runtime);
    runtime
        .connect(
            a,
            codec::Connect {
                expiry,
                ..connect_packet(b"ended-a")
            },
        )
        .unwrap();
    let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
        connack(&frames[0]).is_some()
    });
    assert_eq!(
        connack(&frames[0]).map(|body| body[..2].to_vec()),
        Some(vec![0, 0])
    );
    runtime
        .packet(a, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
        frames[0].iter().any(|(kind, _)| *kind == 0x90)
    });
    assert!(
        frames[0].iter().any(|(kind, _)| *kind == 0x90),
        "A's SUBACK: {frames:?}"
    );
    runtime.hold_effects = true;
    let (c, c_client) = peer(runtime);
    runtime
        .connect(
            c,
            codec::Connect {
                clean_start: exclusive,
                ..connect_packet(b"ended-c")
            },
        )
        .unwrap();
    let deadline = Instant::now() + PATIENCE;
    while !submitted(runtime, c) {
        assert!(
            Instant::now() < deadline,
            "C's open was never submitted; {}",
            runtime.rest_report()
        );
        round(runtime);
        thread::sleep(Duration::from_millis(1));
    }
    runtime.packet(a, 0xe0, disconnect).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers.contains_key(&a) {
        assert!(Instant::now() < deadline, "A's transport never closed");
        round(runtime);
        thread::sleep(Duration::from_millis(1));
    }
    for _ in 0..20 {
        round(runtime);
        thread::sleep(Duration::from_millis(1));
    }
    before_successor();
    let (b, b_client) = peer(runtime);
    runtime.connect(b, connect_packet(b"ended-a")).unwrap();
    (b, b_client, c, c_client)
}

/// Whether the session open of `connection` was submitted.
fn submitted(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> bool {
    runtime
        .session_requests
        .values()
        .any(|request| request.connection == connection && request.operation.is_some())
}

/// Takes A's Close out of the owner's box as if the store received it, so
/// that the store never executes it, and leaves every other effect in its
/// place: a frame behind its connection's wire queue, anything else
/// behind a full queue.
struct SwallowClose {
    taken: Option<(EffectId, OperationId)>,
}

impl EffectSink for SwallowClose {
    fn offer<'a>(
        &mut self,
        offer: mqttiumd_contract::effects::EffectOffer<'a>,
    ) -> mqttiumd_contract::effects::SubmitDecision<'a> {
        let effect = offer.effect();
        if self.taken.is_none()
            && let Effect::Persist { command } = effect.effect()
            && let Recipe::SessionLifecycle(lifecycle) = command.recipe.get()
            && matches!(lifecycle.action, SessionAction::Close { .. })
        {
            self.taken = Some((effect.id(), lifecycle.operation));
            return offer.accept_mut(|_| {});
        }
        let reason = if effect.effect().wire_generation().is_some() {
            SubmitBlock::TransportBackpressure
        } else {
            SubmitBlock::QueueFull
        };
        offer.refuse(reason)
    }
}

/// Whether the owner's box holds a session Close.
pub(super) fn close_in_box(runtime: &Runtime<'_>) -> bool {
    runtime.owner.outbox().pending().any(|pending| {
        matches!(pending.effect(), Effect::Persist { command }
            if matches!(command.recipe.get(), Recipe::SessionLifecycle(lifecycle)
                if matches!(lifecycle.action, SessionAction::Close { .. })))
    })
}

/// One round whose effects are dispatched only at its start.
fn held_round(runtime: &mut Runtime<'_>) -> Result<(), Failure> {
    runtime.hold_effects = false;
    runtime.dispatch()?;
    runtime.hold_effects = true;
    runtime.writer_results()?;
    runtime.connections()?;
    runtime.due_deadlines_at(Instant::now())?;
    runtime.drain_inputs()
}

/// As above, A sends DISCONNECT with Session Expiry Interval 0, but the
/// store definitively refuses its Close (nothing of it executed: A's
/// subscription and session stay stored). The end of a session its client
/// ended is then neither done nor owed again: the broker must stop
/// observably, as it does for a refused Detach or Expire, before B is
/// accepted, rather than let B resume the session with Session Present 1
/// and inherit A's subscription.
#[test]
fn a_definitive_refusal_of_an_end_stops_before_a_successor_resumes() {
    with_runtime(128, |runtime, directory| {
        let (_b, mut b_client, _c, _c_client) =
            successor_behind_an_exclusive_open(runtime, vec![0, 5, 0x11, 0, 0, 0, 0]);
        for _ in 0..50 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        // One step per drain: the effects of the step that answers C's
        // open leave the box before A's end is planned.
        runtime.limits.drain_steps = 1;
        let mut refused = None;
        let mut frames = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        let failure = loop {
            assert!(
                Instant::now() < deadline,
                "neither stopped nor answered B: refused {refused:?}, B read {frames:?}; {}",
                runtime.rest_report()
            );
            if let Err(failure) = held_round(runtime) {
                break failure;
            }
            if refused.is_none() && close_in_box(runtime) {
                let mut sink = SwallowClose { taken: None };
                let _ = runtime.owner.dispatch(&mut sink);
                let (effect, operation) = sink.taken.unwrap_or_else(|| {
                    panic!(
                        "A's Close is behind another effect: {:?}",
                        runtime
                            .owner
                            .outbox()
                            .pending()
                            .map(|pending| format!("{:?}", pending.effect()))
                            .collect::<Vec<_>>()
                    )
                });
                runtime
                    .queue(Input::StoreResult {
                        effect,
                        operation,
                        reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                            mqttiumd_contract::outcome::RejectReason::PreconditionFailed,
                        )),
                    })
                    .unwrap();
                refused = Some(operation);
            }
            frames.extend(super::page_admission::received(&mut b_client));
            if let Some(body) = connack(&frames) {
                assert_ne!(
                    body.get(1),
                    Some(&0),
                    "B was accepted with Session Present {} after the store refused the end \
                     of the session A ended (refused {refused:?}); {}",
                    body[0],
                    runtime.rest_report()
                );
            }
            thread::sleep(Duration::from_millis(1));
        };
        assert!(
            refused.is_some(),
            "stopped before the refusal: {}",
            failure.code
        );
        assert_eq!(failure.code, "session_close_rejected");
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(
            !state.sessions.is_empty(),
            "the refused Close ended the stored session"
        );
    });
}

/// The number of session opens the runtime handed to the writer, by the
/// events it recorded.
fn opens_submitted(directory: &Path) -> usize {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| {
            line.contains("\"command_submitted\"") && line.contains("\"action\":\"Open\"")
        })
        .count()
}

/// As the refusal above, with D, an unrelated peer, whose close the
/// dispatch after the refusal performs: D subscribed to `d` with its
/// output held, a QoS 0 publication to D queued on its transport and not
/// yet written; when A's Close is in the box, a PINGRESP of D waits there
/// for its transport, which a DISCONNECT then closes to further frames.
/// The step that applies the refusal is followed by a dispatch: the
/// PINGRESP finds D's transport disconnected, D is closed, and its
/// unwritten publication makes that close collect its write facts and
/// drain the inputs again. B's open, queued behind A's end, must not reach
/// the writer: the broker stops as soon as the refusal settles the end of
/// the current session, before anything can drain the inputs.
#[test]
fn a_definitive_refusal_of_an_end_stops_before_a_nested_drain_submits_the_successor() {
    with_runtime(128, |runtime, directory| {
        let (d, mut d_client) = peer(runtime);
        runtime.connect(d, connect_packet(b"ended-d")).unwrap();
        let frames = serve(runtime, &mut [&mut d_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert!(connack(&frames[0]).is_some(), "D's CONNACK: {frames:?}");
        runtime
            .packet(d, 0x82, vec![0, 1, 0, 0, 1, b'd', 0])
            .unwrap();
        let frames = serve(runtime, &mut [&mut d_client], PATIENCE, |frames| {
            frames[0].iter().any(|(kind, _)| *kind == 0x90)
        });
        assert!(
            frames[0].iter().any(|(kind, _)| *kind == 0x90),
            "D's SUBACK: {frames:?}"
        );
        runtime.peers[&d].io.hold_output(true);
        runtime.packet(d, 0x30, vec![0, 1, b'd', 0, b'x']).unwrap();
        let unwritten = |runtime: &Runtime<'_>| {
            runtime
                .frames
                .values()
                .any(|frame| frame.connection.generation == d && frame.kind == FrameKind::Publish0)
        };
        let deadline = Instant::now() + PATIENCE;
        while !unwritten(runtime) {
            assert!(
                Instant::now() < deadline,
                "D's publication never reached its transport; {}",
                runtime.rest_report()
            );
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }

        let (b, _b_client, _c, _c_client) =
            successor_behind_an_exclusive_open(runtime, vec![0, 5, 0x11, 0, 0, 0, 0]);
        for _ in 0..50 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        runtime.limits.drain_steps = 1;
        let deadline = Instant::now() + PATIENCE;
        let failure = loop {
            assert!(
                Instant::now() < deadline,
                "A's Close never reached the box; {}",
                runtime.rest_report()
            );
            if let Err(failure) = held_round(runtime) {
                panic!("stopped before the refusal: {}", failure.code);
            }
            if !close_in_box(runtime) {
                thread::sleep(Duration::from_millis(1));
                continue;
            }
            let mut sink = SwallowClose { taken: None };
            let _ = runtime.owner.dispatch(&mut sink);
            let (effect, operation) = sink.taken.expect("A's Close is at the head of the box");
            // With nothing dispatched, B's Will barrier is sent and
            // answered, and its open waits behind A's end in the owner.
            let deadline = Instant::now() + PATIENCE;
            while runtime.will_connects.contains_key(&b) {
                assert!(
                    Instant::now() < deadline,
                    "B's open never queued behind A's end; {}",
                    runtime.rest_report()
                );
                runtime.writer_results().unwrap();
                runtime.connections().unwrap();
                runtime.due_deadlines_at(Instant::now()).unwrap();
                runtime.drain_inputs().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            // Its open is then taken and parked, waiting for a result.
            for _ in 0..20 {
                runtime.writer_results().unwrap();
                runtime.connections().unwrap();
                runtime.drain_inputs().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                !submitted(runtime, b),
                "B's open was stepped before the refusal"
            );
            // D's PINGRESP waits in the box behind its transport.
            runtime.packet(d, 0xc0, Vec::new()).unwrap();
            runtime.drain_inputs().unwrap();
            assert!(
                runtime.owner.outbox().pending().any(|pending| matches!(
                    pending.effect(),
                    Effect::EmitFrame { frame: OutboundFrame::Pingresp, connection, .. }
                        if connection.generation == d
                )),
                "D's PINGRESP is not in the box"
            );
            // D's transport takes no frame any more.
            runtime.peers[&d]
                .io
                .try_send_outgoing(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from(codec::disconnect_reason(0)),
                    payload: None,
                    report: net::WriteReport::None,
                })
                .unwrap();
            runtime
                .queue(Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                        mqttiumd_contract::outcome::RejectReason::PreconditionFailed,
                    )),
                })
                .unwrap();
            runtime.hold_effects = false;
            let deadline = Instant::now() + PATIENCE;
            break loop {
                assert!(
                    Instant::now() < deadline,
                    "the refusal never stopped the broker; {}",
                    runtime.rest_report()
                );
                if let Err(failure) = runtime.drain_inputs() {
                    break failure;
                }
                thread::sleep(Duration::from_millis(1));
            };
        };
        assert_eq!(failure.code, "session_close_rejected");
        assert!(
            !submitted(runtime, b),
            "B's open was submitted after the refusal; {}",
            runtime.rest_report()
        );
        assert!(
            runtime.owner.lifecycle_op_for_connection(b).is_none(),
            "B's open was stepped after the refusal; {}",
            runtime.rest_report()
        );
        // The events of the opens of D, A and C (twice: its stored session,
        // then its exclusive open), and none of B's. The coordinator writes
        // each submission's record to the journal file before it goes on,
        // and it has stopped: the file holds every open it ever submitted.
        assert_eq!(
            opens_submitted(directory),
            4,
            "B's open reached the writer after the refusal"
        );
    });
}

/// As above, but A's DISCONNECT keeps its Session Expiry Interval (Never,
/// as at its CONNECT): its detach changes nothing stored. The runtime's
/// gate does not hold B behind it (a detach from Never to Never), and no
/// queued close intent does: B is not a pending CONNECT. On the batched
/// lifecycle (record 0069, section 3) A's detach is itself a live flight,
/// beside C's open, and the core admits no flight sharing a Client
/// Identifier or a session with a live one: B's open waits in the
/// lifecycle queue behind the one group that holds the detach.
/// It is submitted as soon as that group's answers are applied, not behind
/// an unrelated open that arrived after it, and B resumes the session,
/// which persists, with Session Present 1, and with it A's subscription,
/// well inside its CONNECT deadline.
#[test]
fn the_successor_of_an_unchanged_detach_waits_for_the_detachs_group_and_no_longer() {
    with_runtime(128, |runtime, _| {
        let (b, mut b_client, c, mut c_client) =
            successor_behind_an_unrelated_open(runtime, vec![0, 5, 0x11, 0xff, 0xff, 0xff, 0xff]);
        // B's CONNECT was the helper's last step.
        let created = Instant::now();
        let parked = |r: &Runtime<'_>| {
            r.lifecycle.all().any(|waiting| {
                matches!(waiting.input, Input::OpenSessionWillAt { connection, .. } if connection == b)
            })
        };
        let detach_live = |r: &Runtime<'_>| {
            r.sessions
                .get(b"ended-a".as_slice())
                .is_some_and(|session| session.detached.is_none())
        };
        let deadline = Instant::now() + PATIENCE;
        while !parked(runtime) {
            assert!(
                Instant::now() < deadline,
                "B's open never waited in the lifecycle queue; {}",
                runtime.rest_report()
            );
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !runtime.will_connects.contains_key(&b),
            "B is held as a pending CONNECT"
        );
        assert!(
            runtime.owner.lifecycle_op_for_connection(b).is_none(),
            "B's open joined the group of A's detach"
        );
        assert!(
            submitted(runtime, c) && detach_live(runtime),
            "C's open and A's detach are not the live group; {}",
            runtime.rest_report()
        );
        // An unrelated open arrives after B's open was parked.
        let (e, _e_client) = peer(runtime);
        runtime.connect(e, connect_packet(b"ended-e")).unwrap();
        for _ in 0..20 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        let e_in_group = submitted(runtime, e);
        runtime.hold_effects = false;
        let deadline = Instant::now() + PATIENCE;
        loop {
            assert!(
                Instant::now() < deadline,
                "A's detach never committed; {}",
                runtime.rest_report()
            );
            round(runtime);
            if !detach_live(runtime) {
                break;
            }
            assert!(
                !submitted(runtime, b),
                "B's open was submitted before A's detach committed"
            );
            thread::sleep(Duration::from_millis(1));
        }
        // The group's answers applied, B's open is taken back and submitted
        // in the passes that follow, with no other commit between.
        let b_answered = |r: &Runtime<'_>| {
            !r.session_requests
                .values()
                .any(|request| request.connection == b)
        };
        for _ in 0..3 {
            if submitted(runtime, b) || b_answered(runtime) {
                break;
            }
            round(runtime);
        }
        assert!(
            submitted(runtime, b) || b_answered(runtime),
            "B's open waits past the commit of the detach's group; {}",
            runtime.rest_report()
        );
        if !e_in_group {
            assert!(
                runtime
                    .session_requests
                    .values()
                    .any(|request| request.connection == e),
                "B's open waited for the unrelated open queued after it"
            );
        }
        let frames = serve(
            runtime,
            &mut [&mut b_client, &mut c_client],
            PATIENCE,
            |frames| connack(&frames[0]).is_some() && connack(&frames[1]).is_some(),
        );
        assert_eq!(
            connack(&frames[1]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "C's CONNACK: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "B did not resume the persisting session: {frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            runtime.peers.contains_key(&b) && created.elapsed() < CONNECT_DEADLINE,
            "B was not answered inside its CONNECT deadline: {:?}",
            created.elapsed()
        );
        runtime.packet(c, 0x30, vec![0, 1, b't', 0, b'x']).unwrap();
        let frames = serve(runtime, &mut [&mut b_client], PATIENCE, |frames| {
            frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30)
        });
        assert!(
            frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
            "B did not inherit A's subscription: {frames:?}"
        );
    });
}

/// As above, but A's CONNECT requested a Session Expiry Interval of one
/// second, and its DISCONNECT keeps it. The interval is unchanged, but the
/// detach gives the session an absolute deadline it does not have before
/// it is applied. The session clock then passes that deadline before B
/// requests `ended-a` with Clean Start false: once the box is released, B
/// must get Session Present 0 and must not receive a publication through
/// A's subscription. Its session expired.
#[test]
fn a_successor_does_not_resume_a_session_expired_behind_an_unchanged_finite_detach() {
    let clock = Arc::new(crate::session_time::testing::FakeClock::new(
        SessionClockReading {
            domain: [0x4d; 32],
            tick: 100,
            civil: 0,
        },
    ));
    let advance = clock.clone();
    with_runtime_clock(128, clock, |runtime, _| {
        let (b, mut b_client, c, mut c_client) = successor_behind_an_unrelated_open_at(
            runtime,
            SessionExpiry::After(1),
            vec![0, 0],
            move || {
                advance.set(SessionClockReading {
                    domain: [0x4d; 32],
                    tick: 100 + 5_000_000_000,
                    civil: 0,
                });
            },
        );
        for _ in 0..50 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        runtime.hold_effects = false;
        let frames = serve(
            runtime,
            &mut [&mut b_client, &mut c_client],
            PATIENCE,
            |frames| connack(&frames[0]).is_some() && connack(&frames[1]).is_some(),
        );
        assert_eq!(
            connack(&frames[1]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "C's CONNACK: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "B resumed a session whose expiry passed: {frames:?}; {}",
            runtime.rest_report()
        );
        runtime.packet(c, 0x30, vec![0, 1, b't', 0, b'x']).unwrap();
        let frames = serve(
            runtime,
            &mut [&mut b_client],
            Duration::from_millis(300),
            |frames| frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
        );
        assert!(
            !frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
            "B received a publication through the expired session's subscription: {frames:?}"
        );
        assert!(runtime.peers.contains_key(&b), "B closed");
    });
}

/// As above, C's open exclusive (`successor_behind_an_exclusive_open`):
/// A's detach cannot join it and waits, queued, behind it, its deadline
/// not yet given to the session. Two rules keep B behind that detach, each
/// enough here: the runtime's gate (a detach other than one from Never to
/// Never), and, once C's open commits, the closing lane taken before the
/// ordinary one, which puts the detach in the lifecycle before B's open,
/// where the core admits no flight sharing its session (record 0069,
/// section 3).
#[test]
fn a_successor_does_not_resume_a_session_expired_behind_an_unchanged_finite_detach_waiting_for_an_exclusive_open()
 {
    let clock = Arc::new(crate::session_time::testing::FakeClock::new(
        SessionClockReading {
            domain: [0x4d; 32],
            tick: 100,
            civil: 0,
        },
    ));
    let advance = clock.clone();
    with_runtime_clock(128, clock, |runtime, _| {
        let (b, mut b_client, c, mut c_client) = successor_behind_an_open(
            runtime,
            SessionExpiry::After(1),
            vec![0, 0],
            move || {
                advance.set(SessionClockReading {
                    domain: [0x4d; 32],
                    tick: 100 + 5_000_000_000,
                    civil: 0,
                });
            },
            true,
        );
        for _ in 0..50 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        runtime.hold_effects = false;
        let frames = serve(
            runtime,
            &mut [&mut b_client, &mut c_client],
            PATIENCE,
            |frames| connack(&frames[0]).is_some() && connack(&frames[1]).is_some(),
        );
        assert_eq!(
            connack(&frames[1]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "C's CONNACK: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "B resumed a session whose expiry passed: {frames:?}; {}",
            runtime.rest_report()
        );
        runtime.packet(c, 0x30, vec![0, 1, b't', 0, b'x']).unwrap();
        let frames = serve(
            runtime,
            &mut [&mut b_client],
            Duration::from_millis(300),
            |frames| frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
        );
        assert!(
            !frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
            "B received a publication through the expired session's subscription: {frames:?}"
        );
        assert!(runtime.peers.contains_key(&b), "B closed");
    });
}

/// Twelve unrelated detachments are live in the lifecycle (its non-open
/// places full, the places kept for opens free), their commands held. A,
/// whose session expires one second after its connection ends, loses its
/// transport: its detach is refused for want of a non-open place and waits
/// in the closing lane, while its transport's close, applied meanwhile,
/// unbinds the session without the deadline the detach would give it. B
/// requests A's Client Identifier with Clean Start false two seconds later,
/// past that deadline. A resume needs no non-open place: without the
/// runtime's gate behind a finite detach (`intent_gates_successor`), B's
/// open would take a place kept for opens and resume the expired session.
/// With it, B waits until A's detach is in the lifecycle order, and gets
/// Session Present 0.
#[test]
fn a_successor_waits_behind_a_finite_detach_refused_for_a_non_open_place() {
    let clock = Arc::new(crate::session_time::testing::FakeClock::new(
        SessionClockReading {
            domain: [0x4e; 32],
            tick: 100,
            civil: 0,
        },
    ));
    let advance = clock.clone();
    with_runtime_clock(128, clock, |runtime, _| {
        let places = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS
            - mqttiumd_core::owner::LIFECYCLE_OPEN_RESERVE;
        let (a, mut a_client) = peer(runtime);
        runtime
            .connect(
                a,
                codec::Connect {
                    expiry: SessionExpiry::After(1),
                    ..connect_packet(b"finite-a")
                },
            )
            .unwrap();
        let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert!(connack(&frames[0]).is_some(), "A's CONNACK: {frames:?}");
        let mut fillers = Vec::new();
        for n in 0..places {
            let (filler, mut client) = peer(runtime);
            runtime
                .connect(
                    filler,
                    codec::Connect {
                        expiry: SessionExpiry::After(600),
                        ..connect_packet(format!("filler-{n}").as_bytes())
                    },
                )
                .unwrap();
            let frames = serve(runtime, &mut [&mut client], PATIENCE, |frames| {
                connack(&frames[0]).is_some()
            });
            assert!(connack(&frames[0]).is_some(), "filler {n}: {frames:?}");
            fillers.push((filler, client));
        }
        let deadline = Instant::now() + PATIENCE;
        while !runtime.frames.is_empty() {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        // The twelve detachments fill the non-open places, held.
        runtime.hold_effects = true;
        for (filler, _) in &fillers {
            runtime.close(*filler, "test_lost").unwrap();
        }
        for _ in 0..20 {
            if runtime.owner.lifecycle_count() == places {
                break;
            }
            runtime.drain_inputs().unwrap();
        }
        assert_eq!(
            runtime.owner.lifecycle_count(),
            places,
            "the detachments do not fill the non-open places; {}",
            runtime.rest_report()
        );
        // A loses its transport: its detach is refused, its close applied.
        runtime.close(a, "test_lost").unwrap();
        drop(a_client);
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.closing_facts_iter().any(|input| matches!(
                input,
                Input::DetachSession { connection, .. } if connection.generation == a
            )),
            "A's detach is not waiting in the closing lane; {}",
            runtime.rest_report()
        );
        // Two seconds later, past A's deadline, B requests its session.
        advance.set(SessionClockReading {
            domain: [0x4e; 32],
            tick: 100 + 2_000_000_000,
            civil: 0,
        });
        let (b, mut b_client) = peer(runtime);
        runtime
            .connect(
                b,
                codec::Connect {
                    expiry: SessionExpiry::After(1),
                    ..connect_packet(b"finite-a")
                },
            )
            .unwrap();
        for _ in 0..50 {
            runtime.writer_results().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime.owner.lifecycle_op_for_connection(b).is_none(),
            "B's open joined the lifecycle ahead of A's detach; {}",
            runtime.rest_report()
        );
        runtime.hold_effects = false;
        let frames = serve(runtime, &mut [&mut b_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "B resumed a session whose expiry had passed: {frames:?}; {}",
            runtime.rest_report()
        );
    });
}

/// A successor and an unchanged detach of its session (record 0074, note
/// of 13 December 2026), on the lifecycle choice (record 0069): the
/// successor's open waits behind the close of its session. A's session
/// never expires and its DISCONNECT keeps that: its detach changes
/// nothing, and no runtime gate holds a successor's CONNECT behind it.
/// Twelve unrelated detachments fill the non-open places, held: A's
/// detach waits in the lifecycle queue, while its transport's close
/// unbinds the session. B requests A's Client Identifier with Clean
/// Start false: its open waits, parked behind A's detach, although a
/// place kept for opens is free (before the choice, it took that place
/// ahead of the detach). Once the commands go, A's detach is admitted,
/// then B resumes the session (Session Present 1, its subscription
/// delivering): the session is B's, nothing lost.
#[test]
fn a_successor_waits_behind_an_unchanged_detach_of_its_session_and_keeps_it() {
    with_runtime(128, |runtime, _| {
        let places = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS
            - mqttiumd_core::owner::LIFECYCLE_OPEN_RESERVE;
        let (a, mut a_client) = peer(runtime);
        runtime.connect(a, connect_packet(b"second-a")).unwrap();
        let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert!(connack(&frames[0]).is_some(), "A's CONNACK: {frames:?}");
        runtime
            .packet(a, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
            frames[0].iter().any(|(kind, _)| *kind == 0x90)
        });
        assert!(
            frames[0].iter().any(|(kind, _)| *kind == 0x90),
            "A's SUBACK: {frames:?}"
        );
        let (c, mut c_client) = peer(runtime);
        runtime.connect(c, connect_packet(b"second-c")).unwrap();
        let frames = serve(runtime, &mut [&mut c_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert!(connack(&frames[0]).is_some(), "C's CONNACK: {frames:?}");
        let mut fillers = Vec::new();
        for n in 0..places {
            let (filler, mut client) = peer(runtime);
            runtime
                .connect(
                    filler,
                    codec::Connect {
                        expiry: SessionExpiry::After(600),
                        ..connect_packet(format!("second-filler-{n}").as_bytes())
                    },
                )
                .unwrap();
            let frames = serve(runtime, &mut [&mut client], PATIENCE, |frames| {
                connack(&frames[0]).is_some()
            });
            assert!(connack(&frames[0]).is_some(), "filler {n}: {frames:?}");
            fillers.push((filler, client));
        }
        let deadline = Instant::now() + PATIENCE;
        while !runtime.frames.is_empty() {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        let session = runtime.sessions.get(b"second-a".as_slice()).unwrap().id;
        runtime.hold_effects = true;
        for (filler, _) in &fillers {
            runtime.close(*filler, "test_lost").unwrap();
        }
        for _ in 0..20 {
            if runtime.owner.lifecycle_count() == places {
                break;
            }
            runtime.drain_inputs().unwrap();
        }
        assert_eq!(
            runtime.owner.lifecycle_count(),
            places,
            "{}",
            runtime.rest_report()
        );
        // A's DISCONNECT keeps its expiry (Never, stated): its detach is refused
        // for a non-open place and waits; its close is applied.
        runtime
            .packet(a, 0xe0, vec![0, 5, 0x11, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        drop(a_client);
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&a) {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..5 {
            runtime.drain_inputs().unwrap();
        }
        assert!(
            runtime.closing_facts_iter().any(|input| matches!(
                input,
                Input::DetachSession { connection, .. } if connection.generation == a
            )),
            "A's detach is not waiting in the closing lane; {}",
            runtime.rest_report()
        );
        // B's open waits behind A's detach, a place kept for opens free.
        let (b, mut b_client) = peer(runtime);
        runtime.connect(b, connect_packet(b"second-a")).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.will_connects.contains_key(&b) {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            runtime.writer_results().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..5 {
            runtime.drain_inputs().unwrap();
        }
        assert!(
            runtime.owner.lifecycle_op_for_connection(b).is_none(),
            "B's open joined ahead of A's detach; {}",
            runtime.rest_report()
        );
        assert!(
            runtime.closing_facts_iter().any(|input| matches!(
                input,
                Input::DetachSession { connection, .. } if connection.generation == a
            )),
            "A's detach is no longer waiting"
        );
        runtime.hold_effects = false;
        let frames = serve(
            runtime,
            &mut [&mut b_client, &mut c_client],
            PATIENCE,
            |frames| connack(&frames[0]).is_some(),
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![1, 0]),
            "B did not resume the session: {frames:?}; {}",
            runtime.rest_report()
        );
        let deadline = Instant::now() + PATIENCE;
        while !(runtime.closing_facts() == 0 && runtime.owner.lifecycle_count() == 0) {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            runtime.owner.connection_of(session),
            Some(b),
            "the session is not B's after A's detach"
        );
        runtime.packet(c, 0x30, vec![0, 1, b't', 0, b'x']).unwrap();
        let frames = serve(runtime, &mut [&mut b_client], PATIENCE, |frames| {
            frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30)
        });
        assert!(
            frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
            "B's subscription does not deliver: {frames:?}"
        );
    });
}
