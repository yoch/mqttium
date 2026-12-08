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
    runtime.connect(c, connect_packet(b"ended-c")).unwrap();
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
fn close_in_box(runtime: &Runtime<'_>) -> bool {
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
            successor_behind_an_unrelated_open(runtime, vec![0, 5, 0x11, 0, 0, 0, 0]);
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

/// As above, but A's DISCONNECT keeps its Session Expiry Interval (Never,
/// as at its CONNECT): its detach changes nothing stored and waits for C's
/// open like the end did. It does not keep B from the batch C's open is
/// in: B's open is submitted while C's answer is still held, and B
/// resumes the session, which persists, with Session Present 1, and with
/// it A's subscription.
#[test]
fn an_unchanged_detach_does_not_keep_a_successor_from_the_batch() {
    with_runtime(128, |runtime, _| {
        let (b, mut b_client, c, mut c_client) =
            successor_behind_an_unrelated_open(runtime, vec![0, 5, 0x11, 0xff, 0xff, 0xff, 0xff]);
        let deadline = Instant::now() + Duration::from_secs(2);
        while !submitted(runtime, b) && Instant::now() < deadline {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            submitted(runtime, c),
            "C's open was answered while effects were held"
        );
        assert!(
            submitted(runtime, b),
            "B waits behind a detach that changes nothing stored; {}",
            runtime.rest_report()
        );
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
            Some(vec![1, 0]),
            "B did not resume the persisting session: {frames:?}; {}",
            runtime.rest_report()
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
