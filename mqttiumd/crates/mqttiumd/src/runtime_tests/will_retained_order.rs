//! A retained Will whose publication the store refused (here, a fence of
//! its operation, ADR 0071) is read again and published at a retry
//! deadline. A retained value, or a retained clear, that a client
//! publishes on the same topic while that retry is pending was accepted
//! after the Will: the retry still publishes the Will to live subscribers,
//! once, but must not replace the newer retained state (MQTT-3.3.1-5: the
//! retained message is the last one published on its topic). On the real
//! writer and SQLite store, before and after a restart.
use super::*;
use mqttiumd_contract::outcome::RejectReason;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(65536),
};

const TOPIC: &[u8] = b"atelier/sensor/status";
const WILL: &[u8] = b"offline-private";
const NEWER: &[u8] = b"online-again";

/// The Will publication the owner's box holds, not yet dispatched.
fn pending_will(runtime: &Runtime<'_>) -> Option<(EffectId, OperationId)> {
    runtime
        .owner
        .outbox()
        .pending()
        .find_map(|pending| match pending.effect() {
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::WillPublication(_)) =>
            {
                Some((pending.id(), command.recipe.operation()))
            }
            _ => None,
        })
}

/// The Will publications of `will` the store committed.
fn published(directory: &Path, will: OperationId) -> usize {
    let state =
        mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
    state
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { will: w, .. })
                    if w == will
            )
        })
        .count()
}

/// The next frame `client` reads within `budget` of serving the runtime;
/// each round brings every armed deadline forward, as time would.
fn next_frame(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    budget: Duration,
) -> Option<(u8, Vec<u8>)> {
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let deadline = Instant::now() + budget;
    let mut first = [0u8; 1];
    let frame = loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("the connection closed"),
            Ok(_) => {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                break Some(read_frame(client));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(err) => panic!("peek failed: {err:?}"),
        }
        if Instant::now() >= deadline {
            break None;
        }
        let tokens: Vec<_> = runtime
            .timers
            .keys()
            .copied()
            .filter(|token| runtime.owner.deadline_is_live(*token))
            .collect();
        for token in tokens {
            let outcome = runtime.owner.step(
                Input::Deadline {
                    token,
                    now: LogicalTime::new(0),
                },
                TURN,
            );
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "{outcome:?}"
            );
        }
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    frame
}

/// The topic, Packet Identifier and payload of an MQTT 5 PUBLISH frame.
fn publish_parts(first: u8, body: &[u8]) -> (Vec<u8>, Option<[u8; 2]>, Vec<u8>) {
    assert_eq!(first >> 4, 3, "a PUBLISH: {first:#x}");
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let topic = body[2..2 + length].to_vec();
    let mut at = 2 + length;
    let id = if (first >> 1) & 3 > 0 {
        at += 2;
        Some([body[at - 2], body[at - 1]])
    } else {
        None
    };
    // Properties: a one-byte length is enough for these frames.
    assert!(body[at] < 0x80);
    at += 1 + usize::from(body[at]);
    (topic, id, body[at..].to_vec())
}

fn subscribe(runtime: &mut Runtime<'_>, name: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    runtime.connect(generation, connect_packet(name)).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    let mut body = vec![0, 1, 0, 0, TOPIC.len() as u8];
    body.extend_from_slice(TOPIC);
    body.push(1);
    runtime.packet(generation, 0x82, body).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90);
    (generation, client)
}

/// What a fresh subscriber of the topic receives as retained: the payload
/// of the retained message, or `None`.
fn retained_for_fresh_subscriber(runtime: &mut Runtime<'_>, name: &[u8]) -> Option<Vec<u8>> {
    let (generation, mut client) = subscribe(runtime, name);
    let frame = next_frame(runtime, &mut client, Duration::from_millis(500))?;
    let (topic, id, payload) = publish_parts(frame.0, &frame.1);
    assert_eq!(topic, TOPIC);
    assert_eq!(frame.0 & 1, 1, "a retained message carries RETAIN");
    if let Some(id) = id {
        runtime.packet(generation, 0x40, id.to_vec()).unwrap();
    }
    let more = next_frame(runtime, &mut client, Duration::from_millis(200));
    assert!(more.is_none(), "a second retained frame: {more:?}");
    Some(payload)
}

/// A retained Will refused once; while its retry is pending, a client
/// publishes `newer` retained on the topic (empty: a clear). A live
/// subscriber receives the client's message, then the Will, once; a fresh
/// subscriber, before and after a restart, receives the client's retained
/// state, not the Will.
fn newer_retained_survives_the_will_retry(newer: &[u8]) {
    let directory = Directory::new();
    let clock = || TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap()));
    let mut will = None;
    let expected = (!newer.is_empty()).then(|| newer.to_vec());
    with_runtime_at(
        &directory.0,
        128,
        128,
        clock(),
        Hooks::default(),
        |runtime, directory| {
            let (subscriber, mut receiver) = subscribe(runtime, b"retained-will-watcher");
            // W connects with a retained Will on loss.
            let (generation, mut client) = peer(runtime);
            let mut connect = will_connect(b"retained-will", SessionExpiry::OnDisconnect);
            connect.will.as_mut().unwrap().retain = true;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            let cached = runtime.sessions[b"retained-will".as_slice()].clone();
            let opened_by = cached.opened_by.unwrap();
            will = Some(opened_by);
            // W's connection is lost: its end commits with the Will owed.
            let outcome = runtime.owner.step(
                Input::EndSessionWill {
                    connection: ConnectionKey {
                        session: cached.id,
                        generation,
                    },
                    opened_by: Some(opened_by),
                    expiry: SessionExpiry::OnDisconnect,
                    observed_at: runtime.session_now().unwrap(),
                    publish: true,
                },
                TURN,
            );
            assert!(matches!(outcome, StepOutcome::Applied { .. }));
            // The Will's first admission waits in the box.
            let deadline = Instant::now() + PATIENCE;
            let (effect, operation) = loop {
                runtime.dispatch().unwrap();
                runtime.writer_results().unwrap();
                if let Some(index) = runtime
                    .inputs
                    .iter()
                    .position(|input| matches!(input, Input::WillPage { .. }))
                {
                    let page = runtime.inputs.remove(index).unwrap();
                    let outcome = runtime.owner.step(page, TURN);
                    assert!(matches!(outcome, StepOutcome::Applied { .. }));
                    if let Some(pending) = pending_will(runtime) {
                        break pending;
                    }
                }
                runtime.drain_inputs().unwrap();
                assert!(Instant::now() < deadline, "the Will is never admitted");
                if !runtime
                    .control_inputs
                    .iter()
                    .any(|input| matches!(input, Input::DiscoverWills))
                    && runtime.will_reads.is_none()
                    && runtime.owner.lifecycle_count() == 0
                {
                    runtime.queue(Input::DiscoverWills).unwrap();
                }
                thread::sleep(Duration::from_millis(1));
            };
            // The store refuses it: a real resolution fences it first.
            runtime
                .writer
                .threaded_mut()
                .control_sender
                .send(ControlRequest::Lifecycle(OwnedEffect::new(
                    effect,
                    Effect::ResolveAndFence { operation },
                )))
                .unwrap();
            let ControlResponse::Lifecycle { reply, .. } = next_control_reply(runtime) else {
                panic!("actual writer fence result")
            };
            assert_eq!(
                reply,
                StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced))
            );
            runtime
                .queue(Input::StoreResult {
                    effect,
                    operation,
                    reply,
                })
                .unwrap();
            runtime.drain_inputs().unwrap();
            assert!(!runtime.owner.will_operation_is_live(operation));
            assert_eq!(published(directory, opened_by), 0);
            // While the retry is pending, P publishes `newer`, retained,
            // QoS 1, on the topic: PUBACK, so it is accepted.
            let (publisher, mut sender) = peer(runtime);
            runtime
                .connect(publisher, connect_packet(b"retained-will-publisher"))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut sender).0, 0x20);
            let mut body = vec![0, TOPIC.len() as u8];
            body.extend_from_slice(TOPIC);
            body.extend_from_slice(&[0, 7, 0]);
            body.extend_from_slice(newer);
            runtime.packet(publisher, 0x33, body).unwrap();
            assert_eq!(served_frame(runtime, &mut sender).0, 0x40);
            assert_eq!(published(directory, opened_by), 0, "the retry ran early");
            // S receives P's message live, then the Will, exactly once.
            let mut live = Vec::new();
            while let Some((first, body)) =
                next_frame(runtime, &mut receiver, Duration::from_secs(3))
            {
                let (topic, id, payload) = publish_parts(first, &body);
                assert_eq!(topic, TOPIC);
                if let Some(id) = id {
                    runtime.packet(subscriber, 0x40, id.to_vec()).unwrap();
                }
                live.push(payload);
                if live.len() == 2 {
                    break;
                }
            }
            assert_eq!(live, [newer.to_vec(), WILL.to_vec()], "live frames");
            let extra = next_frame(runtime, &mut receiver, Duration::from_millis(500));
            assert!(extra.is_none(), "a third frame: {extra:?}");
            until(runtime, |r| {
                r.owner.will_dispatch().is_none() && published(directory, opened_by) == 1
            });
            // A fresh subscriber gets P's retained state, not the Will.
            assert_eq!(
                retained_for_fresh_subscriber(runtime, b"retained-will-fresh"),
                expected,
                "the Will's retry replaced a newer retained state"
            );
        },
    );
    let will = will.unwrap();
    with_runtime_at(
        &directory.0,
        128,
        128,
        clock(),
        Hooks::default(),
        |runtime, directory| {
            until(runtime, |r| {
                !r.owner.session_status().lifecycle_pending
                    && r.owner.will_dispatch().is_none()
                    && r.will_reads.is_none()
            });
            assert_eq!(
                published(directory, will),
                1,
                "the reopen publishes the Will"
            );
            assert_eq!(
                retained_for_fresh_subscriber(runtime, b"retained-will-after"),
                expected,
                "after a restart, the Will's retained value replaced a newer one"
            );
        },
    );
}

#[test]
fn a_retained_will_retry_does_not_replace_a_newer_retained_value() {
    newer_retained_survives_the_will_retry(NEWER);
}

#[test]
fn a_retained_will_retry_does_not_undo_a_newer_retained_clear() {
    newer_retained_survives_the_will_retry(b"");
}
