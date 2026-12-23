//! A Will publication whose store command a resolution fenced (ADR 0071)
//! never executed, and the Will is still owed: it is published when the
//! connection is lost (MQTT-3.1.2-8), not at the next restart (record
//! 0034). On the real writer and SQLite store: a subscriber receives the
//! Will exactly once before any restart, and the reopen of the store adds
//! none.
use super::*;
use mqttiumd_contract::outcome::RejectReason;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(65536),
};

const TOPIC: &[u8] = b"atelier/sensor/status";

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
pub(super) fn published(directory: &Path, will: OperationId) -> usize {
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
            Ok(0) => panic!("the subscriber's connection closed"),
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

/// The topic of a PUBLISH frame of `first` byte and `body`.
fn publish_topic(first: u8, body: &[u8]) -> Option<&[u8]> {
    if first >> 4 != 3 {
        return None;
    }
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    Some(&body[2..2 + length])
}

#[test]
fn a_fenced_will_publication_is_published_once_before_any_restart() {
    let directory = Directory::new();
    let clock = || TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap()));
    let mut will = None;
    with_runtime_at(
        &directory.0,
        128,
        128,
        clock(),
        Hooks::default(),
        |runtime, directory| {
            // S subscribes to the Will's topic, QoS 1.
            let (subscriber, mut receiver) = peer(runtime);
            runtime
                .connect(subscriber, connect_packet(b"fenced-will-watcher"))
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut receiver).0, 0x20);
            let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
            subscribe.extend_from_slice(TOPIC);
            subscribe.push(1);
            runtime.packet(subscriber, 0x82, subscribe).unwrap();
            assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
            // W connects with a Will on loss.
            let (generation, mut client) = peer(runtime);
            runtime
                .connect(
                    generation,
                    will_connect(b"fenced-will", SessionExpiry::OnDisconnect),
                )
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            let cached = runtime.sessions[b"fenced-will".as_slice()].clone();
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
            // The end and the Will's read go to the writer; the Will's
            // publication waits in the box.
            let deadline = Instant::now() + PATIENCE;
            let (effect, operation) = loop {
                runtime.dispatch().unwrap();
                runtime.writer_results().unwrap();
                // The page that carries the Will is stepped here, so that
                // its admission stays in the box.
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
            // A real resolution reaches the writer before the publication's
            // `Persist`: its durable fence proves it never executes.
            runtime
                .writer
                .threaded_mut()
                .control_sender
                .send(ControlRequest::Lifecycle(
                    OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
                    crate::writer::ReplyPermit::none(),
                ))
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
            // The Will reaches S once, before any restart.
            let (first, body) = next_frame(runtime, &mut receiver, Duration::from_secs(3))
                .expect("the fenced Will is never published while the broker runs");
            assert_eq!(publish_topic(first, &body), Some(TOPIC), "{first:#x}");
            let [high, low] = [body[2 + TOPIC.len()], body[3 + TOPIC.len()]];
            runtime.packet(subscriber, 0x40, vec![high, low]).unwrap();
            let second = next_frame(runtime, &mut receiver, Duration::from_millis(500));
            assert!(
                second.is_none(),
                "a second frame follows the Will: {second:?}"
            );
            until(runtime, |r| {
                r.owner.will_dispatch().is_none() && published(directory, opened_by) == 1
            });
            let state =
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap();
            assert!(state.wills.is_empty(), "the Will is decided");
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
                "the reopen publishes the Will again"
            );
        },
    );
}

/// A Will goes to the store by a lane of its own, which may be served
/// before the lane of the publications: it is submitted only once every
/// publication submitted before it has its answer, so it commits after
/// them.
#[test]
fn a_will_waits_for_the_answers_of_the_publications_before_it() {
    with_runtime(128, |runtime, _| {
        let (publisher, _publishing) =
            super::settled_wait::connected(runtime, b"publisher", SessionExpiry::OnDisconnect);
        let (page, _will_client) = super::reply_permits::held_will_page(runtime);
        runtime.held_results.push(page);
        // The answer of this one is not read.
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.inflight_route_ops.len(), 1);
        let page = runtime.held_results.pop().expect("the page");
        runtime.queue(page).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(
            pending_will(runtime).is_some(),
            "the Will was submitted before a publication had its answer"
        );
        until(runtime, |r| {
            r.inflight.is_empty() && super::reply_permits::will_decided(r)
        });
    });
}
