//! A session end whose resolution fenced it (ADR 0071) never executed,
//! and the end is still owed: the owner keeps it and issues it again after
//! the resolution delay, under a fresh operation, with the disposition the
//! client chose. On the real writer and durable store: two fences in a row,
//! then a commit, then a reopen of the same store. A Will on loss is
//! published once (MQTT-3.1.2-8); a normal DISCONNECT publishes none
//! (MQTT-3.14.4-3), before the reopen and after it.
use super::will_behind_subscription::beside_endless_subscriptions;
use super::will_beside_session_ends::receiver;
use super::*;
use mqttiumd_contract::outcome::RejectReason;

const TURN: TurnGrant = TurnGrant {
    work_limit: WorkUnits::new(65536),
};

pub(super) fn step(runtime: &mut Runtime<'_>, input: Input) {
    let outcome = runtime.owner.step(input, TURN);
    assert!(
        matches!(outcome, StepOutcome::Applied { .. }),
        "{outcome:?}"
    );
}

/// The session end the owner's box holds, not yet dispatched.
fn pending_end(runtime: &Runtime<'_>) -> (EffectId, OperationId) {
    runtime
        .owner
        .outbox()
        .pending()
        .find_map(|pending| match pending.effect() {
            Effect::Persist { command }
                if matches!(command.recipe.get(), Recipe::SessionLifecycle(_)) =>
            {
                Some((pending.id(), command.recipe.operation()))
            }
            _ => None,
        })
        .expect("a session end waits in the box")
}

/// A real resolution reaches the writer before the end's `Persist`: its
/// durable fence proves that the end never executed. Its answer is applied,
/// and nothing stops.
pub(super) fn fence_pending_end(runtime: &mut Runtime<'_>) -> OperationId {
    let (effect, operation) = pending_end(runtime);
    runtime
        .writer
        .threaded_mut()
        .control_sender
        .send(ControlRequest::Lifecycle(
            OwnedEffect::new(effect, Effect::ResolveAndFence { operation }),
            crate::writer::ReplyPermit::none(),
        ))
        .unwrap();
    let ControlResponse::Lifecycle { reply, .. } = next_lifecycle_reply(runtime) else {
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
    runtime
        .drain_inputs()
        .expect("a fenced session end stops nothing");
    assert!(!runtime.owner.lifecycle_operation_is_live(operation));
    operation
}

/// The deadline of the kept end, brought forward and stepped at once: the
/// end issued again stays in the box for the next fence.
fn issue_again(runtime: &mut Runtime<'_>) {
    let token = runtime
        .timers
        .keys()
        .find(|token| runtime.owner.lifecycle_deadline_is_live(*token))
        .expect("fenced_session_end_forgotten");
    step(
        runtime,
        Input::Deadline {
            token,
            now: LogicalTime::new(0),
        },
    );
}

/// The Will publications of `will` the store committed.
fn published(directory: &Path, will: OperationId) -> usize {
    let state =
        mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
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

fn fenced_twice_then_committed(publish: bool) {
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
            let (generation, mut client) = peer(runtime);
            runtime
                .connect(
                    generation,
                    will_connect(b"fenced-end", SessionExpiry::OnDisconnect),
                )
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            let cached = runtime.sessions[b"fenced-end".as_slice()].clone();
            let opened_by = cached.opened_by.unwrap();
            will = Some(opened_by);
            step(
                runtime,
                Input::EndSessionWill {
                    connection: ConnectionKey {
                        session: cached.id,
                        generation,
                    },
                    opened_by: Some(opened_by),
                    expiry: SessionExpiry::OnDisconnect,
                    observed_at: runtime.session_now().unwrap(),
                    publish,
                },
            );
            let first = fence_pending_end(runtime);
            issue_again(runtime);
            let second = fence_pending_end(runtime);
            assert!(second > first, "issued again under a fresh operation");
            issue_again(runtime);
            until(runtime, |r| {
                !r.owner.session_status().lifecycle_pending
                    && r.owner.will_dispatch().is_none()
                    && published(directory, opened_by) == usize::from(publish)
            });
            let state = mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite"))
                .unwrap();
            assert!(state.sessions.is_empty(), "the session ended");
            assert!(state.wills.is_empty(), "the Will is decided");
            assert_eq!(published(directory, opened_by), usize::from(publish));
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
                !r.owner.session_status().lifecycle_pending && r.owner.will_dispatch().is_none()
            });
            assert_eq!(
                published(directory, will),
                usize::from(publish),
                "the reopen publishes the Will again or one the client cancelled"
            );
        },
    );
}

#[test]
fn a_will_end_on_loss_fenced_twice_publishes_the_will_once() {
    fenced_twice_then_committed(true);
}

#[test]
fn a_normal_disconnect_fenced_twice_publishes_no_will() {
    fenced_twice_then_committed(false);
}

/// A fenced Detach is issued again with its observation time and expiry,
/// rather than stopping the broker: the session ends detached, its
/// deadline the one of the original observation.
#[test]
fn a_fenced_detach_is_issued_again_instead_of_stopping_the_broker() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        let mut connect = connect_packet(b"fenced-detach");
        connect.expiry = SessionExpiry::After(60);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        let cached = runtime.sessions[b"fenced-detach".as_slice()].clone();
        let observed_at = runtime.session_now().unwrap();
        step(
            runtime,
            Input::DetachSession {
                connection: ConnectionKey {
                    session: cached.id,
                    generation,
                },
                opened_by: cached.opened_by,
                expiry: SessionExpiry::After(60),
                observed_at,
            },
        );
        fence_pending_end(runtime);
        issue_again(runtime);
        until(runtime, |r| !r.owner.session_status().lifecycle_pending);
        let durable =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        let detached = durable.sessions[&cached.id]
            .detached
            .expect("the session is detached");
        assert_eq!(
            Some(detached.deadline),
            SessionExpiry::After(60).deadline(observed_at)
        );
    });
}

/// The end of a session with subscriptions, fenced, whose retry waits for an
/// unrelated SUBSCRIBE to finish is not retried ahead of the result that
/// finishes it. The retry is due on the control lane, the SUBSCRIBE's committed
/// result waits on the ordinary lane: one drain applies the result, whatever
/// the retry answers, and the end then commits. Selecting the retry for every
/// step of the pass, and again in the next, would leave the result unapplied
/// for ever.
#[test]
fn a_fenced_end_retry_leaves_its_turn_to_the_result_it_waits_for() {
    with_runtime(128, |runtime, directory| {
        let (other, mut other_client) = peer(runtime);
        runtime
            .connect(other, connect_packet(b"fenced-end-other"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut other_client);
        let session = fenced_with_subscriptions(runtime);
        // The unrelated SUBSCRIBE reaches the store; its committed result
        // is collected on the ordinary lane, not applied.
        runtime
            .packet(other, 0x82, vec![0, 1, 0, 0, 1, b'u', 1])
            .unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime
            .inputs
            .iter()
            .any(|input| matches!(input, Input::StoreResult { .. }))
        {
            assert!(Instant::now() < deadline, "the SUBSCRIBE committed");
            runtime.writer_results().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let token = runtime
            .timers
            .keys()
            .find(|token| runtime.owner.lifecycle_deadline_is_live(*token))
            .expect("fenced_session_end_forgotten");
        runtime
            .queue(Input::Deadline {
                token,
                now: LogicalTime::new(0),
            })
            .unwrap();
        assert!(
            runtime
                .control_inputs
                .iter()
                .any(|input| matches!(input, Input::Deadline { .. })),
            "the retry is due on the control lane"
        );
        runtime.drain_inputs().unwrap();
        assert!(
            !runtime
                .inputs
                .iter()
                .any(|input| matches!(input, Input::StoreResult { .. })),
            "one drain applies the SUBSCRIBE's result: inputs={:?} control={:?}",
            runtime.inputs,
            runtime.control_inputs
        );
        until(runtime, |r| !r.owner.session_status().lifecycle_pending);
        let durable =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(!durable.sessions.contains_key(&session), "it has ended");
        assert_eq!(served_frame(runtime, &mut other_client).0, 0x90);
    });
}

/// A session with subscriptions whose end was fenced, and is kept.
pub(super) fn fenced_with_subscriptions(runtime: &mut Runtime<'_>) -> SessionId {
    let (leaving, _client) = receiver(runtime, b"leaving");
    let session = runtime.sessions[b"leaving".as_slice()].id;
    runtime.test_controls.hold_effects = true;
    runtime.close(leaving, "test_close").unwrap();
    until(runtime, |r| r.owner.lifecycle_count() == 1);
    fence_pending_end(runtime);
    runtime.test_controls.hold_effects = false;
    session
}

/// The end of a session with subscriptions was fenced. It goes again when its
/// time has come, among clients that subscribe without pause.
#[test]
fn a_fenced_end_with_subscriptions_goes_again_while_clients_subscribe() {
    beside_endless_subscriptions(
        fenced_with_subscriptions,
        |runtime, _| {
            let token = runtime
                .timers
                .keys()
                .find(|token| runtime.owner.lifecycle_deadline_is_live(*token))
                .expect("fenced_session_end_forgotten");
            let now = LogicalTime::new(0);
            runtime.queue(Input::Deadline { token, now }).unwrap();
        },
        |runtime, _| !runtime.owner.session_status().lifecycle_pending,
    );
}
