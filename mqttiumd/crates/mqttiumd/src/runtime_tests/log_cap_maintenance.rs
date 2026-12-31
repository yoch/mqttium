//! Maintenance requests (the session-clock checkpoint, the message-expiry
//! sweep, the purge of a policy reload) that a `log` store refuses at the
//! cap of its second segment
//! while the checkpoint image is written: a temporary refusal, never a
//! failure that ends the coordinator; the same broker completes the work
//! once the image is written.
use super::reconcile_schedules::{narrowing_rules, records, turns_until};
use super::*;

/// A retained publication on `t` that expires one second after it is
/// observed.
const EXPIRING_RETAINED: [u8; 10] = [0, 1, b't', 5, 2, 0, 0, 0, 1, b'v'];

/// How long the work may take to complete once the worker is released.
const RELEASED: Duration = Duration::from_secs(30);

/// Applies the answers of the store, up to the one that `own` knows: whether
/// it says that the work was done. The answer to an earlier request may come
/// first.
fn own_answer(
    runtime: &mut Runtime<'_>,
    own: impl Fn(&ControlResponse) -> Option<bool>,
    goes_on: &str,
) -> bool {
    loop {
        let reply = next_control_reply(runtime);
        let done = own(&reply);
        runtime.apply_control_response(reply).expect(goes_on);
        if let Some(done) = done {
            return done;
        }
    }
}

/// `own_answer` to a clock checkpoint: `true` when it advanced the anchor.
fn checkpoint_answer(runtime: &mut Runtime<'_>) -> bool {
    own_answer(
        runtime,
        |reply| match reply {
            ControlResponse::ClockCheckpoint { result, .. } => Some(result.is_ok()),
            ControlResponse::ClockCheckpointDeferred { .. } => Some(false),
            _ => None,
        },
        "the coordinator goes on after a clock checkpoint at the cap",
    )
}

/// Submits a clock checkpoint as the coordinator does, and applies its
/// answer. `true` when it advanced the anchor.
fn clock_checkpoint(runtime: &mut Runtime<'_>) -> bool {
    let reading = runtime.clock.host().read().unwrap();
    runtime.clock_checkpoint = Some((reading, Instant::now()));
    runtime
        .writer
        .threaded_mut()
        .control_sender
        .send(ControlRequest::ClockCheckpoint {
            expected: runtime.clock_anchor,
            reading,
        })
        .unwrap();
    checkpoint_answer(runtime)
}

/// Clock checkpoints until one is refused at the cap.
fn reach_the_cap(runtime: &mut Runtime<'_>) {
    for _ in 0..400 {
        if !clock_checkpoint(runtime) {
            return;
        }
    }
    panic!("a clock checkpoint reaches the cap");
}

/// The coordinator's own message-expiry step, and the answer to the
/// request it sent, if it sent one: `Some(true)` when the sweep removed the
/// retained value, `Some(false)` when the store deferred it (or removed
/// nothing), `None` when nothing was sent (a deferral still pending).
fn own_sweep(runtime: &mut Runtime<'_>) -> Option<bool> {
    runtime.expire_messages().unwrap();
    // Every answer is applied as soon as it is read: a request in flight
    // after the step is one the step sent.
    if runtime.message_expiry_request.is_none() || runtime.message_expiry_retry {
        return None;
    }
    Some(own_answer(
        runtime,
        |reply| match reply {
            ControlResponse::MessageExpiry { result, .. } => Some(
                result
                    .as_ref()
                    .is_ok_and(|sweep| sweep.retained_removed > 0),
            ),
            ControlResponse::MessageExpiryDeferred { .. }
            | ControlResponse::MessageExpiryUnknown { .. } => Some(false),
            _ => None,
        },
        "the coordinator goes on after a sweep at the cap",
    ))
}

/// The coordinator's own clock-checkpoint step, owed once the last one is
/// older than its period, and the answer to what it submitted, if it
/// submitted: `Some(true)` when the anchor advanced.
fn own_clock_checkpoint(runtime: &mut Runtime<'_>) -> Option<bool> {
    // Past its 30 s period, short of its 31 s lateness.
    runtime.last_clock_checkpoint = Instant::now() - Duration::from_millis(30_500);
    runtime.expire_sessions().unwrap();
    runtime.clock_checkpoint?;
    Some(checkpoint_answer(runtime))
}

/// With a deferral pending, the wait's bound is at most its retry's
/// instant, and the test build's oracle, run at this wait, agrees.
fn bound_holds_the_retry(runtime: &Runtime<'_>) {
    let now = Instant::now();
    let bound = runtime.wait_until(now);
    for deferred in [
        runtime.message_expiry_deferred.get(),
        runtime.clock_checkpoint_deferred.get(),
    ]
    .into_iter()
    .flatten()
    {
        assert!(
            bound.is_some_and(|bound| bound <= deferred.max(now)),
            "the wait ends at {bound:?}, after the retry at {deferred:?}"
        );
    }
}

/// Drives the coordinator's own steps until `step` is done, counting what
/// it sent: the deferrals are resent by the coordinator, at their instant.
fn until_done(
    runtime: &mut Runtime<'_>,
    step: fn(&mut Runtime<'_>) -> Option<bool>,
    deadline: Instant,
) -> u32 {
    let mut sent = 0;
    loop {
        bound_holds_the_retry(runtime);
        match step(runtime) {
            Some(true) => return sent + 1,
            Some(false) => sent += 1,
            None => {}
        }
        assert!(
            Instant::now() < deadline,
            "the step completes: sent {sent}, expiry request {:?} retry {} deferred {:?}, clock checkpoint {:?} deferred {:?}",
            runtime.message_expiry_request,
            runtime.message_expiry_retry,
            runtime.message_expiry_deferred.get(),
            runtime.clock_checkpoint,
            runtime.clock_checkpoint_deferred.get()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn maintenance_refused_at_the_log_cap_is_completed_by_the_same_broker() {
    let controls = Directory::new();
    // Small enough for clock checkpoints to fill to the cap in a few
    // hundred frames, large enough for the setup's writes to stay below
    // it whatever the speed of a worker not yet held.
    std::fs::write(controls.0.join("log-checkpoint-bytes"), b"2048").unwrap();
    let hold = controls.0.join("hold-log-image");
    with_runtime_layout(
        128,
        TestWriter::Log,
        // A hooks directory runs a `log` store only with log pause points:
        // this one acts only on a Will's end, which this test has none of.
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec!["will.end.prepared".to_owned()],
        },
        |runtime, _directory| {
            // A session that outlives its connection: the coordinator owes
            // its clock checkpoints.
            let (detached, mut detached_socket) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                expiry: SessionExpiry::After(3600),
                ..connect_packet(b"cap-detached")
            };
            runtime.connect(detached, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut detached_socket).0, 0x20);
            runtime.close(detached, "test_lost").unwrap();
            until(runtime, |r| {
                !r.session_deadlines.timers().is_empty()
                    && !r.owner.session_status().lifecycle_pending
                    && r.closing_facts() == 0
                    && r.lifecycle_inflight.is_empty()
            });
            let (generation, mut socket) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(b"cap-maintenance")
            };
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut socket).0, 0x20);
            runtime
                .packet(generation, 0x31, EXPIRING_RETAINED.to_vec())
                .unwrap();
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
            // From here every image worker that starts is held: clock
            // checkpoints fill the second segment to its cap. A worker
            // started before the hold may be the one refused for (slow,
            // not held): after a pause that ends it and lets the retained
            // value expire, the cap is reached again, with a held worker.
            std::fs::write(&hold, b"").unwrap();
            reach_the_cap(runtime);
            std::thread::sleep(Duration::from_millis(1200));
            reach_the_cap(runtime);
            // The coordinator's own steps meet the cap: deferred, resent at
            // their instant, deferred again while the worker is held.
            let held = Instant::now() + Duration::from_millis(600);
            let mut clock_sent = 0;
            let mut sweeps_sent = 0;
            while Instant::now() < held {
                bound_holds_the_retry(runtime);
                if let Some(done) = own_clock_checkpoint(runtime) {
                    assert!(!done, "a clock checkpoint at the cap is written");
                    clock_sent += 1;
                }
                if let Some(done) = own_sweep(runtime) {
                    assert!(!done, "the sweep at the cap is written");
                    sweeps_sent += 1;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(
                clock_sent >= 2 && sweeps_sent >= 2,
                "resent by the coordinator: {clock_sent} clock checkpoints, {sweeps_sent} sweeps"
            );
            std::fs::remove_file(&hold).unwrap();
            let deadline = Instant::now() + RELEASED;
            until_done(runtime, own_clock_checkpoint, deadline);
            until_done(runtime, own_sweep, deadline);
        },
    );
}

/// A policy purge that meets the cap: the page is sent again after its
/// pause for as long as the store refuses it, the stall journalled once,
/// and the new rules stay in force. The subscriber they narrow
/// acknowledges the copy it was sent meanwhile: none of the three behind
/// it is sent, and the purge, once the image is written, ends each once.
#[test]
fn a_policy_purge_refused_at_the_log_cap_is_completed_by_the_same_broker() {
    let controls = Directory::new();
    std::fs::write(controls.0.join("log-checkpoint-bytes"), b"4096").unwrap();
    let hold = controls.0.join("hold-log-image");
    with_runtime_layout(
        128,
        TestWriter::Log,
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec!["will.end.prepared".to_owned()],
        },
        |runtime, directory| {
            // The per-session count is kept only under a bound.
            runtime.owner.set_queue_limit(1000);
            let connected = |runtime: &mut Runtime<'_>, client: &[u8]| {
                let (generation, mut socket) = peer(runtime);
                let connect = codec::Connect {
                    keep_alive: 0,
                    receive_maximum: 1,
                    ..connect_packet(client)
                };
                runtime.connect(generation, connect).unwrap();
                until(runtime, |r| r.session_requests.is_empty());
                assert_eq!(served_frame(runtime, &mut socket).0, 0x20);
                (generation, socket)
            };
            let (subscriber, mut sub) = connected(runtime, b"cap-narrowed");
            runtime
                .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut sub).0, 0x90);
            let session = runtime.sessions[b"cap-narrowed".as_slice()].id;
            let (source, mut publisher) = connected(runtime, b"cap-publisher");
            // Each expires in a day: such a message is claimed only as it takes
            // its place in the window, never ahead of it.
            for id in 1..=4 {
                let body = vec![0, 1, b't', 0, id, 5, 0x02, 0, 1, 0x51, 0x80, b'v'];
                runtime.packet(source, 0x32, body).unwrap();
                assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
            }
            // The window of one: one copy sent, three queued behind it.
            let (first, body) = served_frame(runtime, &mut sub);
            assert_eq!(first, 0x32);
            until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
            std::fs::write(&hold, b"").unwrap();
            // Twice, with a pause: the first refusal may be for a worker
            // started before the hold.
            reach_the_cap(runtime);
            std::thread::sleep(Duration::from_millis(500));
            reach_the_cap(runtime);
            runtime.reload_begin_rules(narrowing_rules());
            let mut retries = std::collections::BTreeSet::new();
            let mut serve = |runtime: &mut Runtime<'_>, time: Duration| {
                let end = Instant::now() + time;
                while Instant::now() < end {
                    runtime
                        .turn_at(Instant::now())
                        .expect("the coordinator goes on after a purge page at the cap");
                    let event = runtime.reload.event.as_deref();
                    retries.extend(event.expect("the purge waits").retry_at.get());
                    std::thread::sleep(Duration::from_millis(1));
                }
            };
            serve(runtime, Duration::from_millis(400));
            sub.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
            serve(runtime, Duration::from_millis(400));
            let retries: Vec<Instant> = retries.into_iter().collect();
            assert!(retries.len() >= 3, "sent again: {}", retries.len());
            assert!(
                retries
                    .windows(2)
                    .all(|pair| pair[1] - pair[0] >= Duration::from_millis(50)),
                "a deferred page was sent again before its pause"
            );
            assert_eq!(
                records(directory, "policy_reload_deferred").len(),
                1,
                "the stall is journalled once"
            );
            std::fs::remove_file(&hold).unwrap();
            turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
            let completed = records(directory, "policy_reload_completed");
            assert!(
                completed[0].contains("\"purged_obligations\":3"),
                "{completed:?}"
            );
            turns_until(runtime, Instant::now, |r| {
                r.owner.queued_count(session).unwrap_or(0) == 0
            });
            let silent = Instant::now() + Duration::from_millis(300);
            sub.set_nonblocking(true).unwrap();
            while Instant::now() < silent {
                runtime.turn_at(Instant::now()).unwrap();
                assert!(
                    !matches!(sub.peek(&mut [0u8; 1]), Ok(1..)),
                    "a revoked copy was sent"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        },
    );
}

/// A page the store deferred is a source of the kept wait bound: with its
/// retry pending, the scalar part of the bound is the retry's instant (not
/// at once, not the next fresh sweep), and the oracle of the test build,
/// which recomputes every source at every wait, agrees with the bound the
/// wait reads. Once the instant passed, the retry is due at once. With a
/// clock checkpoint deferred, the oracle agrees too.
#[test]
fn a_deferred_retry_is_a_source_of_the_wait_bound_and_the_oracle_agrees() {
    with_runtime_layout(
        128,
        TestWriter::Log,
        Hooks::default(),
        |runtime, _directory| {
            let _uncapped = super::peer_deadlines::Uncapped::on();
            let now = Instant::now();
            let header = (runtime.message_now().unwrap(), None);
            runtime.message_expiry_request = Some(header);
            runtime.message_expiry_input = None;
            runtime.message_expiry_retry = true;
            let at = now + crate::runtime::MAINTENANCE_DEFERRED;
            runtime.message_expiry_deferred.set(Some(at));
            runtime.scalars_moved();
            // `wait_until` runs the oracle at this wait (`check_wait_bound`).
            let bound = runtime.wait_until(now);
            assert!(bound.is_some_and(|b| b <= at), "{bound:?} {at:?}");
            let (owed, fresh) = runtime.message_expiry_parts(now);
            assert_eq!((owed, fresh), (Some(at), None), "the retry's instant");
            let later = at + Duration::from_millis(1);
            assert_eq!(
                runtime.message_expiry_parts(later).0,
                Some(later),
                "due once passed"
            );
            let _ = runtime.wait_until(later);

            runtime.message_expiry_request = None;
            runtime.message_expiry_retry = false;
            runtime.message_expiry_deferred.set(None);
            runtime.clock_checkpoint = None;
            let deferred = runtime.clock_now() + Duration::from_secs(3600);
            runtime.clock_checkpoint_deferred.set(Some(deferred));
            runtime.scalars_moved();
            // The oracle of the session deadlines and of the bound at this wait.
            let _ = runtime.wait_until(runtime.clock_now());
        },
    );
}
