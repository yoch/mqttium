//! The lifecycle choice wired into the runtime (ADR 0069, `plan`): what
//! the exhaustive exploration of the pure function leaves to the runtime.
//! Every test of the runtime library also runs the check of each decision
//! (`LifecycleQueue::check_decision`), of the kept bits at every step
//! (`check_lifecycle_bits`) and of the queue at every drain's end
//! (`check_lifecycle_idle`).
use super::*;
use crate::session_time::testing::FakeClock;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [71; 32],
        tick,
    }
}

/// A CONNECT without Keep Alive: a slow run does not close the clients
/// that never ping.
fn quiet_connect(client: &[u8]) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.keep_alive = 0;
    connect
}

/// `count` sessions named `prefix-n`, of one second's expiry, detached by
/// their transport's loss: due once the clock passes one second.
fn detached_expiring(runtime: &mut Runtime<'_>, prefix: &str, count: usize) {
    for n in 0..count {
        let (generation, mut client) = peer(runtime);
        let mut connect = quiet_connect(format!("{prefix}-{n}").as_bytes());
        connect.expiry = SessionExpiry::After(1);
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        read_frame(&mut client);
        runtime.close(generation, "test_lost").unwrap();
        until(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.lifecycle.is_empty()
                && r.lifecycle_inflight.is_empty()
        });
    }
}

/// The clock past every expiry: `count` expiries queued.
fn queue_expiries(runtime: &mut Runtime<'_>, clock: &FakeClock, count: usize) {
    clock.set(sample(1_000_000_000));
    while runtime.lifecycle.expiries_waiting() < count {
        runtime.expire_sessions().unwrap();
    }
    assert_eq!(runtime.lifecycle.expiries_waiting(), count);
}

/// The last decision of the lifecycle choice that admitted a set: its
/// members by class.
fn last_admitted(runtime: &Runtime<'_>) -> Vec<lifecycle_queue::waiting::Place> {
    runtime
        .lifecycle_plans
        .iter()
        .rev()
        .find_map(|decision| match decision {
            lifecycle_queue::waiting::Decision::Admit(members) => Some(members.clone()),
            _ => None,
        })
        .expect("a set was admitted")
}

fn expiries(members: &[lifecycle_queue::waiting::Place]) -> usize {
    members
        .iter()
        .filter(|p| matches!(p, lifecycle_queue::waiting::Place::Expiry(_)))
        .count()
}

/// Every effect handed on and every lifecycle answer read, then one drain.
fn group(runtime: &mut Runtime<'_>) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        runtime.connections().unwrap();
        runtime.dispatch().unwrap();
        runtime.writer_results().unwrap();
        if runtime.lifecycle_inflight.is_empty() && runtime.owner.outbox_is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "a lifecycle answer did not come");
        thread::sleep(Duration::from_millis(1));
    }
    runtime.drain_inputs().unwrap();
}

/// Property: a set the choice admits is stepped member by member with
/// nothing between them, then dispatched once: no answer of the store and
/// no other input can be applied between two members. Twenty due
/// expiries on an empty lifecycle: one set of twelve (the places left
/// for ends), whose twelve steps follow each other in the trace, the
/// dispatch after the last.
#[test]
fn a_planned_set_is_stepped_whole_then_dispatched_once() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, "due", 20);
        queue_expiries(runtime, &clock, 20);
        runtime.lifecycle_plans.clear();
        runtime.selection_trace = Some(Vec::new());
        runtime.drain_inputs().unwrap();
        let trace = runtime.selection_trace.take().unwrap_or_default();
        let members = last_admitted(runtime);
        assert_eq!(expiries(&members), 12, "{members:?}");
        assert_eq!(runtime.owner.lifecycle_count(), 12);
        let steps: Vec<&String> = trace
            .iter()
            .filter(|line| !line.starts_with("state"))
            .collect();
        let first = steps
            .iter()
            .position(|line| line.contains("ExpireSession"))
            .expect("an expiry was stepped");
        assert!(
            steps[first..first + 12]
                .iter()
                .all(|line| line.contains("ExpireSession") && line.contains("Applied")),
            "the set's steps are not consecutive: {steps:#?}"
        );
        let dispatches: Vec<usize> = steps
            .iter()
            .enumerate()
            .filter(|(_, line)| line.starts_with("dispatch"))
            .map(|(at, _)| at)
            .collect();
        assert!(
            dispatches.iter().all(|at| *at < first || *at >= first + 12),
            "a dispatch between two members: {steps:#?}"
        );
        group(runtime);
        until(runtime, |r| {
            r.lifecycle.is_empty() && r.lifecycle_inflight.is_empty()
        });
    });
}

/// Property: with 16 places, 12 of them for operations other than opens,
/// a set formed while 40 expiries and 6 fresh opens wait takes 12
/// expiries and 4 opens when the background leads, and the interactive
/// class leads the next set, the background owed the one after (at
/// the runtime's sizes).
#[test]
fn a_set_takes_twelve_ends_and_four_opens_at_the_runtime_sizes() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, "due", 40);
        queue_expiries(runtime, &clock, 40);
        // The background leads the next set.
        runtime.lifecycle.turn.bg_next = true;
        runtime.hold_effects = true;
        let mut sockets = Vec::new();
        for n in 0..6 {
            let (generation, socket) = peer(runtime);
            runtime
                .connect(generation, quiet_connect(format!("fresh-{n}").as_bytes()))
                .unwrap();
            sockets.push(socket);
        }
        let deadline = Instant::now() + PATIENCE;
        while runtime.will_connects.values().any(|w| w.awaiting) {
            runtime.writer_results().unwrap();
            assert!(Instant::now() < deadline, "a Will check did not come");
            thread::sleep(Duration::from_millis(1));
        }
        runtime.lifecycle_plans.clear();
        runtime.drain_inputs().unwrap();
        let members = last_admitted(runtime);
        assert_eq!(members.len(), 16, "{members:?}");
        assert_eq!(expiries(&members), 12, "{members:?}");
        assert!(runtime.lifecycle.turn.cohort_bg, "the background leads");
        assert_eq!(runtime.owner.lifecycle_count(), 16);
        runtime.hold_effects = false;
        group(runtime);
        // The empty lifecycle: the interactive class leads (the two opens
        // left), the expiries owed the next set.
        let members = last_admitted(runtime);
        assert!(!runtime.lifecycle.turn.cohort_bg, "{members:?}");
        until(runtime, |r| {
            r.lifecycle.is_empty() && r.lifecycle_inflight.is_empty()
        });
    });
}

/// Property: room below the size of a set (here the Persist permits the
/// writer has free) admits what fits and holds nothing back for the
/// rest, which is admitted once room returns. Six due expiries,
/// room for two.
#[test]
fn room_below_the_set_size_admits_what_fits() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, "due", 6);
        queue_expiries(runtime, &clock, 6);
        let taken: Vec<_> = (0..14)
            .map(|_| {
                runtime
                    .reply_pools
                    .take(crate::writer::permits::Pool::Persist, None)
                    .expect("a Persist permit")
            })
            .collect();
        assert_eq!(runtime.persist_room(None).free, 2);
        runtime.lifecycle_plans.clear();
        runtime.drain_inputs().unwrap();
        assert_eq!(last_admitted(runtime).len(), 2);
        assert_eq!(runtime.owner.lifecycle_count(), 2);
        drop(taken);
        group(runtime);
        until(runtime, |r| {
            r.lifecycle.is_empty() && r.lifecycle_inflight.is_empty()
        });
    });
}

/// Property: a member the owner refuses goes back to its key with the
/// members behind it, the set stops, and no plan is made again until an
/// answer of the store or a dispatch (the refusal latch): the
/// drain does not spin on it. The test refuses every expiry for want of
/// result slots, then lets them go.
#[test]
fn a_refused_member_latches_the_choice_until_an_answer_or_a_dispatch() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, "due", 3);
        queue_expiries(runtime, &clock, 3);
        runtime.force_result_slots = Some(|input| matches!(input, Input::ExpireSession { .. }));
        runtime.lifecycle_plans.clear();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.lifecycle_plans.len(),
            1,
            "planned again while latched"
        );
        assert!(runtime.lifecycle.latched());
        assert_eq!(runtime.lifecycle.expiries_waiting(), 3, "a member was lost");
        assert_eq!(runtime.owner.lifecycle_count(), 0);
        // Nothing changes: no plan, and the pass waits.
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.lifecycle_plans.len(), 1);
        assert_eq!(runtime.lifecycle_untried(), 0);
        runtime.force_result_slots = None;
        runtime.lifecycle.clear_latch();
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 3);
        group(runtime);
        until(runtime, |r| {
            r.lifecycle.is_empty() && r.lifecycle_inflight.is_empty()
        });
    });
}

/// Property: an ordinary PUBLISH with nothing waiting in the lifecycle
/// queue gains no check of it: no plan, no signature, no walk. A hundred
/// QoS 1 publications.
#[test]
fn a_publication_with_nothing_waiting_costs_no_lifecycle_choice() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, quiet_connect(b"publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publishing).0, 0x20);
        runtime.lifecycle_plans.clear();
        runtime.lifecycle.walked = (0, 0);
        for n in 1..=100u16 {
            runtime.packet(publisher, 0x32, publish_body(n)).unwrap();
            runtime.drain_inputs().unwrap();
            group(runtime);
        }
        assert!(runtime.lifecycle.is_empty());
        assert!(runtime.lifecycle_plans.is_empty(), "a plan was made");
        assert_eq!(runtime.lifecycle.walked, (0, 0));
    });
}

/// Property: with 4 096 operations waiting, a decision inspects at most
/// a bound of 33 entries (for 16 live flights, 16 fenced ends
/// and the one admitted or held) besides the members its set admits.
/// Six expiries are live; one more expiry of each of their sessions
/// waits ahead (each skipped while they are live), behind them 4 096
/// expiries of sessions no longer held (each admitted, found to have
/// nothing to expire). Measured over every decision until the queue is
/// empty, the first while the six are live.
#[test]
fn a_decision_walks_a_bounded_number_of_waiting_operations() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, "due", 6);
        queue_expiries(runtime, &clock, 6);
        runtime.hold_effects = true;
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 6);
        let mut live = Vec::new();
        runtime.owner.copy_lifecycle_ops(&mut live);
        let conflicting: Vec<Input> = live
            .iter()
            .filter_map(|op| match runtime.owner.lifecycle_action_of(*op) {
                Some(SessionAction::Expire {
                    guard,
                    detached,
                    now,
                }) => Some(Input::ExpireSession {
                    guard: *guard,
                    detached: *detached,
                    now: now + 1,
                }),
                _ => None,
            })
            .collect();
        assert_eq!(conflicting.len(), 6);
        let Input::ExpireSession {
            guard: template_guard,
            detached: template_detached,
            now: template_now,
        } = &conflicting[0]
        else {
            unreachable!("an expiry")
        };
        let (guard, detached, now) = (*template_guard, *template_detached, *template_now);
        for input in conflicting {
            runtime.queue_expiry(input);
        }
        for n in 0..4_096u64 {
            runtime.queue_expiry(Input::ExpireSession {
                guard: SessionGuard {
                    session: SessionId::new(1_000_000 + n),
                    ..guard
                },
                detached,
                now,
            });
        }
        // A decision while the six are live: it skips their six expiries
        // and admits six others beside them (the places for ends).
        runtime.lifecycle.walked = (0, 0);
        runtime.drain_inputs().unwrap();
        let first = runtime.lifecycle.walked.1;
        // Six admitted beside them (sessions no longer held: no flight).
        assert_eq!(expiries(&last_admitted(runtime)), 6, "walked {first}");
        assert_eq!(first, 12, "the six skipped and the six admitted");
        runtime.hold_effects = false;
        let mut most = first;
        let mut groups = 0;
        while !runtime.lifecycle.is_empty() || runtime.owner.lifecycle_count() != 0 {
            runtime.lifecycle.walked = (0, 0);
            runtime.drain_inputs().unwrap();
            most = most.max(runtime.lifecycle.walked.1);
            groups += 1;
            group(runtime);
            assert!(groups < 2_000, "the expiries were not drained");
        }
        println!(
            "4 102 expiries: {groups} groups, entries inspected by the decision beside the live six: {first}, most by one decision: {most}"
        );
        assert!(most <= 33 + 12, "a decision inspected {most} entries");
    });
}
