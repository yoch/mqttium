//! The lifecycle choice wired into the runtime (ADR 0069, `plan`): what
//! the exhaustive exploration of the pure function leaves to the runtime.
//! Every test of the runtime library also runs the check of each decision
//! (`LifecycleQueue::check_decision`), of the kept bits at every step
//! (`check_lifecycle_bits`) and of the queue at every drain's end
//! (`check_lifecycle_idle`).
use super::*;
use crate::session_time::testing::FakeClock;

/// The places of the lifecycle, and those that only opens take.
const PLACES: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
const OPENS: usize = mqttiumd_core::owner::LIFECYCLE_OPEN_RESERVE;
const ENDS: usize = PLACES - OPENS;

fn sample(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: [71; 32],
        tick,
        civil: 0,
    }
}

/// A CONNECT without Keep Alive: a slow run does not close the clients
/// that never ping.
fn quiet_connect(client: &[u8]) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.keep_alive = 0;
    connect
}

/// `quiet_connect`, answered.
fn quietly_connected(
    runtime: &mut Runtime<'_>,
    client: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut stream) = peer(runtime);
    runtime.connect(generation, quiet_connect(client)).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut stream).0, 0x20);
    (generation, stream)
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
        detach(runtime, generation);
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
        .test_controls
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
/// no other input can be applied between two members. More due
/// expiries than places for ends, on an empty lifecycle: one set that takes
/// these places, whose steps follow each other in the trace, the
/// dispatch after the last.
#[test]
fn a_planned_set_is_stepped_whole_then_dispatched_once() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, "due", ENDS + 8);
        queue_expiries(runtime, &clock, ENDS + 8);
        runtime.test_controls.lifecycle_plans.clear();
        runtime.test_controls.selection_trace = Some(Vec::new());
        runtime.drain_inputs().unwrap();
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        let members = last_admitted(runtime);
        assert_eq!(expiries(&members), ENDS, "{members:?}");
        assert_eq!(runtime.owner.lifecycle_count(), ENDS);
        let first = trace
            .iter()
            .position(|line| line.contains("ExpireSession"))
            .expect("an expiry was stepped");
        assert!(
            trace[first..first + ENDS]
                .iter()
                .all(|line| line.contains("ExpireSession") && line.contains("Applied")),
            "the set's steps are not consecutive: {trace:#?}"
        );
        let dispatches: Vec<usize> = trace
            .iter()
            .enumerate()
            .filter(|(_, line)| line.starts_with("dispatch"))
            .map(|(at, _)| at)
            .collect();
        assert!(
            dispatches
                .iter()
                .all(|at| *at < first || *at >= first + ENDS),
            "a dispatch between two members: {trace:#?}"
        );
        group(runtime);
        until(runtime, |r| {
            r.lifecycle.is_empty() && r.lifecycle_inflight.is_empty()
        });
    });
}

/// Property: with 32 places, 24 of them for operations other than opens,
/// a set formed while 40 expiries and 10 fresh opens wait takes 24
/// expiries and 8 opens when the background leads, and the interactive
/// class leads the next set, the background owed the one after (at
/// the runtime's sizes).
#[test]
fn a_set_takes_twenty_four_ends_and_eight_opens_at_the_runtime_sizes() {
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, _| {
        detached_expiring(runtime, "due", 40);
        queue_expiries(runtime, &clock, 40);
        // The background leads the next set.
        runtime.lifecycle.turn.bg_next = true;
        runtime.test_controls.hold_effects = true;
        let mut sockets = Vec::new();
        for n in 0..OPENS + 2 {
            let (generation, socket) = peer(runtime);
            runtime
                .connect(generation, quiet_connect(format!("fresh-{n}").as_bytes()))
                .unwrap();
            sockets.push(socket);
        }
        will_checks_read(runtime);
        runtime.test_controls.lifecycle_plans.clear();
        runtime.drain_inputs().unwrap();
        let members = last_admitted(runtime);
        assert_eq!(members.len(), PLACES, "{members:?}");
        assert_eq!(expiries(&members), ENDS, "{members:?}");
        assert!(runtime.lifecycle.turn.cohort_bg, "the background leads");
        assert_eq!(runtime.owner.lifecycle_count(), PLACES);
        runtime.test_controls.hold_effects = false;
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
        let taken: Vec<_> = (0..PLACES - 2)
            .map(|_| {
                runtime
                    .reply_pools
                    .take(crate::writer::permits::Pool::Persist, None)
                    .expect("a Persist permit")
            })
            .collect();
        assert_eq!(runtime.persist_room(None).free, 2);
        runtime.test_controls.lifecycle_plans.clear();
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

/// QoS 1 publications, then clients that come and go, take every receipt
/// that a session open may take, while the test holds the collections back:
/// ends still find a receipt, opens and publications find none. `leaving`
/// connections to end, and the publisher.
fn no_receipt_for_an_open(
    runtime: &mut Runtime<'_>,
    leaving: usize,
) -> (Vec<(ConnectionGeneration, TcpStream)>, TcpStream) {
    let used = |r: &Runtime<'_>| r.owner.receipt_status().expect("receipts are kept").1;
    // Receipts are kept from the store's first operation or not at all.
    runtime.queue(Input::MaintainReceipts).unwrap();
    until(runtime, |r| r.owner.collection_ready());
    runtime.test_controls.hold_receipts_collected = true;
    let connections: Vec<_> = (0..leaving)
        .map(|n| quietly_connected(runtime, format!("leaving-{n}").as_bytes()))
        .collect();
    let (publisher, client) = quietly_connected(runtime, b"receipts");
    let mut id = 0;
    // The opens so far are of the part kept for them.
    let published = mqttiumd_contract::receipts::RECEIPT_DATA_WINDOW
        - mqttiumd_contract::receipts::RECEIPT_OPEN_PART
        + leaving
        + 1;
    while used(runtime) < published {
        let before = used(runtime);
        id += 1;
        runtime.packet(publisher, 0x33, publish_body(id)).unwrap();
        // One at a time: a client may have only so many unanswered.
        let deadline = Instant::now() + PATIENCE;
        while used(runtime) == before || !runtime.inflight.is_empty() {
            assert!(
                Instant::now() < deadline,
                "publication {id} took no receipt"
            );
            pump(runtime);
        }
    }
    until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
    while runtime.owner.lifecycle_room().open_receipts > 0 {
        let sessions = runtime.owner.session_status().bindings;
        let (passing, _client) = quietly_connected(runtime, b"passing");
        runtime.close(passing, "test_lost").unwrap();
        until(runtime, |r| {
            r.owner.session_status().bindings == sessions && r.lifecycle_inflight.is_empty()
        });
    }
    (connections, client)
}

/// Property: a PUBLISH that waits for a receipt is tried again when a
/// collection brings receipts back, not after every answer of the store.
/// Eight ends are answered while no receipt is left for a publication.
#[test]
fn a_publication_that_waits_for_a_receipt_is_tried_when_one_comes_back() {
    let mode = crate::stored_memory::StorageMode::Volatile {
        snapshot_interval: None,
    };
    super::settled_wait::with_settling_store(Limits::BOUNDED, mode, |runtime, _| {
        let (mut connections, _publisher) = no_receipt_for_an_open(runtime, 9);
        let (waiting, mut client) = connections.pop().expect("nine");
        runtime.packet(waiting, 0x33, publish_body(1)).unwrap();
        until(runtime, |r| r.deferred_inputs.len() == 1);
        DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(0));
        for (leaving, _left) in &connections {
            let sessions = runtime.owner.session_status().bindings;
            runtime.close(*leaving, "test_lost").unwrap();
            until(runtime, |r| {
                r.owner.session_status().bindings == sessions - 1 && r.lifecycle_inflight.is_empty()
            });
        }
        assert_eq!(runtime.deferred_inputs.len(), 1, "the PUBLISH still waits");
        runtime.test_controls.hold_receipts_collected = false;
        for held in std::mem::take(&mut runtime.test_controls.held_results) {
            runtime.queue(held).unwrap();
        }
        until(runtime, |r| r.deferred_inputs.is_empty());
        assert_eq!(DEFERRED_RETRIES_REFUSED.with(std::cell::Cell::get), 0);
        assert_eq!(served_frame(runtime, &mut client).0, 0x40, "PUBACK");
    });
}

/// Property: the choice never offers the owner an open that it will refuse
/// for want of a receipt. Twelve CONNECTs while the publications hold every
/// receipt an open may take: none is tried, an end goes past them, and once
/// the receipts come back no more sets are admitted than there are
/// operations, each of which was therefore tried once.
#[test]
fn opens_wait_for_a_receipt_without_being_tried_while_an_end_goes() {
    let mode = crate::stored_memory::StorageMode::Volatile {
        snapshot_interval: None,
    };
    super::settled_wait::with_settling_store(Limits::BOUNDED, mode, |runtime, _| {
        let (mut leaving, _publisher) = no_receipt_for_an_open(runtime, 1);
        let (leaving, _left) = leaving.pop().expect("one");
        runtime.test_controls.lifecycle_plans.clear();
        let mut clients: Vec<TcpStream> = (0..12)
            .map(|n| {
                let (generation, client) = peer(runtime);
                runtime
                    .connect(generation, quiet_connect(format!("wave-{n}").as_bytes()))
                    .unwrap();
                client
            })
            .collect();
        for _ in 0..20 {
            pump(runtime);
        }
        assert_eq!(runtime.session_requests.len(), 12, "every open waits");
        let sessions = runtime.owner.session_status().bindings;
        runtime.close(leaving, "test_lost").unwrap();
        until(runtime, |r| {
            r.owner.session_status().bindings == sessions - 1 && r.lifecycle_inflight.is_empty()
        });
        assert_eq!(runtime.session_requests.len(), 12, "every open still waits");
        let opened = |plans: &[lifecycle_queue::waiting::Decision]| {
            plans
                .iter()
                .filter_map(|decision| match decision {
                    lifecycle_queue::waiting::Decision::Admit(members) => Some(members),
                    _ => None,
                })
                .flatten()
                .filter(|place| matches!(place, lifecycle_queue::waiting::Place::Open(_)))
                .count()
        };
        assert_eq!(
            opened(&runtime.test_controls.lifecycle_plans),
            0,
            "an open was tried"
        );
        runtime.test_controls.hold_receipts_collected = false;
        for held in std::mem::take(&mut runtime.test_controls.held_results) {
            runtime.queue(held).unwrap();
        }
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(
            opened(&runtime.test_controls.lifecycle_plans),
            12,
            "an open was tried more than once"
        );
        for client in &mut clients {
            assert_eq!(read_frame(client).0, 0x20, "CONNACK");
        }
    });
}

/// Property: deliveries that never stop do not keep a client out. A
/// subscriber has more stored for it than the receipt window holds: its
/// acknowledgements take every receipt that a delivery may take, and no
/// collection gives one back. A client that connects then is served.
#[test]
fn a_client_connects_while_the_deliveries_hold_every_receipt() {
    let mode = crate::stored_memory::StorageMode::Volatile {
        snapshot_interval: None,
    };
    super::settled_wait::with_settling_store(Limits::BOUNDED, mode, |runtime, _| {
        let used = |r: &Runtime<'_>| r.owner.receipt_status().expect("receipts are kept").1;
        // Sends one packet; whether it took a receipt.
        let took = |r: &mut Runtime<'_>, from, first, body| {
            let before = used(r);
            r.packet(from, first, body).unwrap();
            for _ in 0..200 {
                pump(r);
                if used(r) != before && r.inflight.is_empty() && r.inputs.is_empty() {
                    return true;
                }
            }
            false
        };
        runtime.queue(Input::MaintainReceipts).unwrap();
        until(runtime, |r| r.owner.collection_ready());
        runtime.test_controls.hold_receipts_collected = true;
        let connect = |r: &mut Runtime<'_>, name: &[u8]| {
            let (generation, client) = peer(r);
            r.connect(generation, quiet_connect(name)).unwrap();
            (generation, client)
        };
        let (subscriber, mut deliveries) = connect(runtime, b"subscriber");
        let (publisher, _answers) = connect(runtime, b"publisher");
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut deliveries).0, 0x20, "CONNACK");
        let subscribe = vec![0, 1, 0, 0, 1, b't', 1];
        assert!(took(runtime, subscriber, 0x82, subscribe));
        assert_eq!(read_frame(&mut deliveries).0, 0x90, "SUBACK");
        let mut id = 1;
        while took(runtime, publisher, 0x32, publish_body(id)) {
            id += 1;
        }
        loop {
            let (first, body) = read_frame(&mut deliveries);
            assert_eq!(first, 0x32, "PUBLISH");
            if !took(runtime, subscriber, 0x40, body[3..5].to_vec()) {
                break;
            }
        }
        let held = used(runtime);
        let (_, mut late) = connect(runtime, b"late");
        for _ in 0..200 {
            pump(runtime);
        }
        assert!(
            runtime.session_requests.is_empty(),
            "the deliveries hold {held} receipts and the client waits"
        );
        assert_eq!(read_frame(&mut late).0, 0x20, "CONNACK");
    });
}

/// Property: an ordinary PUBLISH with nothing waiting in the lifecycle
/// queue and nothing live gains no work of it: no plan, no signature, no
/// walk, and no call into the queue's work (a member taken or applied, a
/// transition watched, the untried count): one test of the quiet
/// lifecycle per step outside the data plane, per pop and per pass. A
/// hundred QoS 1 publications and their store answers.
#[test]
fn a_publication_with_nothing_waiting_costs_no_lifecycle_choice() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut publishing) = peer(runtime);
        runtime
            .connect(publisher, quiet_connect(b"publisher"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut publishing).0, 0x20);
        // One publication first: the step outside the data plane that
        // follows the CONNECT's commit finds no live flight and leaves the
        // lifecycle quiet.
        runtime.packet(publisher, 0x33, publish_body(1000)).unwrap();
        runtime.drain_inputs().unwrap();
        group(runtime);
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        runtime.test_controls.lifecycle_plans.clear();
        runtime.lifecycle.walked = (0, 0);
        runtime.lifecycle.calls.set(0);
        // Each publication waits for its PUBACK, as a client within its
        // Receive Maximum: handed on faster than the window the broker
        // grants is released (a PUBACK released once its write is seen),
        // one would find the window full and be deferred.
        for n in 1..=100u16 {
            runtime.packet(publisher, 0x33, publish_body(n)).unwrap();
            runtime.drain_inputs().unwrap();
            group(runtime);
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        }
        assert!(runtime.lifecycle.is_empty());
        assert!(
            runtime.test_controls.lifecycle_plans.is_empty(),
            "a plan was made"
        );
        assert_eq!(runtime.lifecycle.walked, (0, 0));
        // No call into the lifecycle's work: no member taken or applied,
        // no transition watched, no untried count summed.
        assert_eq!(
            runtime.lifecycle.calls.get(),
            0,
            "calls into the lifecycle's work over 100 publications and their answers"
        );
    });
}

/// Property: with 4 096 operations waiting, a decision inspects at most
/// a bound of 65 entries (for 32 live flights, 32 fenced ends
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
        runtime.test_controls.hold_effects = true;
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 6);
        let live: Vec<_> = runtime.owner.lifecycle_ops().collect();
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
        // and admits others beside them, in the places left for ends.
        runtime.lifecycle.walked = (0, 0);
        runtime.drain_inputs().unwrap();
        let first = runtime.lifecycle.walked.1;
        // Admitted beside them (sessions no longer held: no flight).
        let admitted = expiries(&last_admitted(runtime));
        assert_eq!(admitted, ENDS - 6, "walked {first}");
        assert_eq!(first, 6 + admitted, "the six skipped and those admitted");
        runtime.test_controls.hold_effects = false;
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
        assert!(most <= 65 + ENDS, "a decision inspected {most} entries");
    });
}

/// Nothing of the lifecycle in flight or waiting, every answer applied.
fn lifecycle_settled(r: &Runtime<'_>) -> bool {
    r.session_requests.is_empty()
        && r.will_connects.is_empty()
        && r.lifecycle_inflight.is_empty()
        && !r.owner.session_status().lifecycle_pending
        && r.lifecycle.is_empty()
        && r.closing_facts() == 0
        && r.owner.outbox_is_empty()
}

/// Every Will check of a waiting CONNECT answered.
fn will_checks_read(runtime: &mut Runtime<'_>) {
    settings_applied(runtime);
    let deadline = Instant::now() + PATIENCE;
    while runtime.will_connects.values().any(|w| w.is_asked()) {
        runtime.writer_results().unwrap();
        assert!(Instant::now() < deadline, "a Will check did not come");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The store full: `Capacities::DEFAULT.sessions()` sessions named `full-n`, of
/// no expiry, each detached by a DISCONNECT (nothing is ever due), opened
/// sixteen at a time.
fn full_of_detached(runtime: &mut Runtime<'_>) {
    let capacity = Capacities::DEFAULT.sessions();
    let mut filled = 0usize;
    while filled < capacity {
        let wave = (capacity - filled).min(16);
        let mut clients = Vec::with_capacity(wave);
        for _ in 0..wave {
            let (generation, socket) = peer(runtime);
            runtime
                .connect(
                    generation,
                    quiet_connect(format!("full-{filled}").as_bytes()),
                )
                .unwrap();
            clients.push((generation, socket));
            filled += 1;
        }
        until_within(runtime, PATIENCE, lifecycle_settled);
        for (generation, socket) in &mut clients {
            let (first, body) = served_frame(runtime, socket);
            assert_eq!((first, &body[..2]), (0x20, &[0, 0][..]));
            runtime.packet(*generation, 0xe0, vec![]).unwrap();
        }
        until_within(runtime, PATIENCE, |r| {
            lifecycle_settled(r) && clients.iter().all(|(g, _)| !r.peers.contains_key(g))
        });
    }
    assert_eq!(runtime.sessions.len(), capacity, "the store is not full");
    assert_eq!(runtime.lifecycle.expiries_waiting(), 0, "something is due");
}

/// Property (ADR 0030, the fresh CONNECT on a full store, on an idle
/// lifecycle): with every session place held, nothing due and nothing
/// live or waiting in the lifecycle, a fresh CONNECT is admitted by the
/// first decision, alone, and refused at once by the store with CONNACK
/// 0x97 (Quota exceeded); no session is created.
#[test]
fn a_fresh_connect_on_a_full_store_with_an_idle_lifecycle_is_refused_at_once_with_quota_exceeded() {
    let capacity = Capacities::DEFAULT.sessions();
    with_runtime_sessions(
        128,
        u32::try_from(capacity).unwrap(),
        TestWriter::Log,
        Hooks::default(),
        |runtime, _| {
            full_of_detached(runtime);
            assert_eq!(
                runtime.owner.lifecycle_count(),
                0,
                "the lifecycle is not idle"
            );
            assert!(runtime.lifecycle.is_empty(), "the lifecycle is not idle");
            runtime.test_controls.lifecycle_plans.clear();
            let (fresh, mut socket) = peer(runtime);
            runtime.connect(fresh, quiet_connect(b"fresh")).unwrap();
            will_checks_read(runtime);
            runtime.drain_inputs().unwrap();
            let decisions = runtime.test_controls.lifecycle_plans.clone();
            assert!(
                matches!(
                    decisions.first(),
                    Some(lifecycle_queue::waiting::Decision::Admit(members))
                        if matches!(members[..], [lifecycle_queue::waiting::Place::Open(_)])
                ),
                "the first decision does not admit the fresh open alone: {decisions:?}"
            );
            until(runtime, lifecycle_settled);
            let (first, body) = served_frame(runtime, &mut socket);
            assert_eq!(
                (first, &body[..2]),
                (0x20, &[0, 0x97][..]),
                "the fresh open on a full store is not refused for quota"
            );
            assert!(
                runtime
                    .test_controls
                    .lifecycle_plans
                    .iter()
                    .all(|d| *d != lifecycle_queue::waiting::Decision::Hold),
                "the fresh open was held: {:?}",
                runtime.test_controls.lifecycle_plans
            );
            assert_eq!(runtime.sessions.len(), capacity);
        },
    );
}

/// Property (ADR 0030 with ADR 0069 §3, the fresh CONNECT on a full store
/// beside live operations of other clients): two resumes of detached
/// sessions are live (their effects held); a fresh CONNECT arrives, the
/// oldest eligible operation of the interactive class, which leads: it
/// needs an empty lifecycle, so the choice holds and admits nothing beside
/// the live two, not even the resume of a third detached session arriving
/// behind it, which could join them. Once the two commit and the
/// lifecycle drains, the fresh open is the first member of the next set,
/// admitted onto the empty lifecycle; the resume behind it, which needs
/// no empty lifecycle, joins that set (as beside any fresh open at
/// capacity). The store refuses the fresh open with 0x97 and commits the
/// three resumes with Session Present; the store stays full.
#[test]
fn a_fresh_connect_on_a_full_store_holds_the_choice_until_the_live_operations_drain() {
    use lifecycle_queue::waiting::{Decision, Place};
    let capacity = Capacities::DEFAULT.sessions();
    with_runtime_sessions(
        128,
        u32::try_from(capacity).unwrap(),
        TestWriter::Log,
        Hooks::default(),
        |runtime, _| {
            full_of_detached(runtime);
            runtime.test_controls.hold_effects = true;
            let mut resumed = Vec::new();
            for client in ["full-0", "full-1"] {
                let (generation, socket) = peer(runtime);
                runtime
                    .connect(generation, quiet_connect(client.as_bytes()))
                    .unwrap();
                resumed.push(socket);
            }
            will_checks_read(runtime);
            runtime.drain_inputs().unwrap();
            assert_eq!(
                runtime.owner.lifecycle_count(),
                2,
                "the two resumes are not live"
            );

            runtime.test_controls.lifecycle_plans.clear();
            let (fresh, mut fresh_socket) = peer(runtime);
            runtime.connect(fresh, quiet_connect(b"fresh")).unwrap();
            will_checks_read(runtime);
            runtime.drain_inputs().unwrap();
            assert_eq!(
                runtime.test_controls.lifecycle_plans.last(),
                Some(&Decision::Hold),
                "the fresh open beside live flights does not hold the choice"
            );
            assert_eq!(runtime.owner.lifecycle_count(), 2);

            // A later arrival that could join the live two.
            let (behind, mut behind_socket) = peer(runtime);
            runtime.connect(behind, quiet_connect(b"full-2")).unwrap();
            will_checks_read(runtime);
            runtime.drain_inputs().unwrap();
            assert_eq!(
                runtime.owner.lifecycle_count(),
                2,
                "an operation behind the fresh open was started beside the live ones: {:?}",
                runtime.test_controls.lifecycle_plans
            );
            assert!(
                runtime
                    .test_controls
                    .lifecycle_plans
                    .iter()
                    .all(|d| !matches!(d, Decision::Admit(_))),
                "something was admitted beside the live ones: {:?}",
                runtime.test_controls.lifecycle_plans
            );

            // The live two commit; the lifecycle drains and the next set
            // starts with the fresh open.
            runtime.test_controls.hold_effects = false;
            group(runtime);
            let members = last_admitted(runtime);
            match members[..] {
                [Place::Open(first), Place::Open(second)] => assert!(
                    first < second,
                    "the fresh open is not the first of its set: {members:?}"
                ),
                _ => panic!("the set after the drain: {members:?}"),
            }
            until(runtime, lifecycle_settled);
            for socket in &mut resumed {
                let (first, body) = served_frame(runtime, socket);
                assert_eq!((first, &body[..2]), (0x20, &[1, 0][..]));
            }
            let (first, body) = served_frame(runtime, &mut fresh_socket);
            assert_eq!(
                (first, &body[..2]),
                (0x20, &[0, 0x97][..]),
                "the fresh open on a full store is not refused for quota"
            );
            let (first, body) = served_frame(runtime, &mut behind_socket);
            assert_eq!((first, &body[..2]), (0x20, &[1, 0][..]));
            assert_eq!(runtime.sessions.len(), capacity);
        },
    );
}
