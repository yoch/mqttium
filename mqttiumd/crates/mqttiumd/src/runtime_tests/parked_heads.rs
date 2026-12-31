//! Inputs the core refuses for a resource (`Runtime::drain_inputs`).
//!
//! A refused input must neither burn the selections of the inputs that
//! may release it, nor lose its place relative to the later inputs it
//! orders, nor wait for a release that no event announces.
use super::settled_wait::{
    connected, passes_until_gone, passes_until_wait, quiesce, unmatched_publication,
    with_settling_runtime, with_settling_store,
};
use super::*;
use mqttiumd_contract::packet::Qos2Ack;

fn session_of(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> SessionId {
    runtime
        .owner
        .connections()
        .find_map(|(session, connection)| (connection == generation).then_some(session))
        .expect("the connection's session")
}

/// 32 768 observed PUBRECs that the core refuses for want of a receipt
/// slot (as a full receipt window does while its oldest result is
/// outstanding), ahead of one ordinary input, at the allowance of 4 096
/// connections, whose pass is capped at 32 768 selections. With no new
/// traffic and no clock advance, the ordinary input, which in the product
/// is the result that releases the window, is stepped within two passes:
/// the refused acknowledgements do not take every selection of each pass.
#[test]
fn sustained_refused_acknowledgements_leave_the_ordinary_input_a_bounded_delay() {
    const ACKS: usize = 32_768;
    let limits = Limits::new(4_096);
    assert_eq!(limits.drain_steps, ACKS);
    with_settling_runtime(limits, |runtime, _| {
        let (subscriber, _socket) = connected(runtime, b"acks-refused", SessionExpiry::Never);
        let (other, _other_socket) = connected(runtime, b"acks-other", SessionExpiry::Never);
        quiesce(runtime);
        let connection = ConnectionKey {
            session: session_of(runtime, subscriber),
            generation: subscriber,
        };
        runtime.test_controls.force_pubrec_capacity =
            Some((subscriber, None, Resource::ReceiptSlots));
        for n in 0..ACKS {
            let id = u16::try_from(n % 65_535 + 1).unwrap();
            runtime
                .queue(Input::ObservedQos2Ack {
                    connection,
                    kind: Qos2Ack::Pubrec,
                    packet_id: OutboundPacketId::new(id).unwrap(),
                    reason: 0,
                    target: None,
                })
                .unwrap();
        }
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        let mut served = None;
        for pass in 1..=4 {
            runtime.turn_at(Instant::now()).unwrap();
            if runtime.inputs.is_empty() {
                served = Some(pass);
                break;
            }
        }
        let report: String = runtime.rest_report().chars().take(2_000).collect();
        runtime.test_controls.force_pubrec_capacity = None;
        runtime.ack_inputs.clear();
        assert!(
            served.is_some_and(|pass| pass <= 2),
            "the ordinary input was stepped after {served:?} passes: {report}"
        );
    });
}

/// The identifier of a PUBLISH the subscriber read.
fn publish_id(kind: u8, body: &[u8]) -> u16 {
    assert_eq!(kind & 0xf0, 0x30, "a PUBLISH expected, got {kind:#x}");
    // Topic `t` (three bytes), then the packet identifier.
    u16::from_be_bytes([body[3], body[4]])
}

/// One QoS 2 publication of `publisher` to `t`, its exchange completed.
fn publish_qos2(
    runtime: &mut Runtime<'_>,
    publisher: ConnectionGeneration,
    socket: &mut TcpStream,
    id: u8,
    properties: &[u8],
) {
    let body = [&[0, 1, b't', 0, id][..], properties, &[id]].concat();
    runtime.packet(publisher, 0x34, body).unwrap();
    assert_eq!(served_frame(runtime, socket), (0x50, vec![0, id]));
    runtime.packet(publisher, 0x62, vec![0, id]).unwrap();
    assert_eq!(served_frame(runtime, socket).0, 0x70);
}

/// On one connection, PUBREC A is refused for a receipt slot, then PUBREC
/// B arrives. When the slot is released, the PUBRELs leave in the order of
/// the PUBRECs: A then B (MQTT-4.6.0-6 of 3.1.1, MQTT-4.6.0-5 of 5).
#[test]
fn a_refused_pubrec_keeps_its_rank_before_a_later_one() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (subscriber, mut client) = connected(runtime, b"pubrec-order", SessionExpiry::Never);
        let (publisher, mut publishing) =
            connected(runtime, b"pubrec-publisher", SessionExpiry::Never);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 2])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        // A PUBREC prepares the PUBREL at once, which takes a receipt slot.
        publish_qos2(runtime, publisher, &mut publishing, 1, &[0]);
        let (kind, body) = served_frame(runtime, &mut client);
        let a = publish_id(kind, &body);
        // B expires.
        publish_qos2(
            runtime,
            publisher,
            &mut publishing,
            2,
            &[5, 0x02, 0, 0, 0, 60],
        );
        let (kind, body) = served_frame(runtime, &mut client);
        let b = publish_id(kind, &body);
        runtime.test_controls.force_pubrec_capacity =
            Some((subscriber, OutboundPacketId::new(a), Resource::ReceiptSlots));
        runtime
            .packet(subscriber, 0x50, a.to_be_bytes().to_vec())
            .unwrap();
        runtime
            .packet(subscriber, 0x50, b.to_be_bytes().to_vec())
            .unwrap();
        for _ in 0..3 {
            runtime.turn_at(Instant::now()).unwrap();
        }
        runtime.test_controls.force_pubrec_capacity = None;
        runtime.release_for_test(Resource::ReceiptSlots);
        let mut released = Vec::new();
        while released.len() < 2 {
            let (kind, body) = served_frame(runtime, &mut client);
            assert_eq!(kind, 0x62, "a PUBREL expected, got {kind:#x} {body:?}");
            released.push(u16::from_be_bytes([body[0], body[1]]));
            runtime
                .packet(subscriber, 0x70, body[..2].to_vec())
                .unwrap();
        }
        assert_eq!(released, [a, b], "PUBREL in the order of the PUBRECs");
    });
}

/// An observed PUBREC of `generation`, its target unknown.
fn pubrec(runtime: &Runtime<'_>, generation: ConnectionGeneration, id: u16) -> Input {
    Input::ObservedQos2Ack {
        connection: ConnectionKey {
            session: session_of(runtime, generation),
            generation,
        },
        kind: Qos2Ack::Pubrec,
        packet_id: OutboundPacketId::new(id).unwrap(),
        reason: 0,
        target: None,
    }
}

/// The resource the parked head of the acknowledgement lane waits for.
fn ack_wait(runtime: &Runtime<'_>) -> Option<Resource> {
    runtime
        .ack_inputs
        .parked()
        .map(|(_, park)| park.need.resource)
}

/// Whether each selection of the acknowledgement after the first follows
/// an applied step, the release a parked head waits for when refused for
/// result slots: no acknowledgement is reconsidered without a release.
#[track_caller]
fn reconsidered_only_after_releases(trace: &[String]) -> usize {
    let mut released = true;
    let mut selections = 0;
    for line in trace.iter().filter(|line| line.starts_with("select ")) {
        if line.starts_with("select ObservedQos2Ack") {
            assert!(released, "reconsidered without a release: {trace:?}");
            released = false;
            selections += 1;
        } else if line.contains("-> Applied") {
            released = true;
        }
    }
    selections
}

/// Every coordinator input fits the work grant it is given: a refusal for
/// a larger grant is an invariant failure, reported with the input's
/// class, and the input enters no queue.
#[test]
fn a_refusal_for_a_larger_work_grant_fails_the_run() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"work-grant", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_pubrec_capacity = Some((generation, None, Resource::Work));
        let input = pubrec(runtime, generation, 1);
        runtime.queue(input).unwrap();
        let outcome = runtime.turn_at(Instant::now());
        runtime.test_controls.force_pubrec_capacity = None;
        let queued = runtime.ack_inputs.len();
        runtime.ack_inputs.clear();
        let failure = outcome.expect_err("a refused work grant fails the run");
        assert_eq!(failure.code, "core_work_grant_exceeded");
        assert_eq!(queued, 0, "the refused input was queued again");
    });
}

/// A parked head retried after its release and refused for another
/// reason waits for the new reason only: a second release of the first
/// resource does not make it eligible, and it is reconsidered only after
/// releases of the new one.
#[test]
fn a_second_refusal_reason_replaces_the_wait() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"two-reasons", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_pubrec_capacity =
            Some((generation, None, Resource::ReceiptSlots));
        let input = pubrec(runtime, generation, 1);
        runtime.queue(input).unwrap();
        passes_until_wait(runtime);
        let first = ack_wait(runtime);
        runtime.test_controls.force_pubrec_capacity =
            Some((generation, None, Resource::ResultSlots));
        runtime.release_for_test(Resource::ReceiptSlots);
        runtime.test_controls.selection_trace = Some(Vec::new());
        passes_until_wait(runtime);
        let second = ack_wait(runtime);
        runtime.release_for_test(Resource::ReceiptSlots);
        let eligible_after_old_reason = runtime.untried_inputs();
        passes_until_wait(runtime);
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        runtime.test_controls.force_pubrec_capacity = None;
        runtime.ack_inputs.clear();
        assert_eq!(first, Some(Resource::ReceiptSlots));
        assert_eq!(
            second,
            Some(Resource::ResultSlots),
            "the wait was not replaced"
        );
        assert_eq!(
            eligible_after_old_reason, 0,
            "a release of the old reason woke it"
        );
        let selections = reconsidered_only_after_releases(&trace);
        assert!(selections >= 1, "never reconsidered: {trace:?}");
    });
}

/// A release that comes after the refusal, in the same pass (a later
/// step applied before the pass ends), is not lost: the head is
/// reconsidered after it, once per release, and the passes then wait
/// instead of turning.
#[test]
fn a_release_after_the_refusal_in_the_same_pass_permits_one_reconsideration() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"same-pass", SessionExpiry::Never);
        let (other, _other_socket) = connected(runtime, b"same-pass-other", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_pubrec_capacity =
            Some((generation, None, Resource::ResultSlots));
        let input = pubrec(runtime, generation, 1);
        runtime.queue(input).unwrap();
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        runtime.test_controls.selection_trace = Some(Vec::new());
        let passes = passes_until_wait(runtime);
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        runtime.test_controls.force_pubrec_capacity = None;
        let parked = ack_wait(runtime);
        runtime.ack_inputs.clear();
        assert_eq!(parked, Some(Resource::ResultSlots));
        let selections = reconsidered_only_after_releases(&trace);
        let published = trace
            .iter()
            .position(|line| line.starts_with("select Packet") && line.contains("-> Applied"))
            .expect("the publication was applied");
        assert!(
            selections >= 2
                && trace[published..]
                    .iter()
                    .any(|line| line.starts_with("select ObservedQos2Ack")),
            "the release after the refusal was lost ({passes} passes): {trace:?}"
        );
    });
}

/// A connection closed while its acknowledgement is parked: the close
/// waits behind it without turning, and the release takes the
/// acknowledgement, then the close.
#[test]
fn a_close_behind_a_parked_acknowledgement_waits_for_its_release() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"retired-parked", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_pubrec_capacity =
            Some((generation, None, Resource::ReceiptSlots));
        let input = pubrec(runtime, generation, 1);
        runtime.queue(input).unwrap();
        passes_until_wait(runtime);
        runtime.close(generation, "test_lost").unwrap();
        let passes = passes_until_wait(runtime);
        assert!(
            !(runtime.closing_facts() == 0) && runtime.ack_inputs.len() == 1,
            "a wait after {passes} passes: the close or the acknowledgement left early: {}",
            runtime.rest_report()
        );
        runtime.test_controls.force_pubrec_capacity = None;
        runtime.release_for_test(Resource::ReceiptSlots);
        runtime.test_controls.selection_trace = Some(Vec::new());
        until(runtime, |r| {
            r.closing_facts() == 0 && r.ack_inputs.is_empty() && !r.peers.contains_key(&generation)
        });
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        let selected = |what: &str| {
            trace
                .iter()
                .position(|line| line.starts_with(&format!("select {what}")))
                .unwrap_or_else(|| panic!("{what} never selected: {trace:?}"))
        };
        assert!(
            selected("ObservedQos2Ack") < selected("ConnectionClosed"),
            "the close overtook the acknowledgement: {trace:?}"
        );
    });
}

/// An acknowledgement parked for an effect slot waits for an effect handed
/// on, as its wake says: a release of result slots (what any applied step
/// releases) does not make it eligible. A dispatch that hands an effect on
/// does, even when another effect took the slot in the meantime: a
/// PINGRESP enters the empty box and leaves it, the free count at the end
/// is the one of the refusal, and the head is reconsidered after it.
#[test]
fn an_effect_handed_on_releases_an_effect_slot_head_at_an_unchanged_free_count() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"effect-slot", SessionExpiry::Never);
        let (other, _other_socket) = connected(runtime, b"effect-other", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_pubrec_capacity =
            Some((generation, None, Resource::EffectSlots));
        let input = pubrec(runtime, generation, 1);
        runtime.queue(input).unwrap();
        passes_until_wait(runtime);
        let free = runtime.ack_inputs.parked().map(|(_, park)| park.free);
        runtime.release_for_test(Resource::ResultSlots);
        let eligible_after_results = runtime.untried_inputs();
        runtime.test_controls.selection_trace = Some(Vec::new());
        runtime.packet(other, 0xc0, Vec::new()).unwrap();
        passes_until_wait(runtime);
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        runtime.test_controls.force_pubrec_capacity = None;
        let free_after = runtime.owner.outbox().free_slots();
        runtime.ack_inputs.clear();
        assert_eq!(
            eligible_after_results, 0,
            "a release of result slots woke a head parked for an effect slot"
        );
        assert_eq!(free, Some(free_after), "the free count changed");
        let ping = trace
            .iter()
            .position(|line| line.starts_with("select Packet") && line.contains("-> Applied"))
            .expect("the PINGREQ was applied");
        assert!(
            trace[ping..]
                .iter()
                .any(|line| line.starts_with("select ObservedQos2Ack")),
            "the head was not reconsidered after the dispatch: {trace:?}"
        );
    });
}

/// A productive pass that leaves only a head whose release has not come,
/// its accepts drained, waits: the head is no work until its producer
/// signals. The release then wakes the coordinator, and the pass after it
/// takes the head.
#[test]
fn a_productive_pass_that_leaves_only_a_parked_head_waits_for_its_release() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (generation, _socket) = connected(runtime, b"parked-only", SessionExpiry::Never);
        let (other, _other_socket) = connected(runtime, b"parked-other", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_pubrec_capacity =
            Some((generation, None, Resource::ExchangeSlots));
        let input = pubrec(runtime, generation, 1);
        runtime.queue(input).unwrap();
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        let now = Instant::now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let productive = runtime.progress != before;
        let _ = runtime.wake.take();
        let end = runtime.after_pass(!productive, true, now);
        let parked = ack_wait(runtime);
        let report = runtime.rest_report();
        runtime.test_controls.force_pubrec_capacity = None;
        runtime.release_for_test(Resource::ExchangeSlots);
        let signalled = runtime.wake.take();
        let after_release = runtime.after_pass(true, true, now);
        runtime.ack_inputs.clear();
        assert!(productive, "the publication made no progress");
        assert_eq!(parked, Some(Resource::ExchangeSlots), "{report}");
        assert!(
            matches!(end, PassEnd::WaitFor(..) | PassEnd::WaitUntil(..)),
            "a pass after a productive one left only a parked head: {end:?}; {report}"
        );
        assert!(signalled, "the release did not wake the coordinator");
        assert!(
            matches!(after_release, PassEnd::Again(_)),
            "the released head is no work: {after_release:?}"
        );
    });
}

/// A Will page parked aside keeps the charge it had while queued: it is
/// counted among the writer's inputs, takes none of the ordinary room, and
/// shutdown waits for its disposition instead of completing over it.
#[test]
fn a_will_page_parked_aside_keeps_its_writer_charge_and_holds_shutdown() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        quiesce(runtime);
        let room = runtime.ordinary_room();
        let writers = runtime.inputs.of_writer();
        let page = Input::WillPage {
            effect: EffectId {
                epoch: RunEpoch::new(1),
                owner: LogicalOwnerId::new(0),
                sequence: mqttiumd_contract::ids::EffectSeq::new(u64::MAX),
            },
            items: BoundedVec::with_capacity(1).unwrap(),
            next: None,
            next_due: None,
        };
        // Waits for a grant no step makes: nothing releases it here.
        let park = runtime.park(mqttiumd_contract::capacity::CapacityNeed {
            resource: Resource::Work,
            amount: 1,
            wake: WakeCondition::TurnGranted,
        });
        runtime.inputs.park_aside(page, park);
        let room_parked = runtime.ordinary_room();
        let writers_parked = runtime.inputs.of_writer();
        let stopped = runtime.shutdown_within(Duration::from_millis(30));
        runtime.inputs.clear();
        assert_eq!(room_parked, room, "the parked page took ordinary room");
        assert_eq!(
            writers_parked,
            writers + 1,
            "the parked page lost its writer charge"
        );
        assert!(
            stopped.is_err_and(|failure| failure.code == "shutdown_incomplete"),
            "shutdown completed over a parked page"
        );
    });
}

/// Acknowledgements the core takes at once, kept continuously selectable,
/// at one selection per pass, ahead of one ordinary input: the ordinary
/// input is selected by the ninth selection. The cursor that bounds the
/// acknowledgements selected in a row carries across passes; strict
/// priority of the acknowledgements would never select it.
#[test]
fn continuously_selectable_acknowledgements_leave_the_ordinary_input_the_ninth_selection() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (subscriber, _socket) = connected(runtime, b"acks-taken", SessionExpiry::Never);
        let (other, _other_socket) = connected(runtime, b"acks-taken-other", SessionExpiry::Never);
        quiesce(runtime);
        let connection = ConnectionKey {
            session: session_of(runtime, subscriber),
            generation: subscriber,
        };
        let mut next_id = 0u16;
        let mut puback = || {
            next_id += 1;
            Input::ObservedPuback {
                connection,
                packet_id: OutboundPacketId::new(next_id).unwrap(),
                reason: 0,
                target: None,
            }
        };
        runtime.ack_streak = 0;
        runtime.limits.drain_steps = 1;
        runtime.test_controls.selection_trace = Some(Vec::new());
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        for _ in 0..12 {
            while runtime.ack_inputs.len() < 2 {
                runtime.queue(puback()).unwrap();
            }
            runtime.turn_at(Instant::now()).unwrap();
        }
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        runtime.limits.drain_steps = Limits::BOUNDED.drain_steps;
        runtime.ack_inputs.clear();
        // The selections of the two lanes, a control input left aside.
        let selections: Vec<&String> = trace
            .iter()
            .filter(|line| {
                line.starts_with("select ObservedPuback") || line.starts_with("select Packet")
            })
            .collect();
        let acks = selections
            .iter()
            .filter(|line| line.starts_with("select ObservedPuback"))
            .count();
        let ordinary = selections
            .iter()
            .position(|line| line.starts_with("select Packet"));
        assert!(
            acks >= 8,
            "the acknowledgements were not selectable: {selections:?}"
        );
        assert!(
            ordinary.is_some_and(|at| at < 9),
            "the ordinary input was not selected by the ninth selection: {selections:?}"
        );
    });
}

/// An ordinary store result parked for an effect slot waits for its own
/// release: it grants no retry to the business packets deferred for
/// other reasons (a routing result) when the next effect is accepted.
#[test]
fn a_result_parked_for_an_effect_slot_grants_no_retry_to_deferred_packets() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        quiesce(runtime);
        let result = Input::StoreResult {
            effect: EffectId {
                epoch: RunEpoch::new(1),
                owner: LogicalOwnerId::new(0),
                sequence: mqttiumd_contract::ids::EffectSeq::new(u64::MAX),
            },
            operation: OperationId::new(
                mqttiumd_contract::ids::StoreIncarnation::new(u64::MAX),
                RunEpoch::new(1),
                LogicalOwnerId::new(0),
                mqttiumd_contract::ids::OperationSeq::new(u64::MAX),
            ),
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        };
        assert!(!runtime.maintenance_input(&result));
        runtime
            .requeue_needing_capacity(
                result,
                mqttiumd_contract::capacity::CapacityNeed {
                    resource: Resource::EffectSlots,
                    amount: 1,
                    wake: WakeCondition::EffectAccepted,
                },
                None,
                false,
            )
            .unwrap();
        let parked = runtime.inputs.parked().is_some();
        let awaited = std::mem::take(&mut runtime.effects_awaited);
        runtime.inputs.clear();
        assert!(parked, "the result was not parked at the head of its lane");
        assert!(
            !awaited,
            "the parked result grants the deferred packets a retry at the next effect accepted"
        );
    });
}

/// A release counter at its maximum: the next release ends the run with
/// its exhaustion instead of wrapping, which would hide every later
/// release from the inputs parked before it.
#[test]
fn an_exhausted_release_counter_fails_the_run() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (other, _socket) = connected(runtime, b"counter-max", SessionExpiry::Never);
        quiesce(runtime);
        runtime.releases.results = u64::MAX;
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.turn_at(Instant::now())
        }));
        runtime.releases = Releases::default();
        runtime.inputs.clear();
        let outcome = outcome.expect("the release counter overflowed");
        let failure = outcome.expect_err("an exhausted release counter fails the run");
        assert_eq!(failure.code, "release_counter_exhausted");
    });
}

/// A client with no Keep Alive and a Receive Maximum of one, connected.
fn connected_one_window(runtime: &mut Runtime<'_>, id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        receive_maximum: 1,
        ..connect_packet(id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

/// A subscriber's work refused for an effect slot waits aside: its window
/// was full when a QoS 1 publication with a Message Expiry Interval of one
/// second arrived, and the PUBACK that frees it queued the work. Two
/// seconds pass, idle. Then the effect slot is released with every ready
/// lane empty: the drain that takes the work back from aside reads the
/// message clock before stepping it, and plans no claim of the expired
/// publication. The subscriber's next PUBLISH is the next publication
/// (MQTT-3.3.2-5).
#[test]
fn work_released_from_aside_steps_on_a_fresh_message_clock() {
    with_settling_runtime(Limits::BOUNDED, |runtime, session_clock| {
        let start = session_clock.read().unwrap();
        let (subscriber, mut subscribed) = connected_one_window(runtime, b"aside-subscriber");
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "SUBACK");
        let (publisher, mut publishing) = connected_one_window(runtime, b"aside-publisher");
        let session = session_of(runtime, subscriber);
        // The window: one QoS 1 delivery, not acknowledged.
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 1, 0, b'h'])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40, "PUBACK");
        let (kind, body) = served_frame(runtime, &mut subscribed);
        assert_eq!(kind & 0xf6, 0x32, "the first PUBLISH");
        let held = [body[3], body[4]];
        // QoS 1, Message Expiry Interval one second: no room to claim it.
        runtime
            .packet(
                publisher,
                0x32,
                vec![0, 1, b't', 0, 2, 5, 2, 0, 0, 0, 1, b'v'],
            )
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40, "PUBACK");
        runtime.test_controls.force_work_capacity = Some(session);
        subscribed.write_all(&[0x40, 2, held[0], held[1]]).unwrap();
        until(runtime, |r| {
            r.inputs.aside().iter().any(
                |(input, _)| matches!(input, Input::WorkAvailable { session: s } if *s == session),
            )
        });
        quiesce(runtime);
        runtime.test_controls.force_work_capacity = None;
        session_clock.set(SessionClockReading {
            domain: start.domain,
            tick: start.tick + 2_000_000_000,
            civil: 0,
        });
        let clock = crate::mono::Frozen::at(Instant::now() + Duration::from_secs(2));
        assert!(
            runtime.inputs.is_empty()
                && runtime.ack_inputs.is_empty()
                && runtime.control_inputs.is_empty()
                && runtime.deferred_inputs.retries() == 0
                && runtime.inputs.aside().len() == 1,
            "the drain does not start with only the work aside: {}",
            runtime.rest_report()
        );
        runtime.release_for_test(Resource::EffectSlots);
        // One selection: no second round reads the clock after the step.
        runtime.limits.drain_steps = 1;
        runtime.drain_inputs().unwrap();
        runtime.limits.drain_steps = Limits::BOUNDED.drain_steps;
        let taken = runtime.inputs.aside().is_empty();
        let synced = runtime.last_message_clock_sync;
        let fresh = clock.now();
        drop(clock);
        assert!(taken, "the released work stayed aside");
        assert_eq!(
            synced, fresh,
            "the released work was stepped on the message clock of before the idle interval"
        );
        for _ in 0..3 {
            pump(runtime);
        }
        runtime
            .packet(publisher, 0x32, vec![0, 1, b't', 0, 3, 0, b'w'])
            .unwrap();
        let (kind, body) = served_frame(runtime, &mut subscribed);
        assert_eq!(kind & 0xf0, 0x30, "PUBLISH");
        assert_eq!(
            body.last(),
            Some(&b'w'),
            "the publication that expired while its work waited aside was claimed"
        );
    });
}

/// The durable direct store's receipt window, its registration submitted
/// and its answer held back (`held_results`): every control receipt is
/// taken, and the collection is outstanding.
fn hold_registration(runtime: &mut Runtime<'_>) {
    runtime.test_controls.hold_receipts_collected = true;
    runtime.queue(Input::MaintainReceipts).unwrap();
    until(runtime, |r| !r.test_controls.held_results.is_empty());
    assert!(
        runtime.owner.control_receipts_full() && !runtime.owner.collection_ready(),
        "the registration is not outstanding"
    );
}

/// Lets the held registration answer go.
fn release_registration(runtime: &mut Runtime<'_>) {
    runtime.test_controls.hold_receipts_collected = false;
    for held in std::mem::take(&mut runtime.test_controls.held_results) {
        runtime.queue(held).unwrap();
    }
}

/// The maintenance inputs a trace selected.
fn maintenance_selections(trace: &[String]) -> usize {
    trace
        .iter()
        .filter(|line| line.starts_with("select MaintainReceipts"))
        .count()
}

/// A packet refused for want of result slots while the control receipts
/// are all taken (the initial registration is outstanding) asks for
/// receipt maintenance, once across repeated passes.
#[test]
fn a_packet_refused_for_result_slots_while_the_registration_is_outstanding_asks_for_maintenance_once()
 {
    with_settling_store(
        Limits::BOUNDED,
        crate::stored_memory::StorageMode::Durable,
        |runtime, _| {
            // The registration is the store's first operation: the
            // connection has no session yet, and its packet, queued as the
            // reader queues it, is refused before the core reads it.
            quiesce(runtime);
            hold_registration(runtime);
            let (generation, _socket) = peer(runtime);
            quiesce(runtime);
            runtime.maintenance_needed = false;
            runtime.test_controls.force_packet_capacity = Some((generation, Resource::ResultSlots));
            runtime.test_controls.selection_trace = Some(Vec::new());
            let source = runtime.peers.get_mut(&generation).unwrap();
            source.ingress += 1;
            let ping = Input::Packet {
                connection: generation,
                ingress_order: source.ingress,
                packet: InboundPacket::Pingreq,
            };
            runtime.queue(ping).unwrap();
            for _ in 0..8 {
                runtime.turn_at(Instant::now()).unwrap();
            }
            let trace = runtime
                .test_controls
                .selection_trace
                .take()
                .unwrap_or_default();
            runtime.test_controls.force_packet_capacity = None;
            runtime.deferred_inputs.clear();
            let refused = trace
                .iter()
                .any(|line| line.starts_with("select Packet") && line.contains("ResultSlots"));
            release_registration(runtime);
            quiesce(runtime);
            assert!(refused, "the packet was not refused: {trace:?}");
            assert_eq!(
                maintenance_selections(&trace),
                1,
                "maintenance requests: {trace:?}"
            );
        },
    );
}

/// A control input refused for result slots while the control receipts
/// are all taken and their collection is outstanding (the initial
/// registration), as a rejected takeover's follow-up is, asks for
/// maintenance once: the maintenance, applied as nothing while the
/// collection is outstanding, is not asked again pass after pass by the
/// retries its progress allows. The coordinator reaches waits; the
/// collection's answer then lets the input through.
#[test]
fn a_control_input_refused_while_its_collection_is_outstanding_lets_the_coordinator_wait() {
    with_settling_store(
        Limits::BOUNDED,
        crate::stored_memory::StorageMode::Durable,
        |runtime, _| {
            quiesce(runtime);
            hold_registration(runtime);
            quiesce(runtime);
            runtime.test_controls.force_result_slots =
                Some(|input| matches!(input, Input::DiscoverWills));
            runtime.queue(Input::DiscoverWills).unwrap();
            runtime.test_controls.selection_trace = Some(Vec::new());
            // Idle passes that end in a wait. The direct durable store's
            // message-expiry sweep takes about as long as its interval on
            // this store, so the wait's instant may be past already: the
            // end of the pass is what is judged.
            let mut waits = 0;
            let mut ends = Vec::new();
            for _ in 0..32 {
                let before = runtime.progress;
                runtime.turn_at(Instant::now()).unwrap();
                let idle = runtime.progress == before;
                let _ = runtime.wake.take();
                let end = runtime.after_pass(idle, true, Instant::now());
                if idle && end.wait_until().is_some() {
                    waits += 1;
                }
                ends.push(end);
            }
            let trace = runtime
                .test_controls
                .selection_trace
                .take()
                .unwrap_or_default();
            runtime.test_controls.force_result_slots = None;
            let refused = trace.iter().any(|line| {
                line.starts_with("select DiscoverWills") && line.contains("ResultSlots")
            });
            let requests = maintenance_selections(&trace);
            let tail: Vec<&String> = trace.iter().rev().take(6).collect();
            runtime.test_controls.selection_trace = Some(Vec::new());
            release_registration(runtime);
            until(runtime, |r| {
                r.owner.collection_ready() && r.control_inputs.is_empty()
            });
            let after = runtime
                .test_controls
                .selection_trace
                .take()
                .unwrap_or_default();
            assert!(refused, "the control input was not refused: {tail:?}");
            assert!(
                waits != 0,
                "the coordinator never waits; {requests} maintenance requests, last selections {tail:?}, ends {ends:?}"
            );
            assert!(
                requests <= 1,
                "maintenance asked again without a change: {tail:?}"
            );
            assert!(
                after.iter().any(
                    |line| line.starts_with("select DiscoverWills") && line.contains("Applied")
                ),
                "the control input did not go through after the answer: {after:?}"
            );
        },
    );
}

/// Four ordinary deadline inputs wait behind an ordinary result parked at
/// the head of the lane, and a fifth token falls due: the lane has no
/// room for it, so it stays among the timers, and the wait after the pass,
/// with nothing else to do, is not for its past instant (a coordinator
/// otherwise blocked would turn without end) but positive or unbounded.
/// The parked result's release then comes as its producer publishes it,
/// and the served loop follows each pass's decision until it waits: the
/// lane drains, and the token is queued and stepped once.
#[test]
fn a_due_deadline_without_room_in_its_lane_waits_for_the_room() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let _uncapped = super::peer_deadlines::Uncapped::on();
        let (publisher, mut publishing) =
            connected(runtime, b"due-publisher", SessionExpiry::Never);
        // Two real results of the store, each held back as it is read: the
        // claim of a delivery, a command of its own, for one client each.
        // The first will wait parked for an exchange slot; the second's
        // command stays in flight, and its deadline is the fifth token.
        let [mut client, mut other] = [&b"due-subscriber"[..], b"due-other"].map(|name| {
            super::page_admission::subscriber(runtime, name, 1, SessionExpiry::Never, name[4])
        });
        let mut hold = |runtime: &mut Runtime<'_>, (reader, socket): &mut (_, TcpStream), topic| {
            let clients = [socket, &mut publishing];
            super::release_path::hold_the_answer_of_a_claim(
                runtime, *reader, publisher, clients, topic,
            );
            quiesce(runtime);
        };
        hold(runtime, &mut client, b's');
        let armed: Vec<DeadlineToken> = runtime.timers.keys().collect();
        hold(runtime, &mut other, b'o');
        let in_flight = runtime
            .test_controls
            .held_results
            .pop()
            .expect("held above");
        let result = runtime
            .test_controls
            .held_results
            .pop()
            .expect("held above");
        let fifth = runtime
            .timers
            .keys()
            .find(|token| !armed.contains(token) && runtime.owner.deadline_is_live(*token))
            .expect("the deadline of the second command");
        runtime
            .requeue_needing_capacity(
                result,
                mqttiumd_contract::capacity::CapacityNeed {
                    resource: Resource::ExchangeSlots,
                    amount: 1,
                    wake: WakeCondition::ResourceReleased,
                },
                None,
                false,
            )
            .unwrap();
        // Tokens the core issued whose commands are resolved: stale, each
        // steps to nothing.
        for n in 1..=4 {
            let token = DeadlineToken::new(n);
            assert!(
                token < fifth && !runtime.owner.deadline_is_live(token),
                "token {n} is live"
            );
            runtime.inputs.push_back(Input::Deadline {
                token,
                now: LogicalTime::new(0),
            });
        }
        let now = Instant::now();
        runtime.timers.rearm(fifth, now);
        runtime.test_controls.selection_trace = Some(Vec::new());
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        let _ = runtime.wake.take();
        // Positive, or unbounded (only a signal ends it): both wait.
        let wait = runtime.after_pass(idle, true, now).wait_until();
        let waits = matches!(wait, Some(None)) || wait.flatten().is_some_and(|at| at > now);
        let kept = runtime.timers.contains_key(&fifth);
        let parked = runtime.inputs.parked().is_some();
        let queued_while_full = runtime
            .inputs
            .all()
            .any(|input| matches!(input, Input::Deadline { token, .. } if *token == fifth));
        // The release the parked result waits for, as its producer
        // publishes it; then the served loop's passes, each followed by
        // its decision, until one waits.
        runtime.release_for_test(Resource::ExchangeSlots);
        let mut passes = 0;
        let settled = loop {
            if passes == 64 {
                break false;
            }
            passes += 1;
            let before = runtime.progress;
            let now = Instant::now();
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            let _ = runtime.wake.take();
            // A wait for an instant already past ends at once: the served
            // loop then passes again.
            let end = runtime.after_pass(idle, true, now);
            if end.timeout(now).is_some_and(|wait| !wait.is_zero()) {
                break true;
            }
        };
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        let token = format!("{fifth:?}");
        let stepped = trace
            .iter()
            .filter(|line| line.starts_with("select Deadline") && line.contains(&token))
            .count();
        let left = runtime.timers.contains_key(&fifth);
        let drained = runtime.inputs.total() == 0;
        runtime.inputs.clear();
        drop(in_flight);
        assert!(parked, "the result is not parked at the head of its lane");
        assert!(kept, "the fifth token was dropped");
        assert!(
            !queued_while_full,
            "the fifth token was queued without room"
        );
        assert!(
            waits,
            "a blocked coordinator waits {wait:?} for a token its lane has no room for"
        );
        assert!(settled, "64 passes after the release without a wait");
        assert!(drained, "the lane kept inputs after the release");
        assert_eq!(
            stepped, 1,
            "the fifth token was stepped {stepped} times: {trace:?}"
        );
        assert!(!left, "the fifth token stayed among the timers");
    });
}

/// Business deferral without the tick: A's packet is the refused head of
/// the deferred packets, B's waits behind it. B's release comes while A
/// is still refused: the retry stops at A. A's connection then ends, waits
/// for A's packet up to its limit (`EndWait`) and takes it with it, with no
/// other answer of the store: B's packet, the head now, runs.
#[test]
fn a_deferred_packet_behind_a_head_its_connection_retires_runs() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let _uncapped = super::peer_deadlines::Uncapped::on();
        let (a, _a_socket) = connected(runtime, b"deferred-a", SessionExpiry::Never);
        let (b, _b_socket) = connected(runtime, b"deferred-b", SessionExpiry::Never);
        quiesce(runtime);
        runtime.test_controls.force_result_slots =
            Some(|input| matches!(input, Input::Packet { .. }));
        runtime.packet(a, 0x30, unmatched_publication(0)).unwrap();
        runtime.packet(b, 0x30, unmatched_publication(1)).unwrap();
        passes_until_wait(runtime);
        let deferred = runtime
            .deferred_inputs
            .iter()
            .map(input_connection)
            .collect::<Vec<_>>();
        // B's release; A is still refused, and its retry stops the others.
        runtime.test_controls.force_result_slots = None;
        runtime.test_controls.force_packet_capacity = Some((a, Resource::ResultSlots));
        runtime.deferred_inputs.retry();
        passes_until_wait(runtime);
        let behind_a = runtime.deferred_inputs.len();
        runtime.test_controls.force_packet_capacity = None;
        runtime.close(a, "test_lost").unwrap();
        passes_until_wait(runtime);
        let waited = runtime.deferred_inputs.len();
        passes_until_gone(runtime, a);
        let left = runtime.deferred_inputs.len();
        assert_eq!(
            deferred,
            [Some(a), Some(b)],
            "the packets were not deferred in order"
        );
        assert_eq!(behind_a, 2, "B passed A, or A was served");
        assert_eq!(waited, 2, "the end of A did not wait for its packet");
        assert_eq!(
            left,
            0,
            "B's packet waits with no retry to come: {}",
            runtime.rest_report()
        );
    });
}

/// A packet of `generation` queued as the reader queues it, then refused
/// for an effect slot as a full effect box refuses it: it waits among the
/// deferred packets for an accepted effect.
fn deferred_for_an_effect_slot(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    body: Vec<u8>,
) {
    runtime.packet(generation, 0x30, body).unwrap();
    let packet = runtime.inputs.pop_front().expect("the packet queued");
    assert!(
        matches!(&packet, Input::Packet { connection, .. } if *connection == generation),
        "{packet:?}"
    );
    runtime
        .requeue_needing_capacity(
            packet,
            mqttiumd_contract::capacity::CapacityNeed {
                resource: Resource::EffectSlots,
                amount: 1,
                wake: WakeCondition::EffectAccepted,
            },
            Some(generation),
            false,
        )
        .unwrap();
}

/// Business deferral under receipt pressure, without the tick: A's packet
/// waits for a receipt slot at the head of the deferred packets, and the
/// collection that frees one is held back. B's and C's packets, QoS 0
/// publications of other connections, B's for a live subscriber, wait
/// behind it for an effect slot. The accepted effect grants the retry, A
/// is still refused and the retry stops at A. A's connection then ends and at
/// its limit takes A's packet with it while the receipt pressure stands: B and C,
/// which need no receipt, run, and B's publication reaches its subscriber
/// before the collection answers.
#[test]
fn a_deferred_packet_its_head_retirement_exposes_runs_under_receipt_pressure() {
    with_settling_store(
        Limits::BOUNDED,
        crate::stored_memory::StorageMode::Durable,
        |runtime, _| {
            let _uncapped = super::peer_deadlines::Uncapped::on();
            runtime.queue(Input::MaintainReceipts).unwrap();
            quiesce(runtime);
            let (subscriber, mut subscribed) =
                connected(runtime, b"pressure-subscriber", SessionExpiry::Never);
            runtime
                .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 0])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "SUBACK");
            let (a, _a_socket) = connected(runtime, b"pressure-a", SessionExpiry::Never);
            let (b, _b_socket) = connected(runtime, b"pressure-b", SessionExpiry::Never);
            let (c, _c_socket) = connected(runtime, b"pressure-c", SessionExpiry::Never);
            quiesce(runtime);
            runtime.test_controls.hold_receipts_collected = true;
            runtime.test_controls.force_packet_capacity = Some((a, Resource::ReceiptSlots));
            runtime.packet(a, 0x30, unmatched_publication(0)).unwrap();
            passes_until_wait(runtime);
            deferred_for_an_effect_slot(runtime, b, vec![0, 1, b't', 0, b'b']);
            deferred_for_an_effect_slot(runtime, c, vec![0, 1, b't', 0, b'c']);
            let deferred = runtime
                .deferred_inputs
                .iter()
                .map(input_connection)
                .collect::<Vec<_>>();
            // The effect slot B and C wait for is free: the accepted effect
            // grants the retry. A is still refused, and its retry stops the
            // others.
            runtime.effects_awaited = false;
            runtime.deferred_inputs.retry();
            passes_until_wait(runtime);
            let behind_a = runtime.deferred_inputs.len();
            runtime.test_controls.force_packet_capacity = None;
            let pressed = runtime.receipt_pressure_blocked;
            runtime.close(a, "test_lost").unwrap();
            passes_until_gone(runtime, a);
            let left = runtime.deferred_inputs.len();
            let still_pressed = runtime.receipt_pressure_blocked;
            let report = runtime.rest_report();
            let delivered = (left == 0).then(|| served_frame(runtime, &mut subscribed));
            runtime.test_controls.hold_receipts_collected = false;
            for held in std::mem::take(&mut runtime.test_controls.held_results) {
                runtime.queue(held).unwrap();
            }
            quiesce(runtime);
            assert_eq!(
                deferred,
                [Some(a), Some(b), Some(c)],
                "the packets were not deferred in order"
            );
            assert_eq!(behind_a, 3, "B or C passed A, or A was served");
            assert!(pressed, "A's refusal set no receipt pressure");
            assert!(still_pressed, "the receipt pressure ended before B ran");
            assert_eq!(
                left, 0,
                "B's packet waits for the collection it does not need: {report}"
            );
            let (kind, body) = delivered.expect("checked above");
            assert_eq!(kind & 0xf0, 0x30, "PUBLISH");
            assert_eq!(body.last(), Some(&b'b'), "B's publication");
        },
    );
}

/// Business deferral under another connection's receipt pressure, without
/// the tick: B's packet waits for a result slot at the head of the
/// deferred packets; A's, behind it, is refused for a receipt slot and
/// sets the receipt pressure, whose collection is held back. A store
/// result that frees the slot B waits for (D's QoS 1 publication,
/// acknowledged) is applied while the receipt hole stays open: B, which
/// needs no receipt, runs on that release; A, still refused, keeps its
/// place.
#[test]
fn a_deferred_head_runs_on_its_release_under_another_connections_receipt_pressure() {
    with_settling_store(
        Limits::BOUNDED,
        crate::stored_memory::StorageMode::Durable,
        |runtime, _| {
            let _uncapped = super::peer_deadlines::Uncapped::on();
            runtime.queue(Input::MaintainReceipts).unwrap();
            quiesce(runtime);
            let (a, _a_socket) = connected(runtime, b"unrelated-a", SessionExpiry::Never);
            let (b, _b_socket) = connected(runtime, b"unrelated-b", SessionExpiry::Never);
            let (d, mut d_socket) = connected(runtime, b"unrelated-d", SessionExpiry::Never);
            quiesce(runtime);
            runtime.test_controls.hold_receipts_collected = true;
            runtime.test_controls.force_packet_capacity = Some((b, Resource::ResultSlots));
            runtime.packet(b, 0x30, unmatched_publication(0)).unwrap();
            passes_until_wait(runtime);
            runtime.test_controls.force_packet_capacity = Some((a, Resource::ReceiptSlots));
            runtime.packet(a, 0x30, unmatched_publication(1)).unwrap();
            passes_until_wait(runtime);
            let deferred = runtime
                .deferred_inputs
                .iter()
                .map(input_connection)
                .collect::<Vec<_>>();
            let pressed = runtime.receipt_pressure_blocked;
            // The result slot B waits for: D's publication is stored and
            // its result applied, with the receipt pressure standing.
            runtime
                .packet(d, 0x33, vec![0, 1, b'u', 0, 1, 0, b'd'])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut d_socket).0, 0x40, "PUBACK");
            passes_until_wait(runtime);
            let left = runtime
                .deferred_inputs
                .iter()
                .map(input_connection)
                .collect::<Vec<_>>();
            let still_pressed = runtime.receipt_pressure_blocked;
            let report = runtime.rest_report();
            runtime.test_controls.force_packet_capacity = None;
            runtime.test_controls.hold_receipts_collected = false;
            for held in std::mem::take(&mut runtime.test_controls.held_results) {
                runtime.queue(held).unwrap();
            }
            quiesce(runtime);
            assert_eq!(
                deferred,
                [Some(b), Some(a)],
                "the packets were not deferred in order"
            );
            assert!(pressed, "A's refusal set no receipt pressure");
            assert!(still_pressed, "the receipt pressure ended before B ran");
            assert_eq!(
                left,
                [Some(a)],
                "B's packet waits with no retry to come: {report}"
            );
        },
    );
}
