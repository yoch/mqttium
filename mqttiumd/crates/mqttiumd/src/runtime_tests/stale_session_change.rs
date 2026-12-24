//! A session change taken out of the owner's box by a dispatch is applied
//! before the closing flushes that dispatch marked can close a connection
//! and drain the inputs again.
use super::*;

/// The answers of the store's lifecycle commands queued in the control
/// lane, held back as a test holds an answer (`held_results`, where their
/// reply permits stay counted); their operations are returned.
fn hold_lifecycle_answers(runtime: &mut Runtime<'_>) -> Vec<OperationId> {
    let mut held = Vec::new();
    let mut kept = Vec::new();
    while let Some(input) = runtime.control_inputs.pop_front() {
        match &input {
            Input::StoreResult { operation, .. }
                if runtime.owner.lifecycle_operation_is_live(*operation) =>
            {
                held.push(*operation);
                runtime.held_results.push(input);
            }
            _ => kept.push(input),
        }
    }
    for input in kept {
        runtime.control_inputs.push_back(input);
    }
    held
}

/// Puts the held answer of `operation` back in the control lane.
fn release_answer(runtime: &mut Runtime<'_>, operation: OperationId) {
    let index = runtime
        .held_results
        .iter()
        .position(|input| matches!(input, Input::StoreResult { operation: held, .. } if *held == operation))
        .expect("held answer");
    let input = runtime.held_results.remove(index);
    runtime.control_inputs.push_back(input);
}

/// G0, an MQTT 5 subscriber, has a tracked PINGRESP written whose receipt
/// is not collected, and a claim of a delivery that the store refuses for
/// want of capacity: the owner closes G0 for it, a closing reply that only
/// marks G0's flush in the dispatch. A and C open in one
/// lifecycle. The box holds G0's close, then A's session change and
/// CONNACK; C's answer is queued. One dispatch accepts G0's close and A's
/// change and stops at the CONNACK. G0's transport writes its frames before
/// its flush is armed, so the flush is done at once: G0's close collects
/// the PINGRESP's receipt and drains again, which steps C's answer, sends
/// A's CONNACK and applies C's change. A's change must still be applied
/// (on the old order of the dispatch's tail it was ignored as stale: A
/// had its CONNACK and no session installed).
#[test]
fn a_session_change_survives_a_closing_flush_that_drains_a_later_one() {
    with_runtime(128, |runtime, directory| {
        let (g0, mut g0_client) = connected(runtime, b"stale-g0");
        runtime
            .packet(g0, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut g0_client).0, 0x90);
        let (publisher, _publishing) = connected(runtime, b"stale-pub");

        // The business lane is the test's: the claim of the delivery to
        // G0 stays there, unanswered; everything else goes to the writer.
        let requests = crate::wake::Wake::new();
        let ((held, lane), _control) =
            crate::writer::owner_request_lanes(8, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        let forward = |request| {
            let mut request = Some(request);
            while let Some(sent) = request.take() {
                if let Err(TrySendError::Full(back)) = original.try_send(sent) {
                    request = Some(back);
                    thread::sleep(Duration::from_millis(1));
                }
            }
        };
        let mut claim = None;
        runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while claim.is_none() {
            assert!(
                Instant::now() < deadline,
                "no claim; {}",
                runtime.rest_report()
            );
            runtime.writer_results().unwrap();
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            while let Ok(request) = lane.try_recv() {
                match &request {
                    crate::writer::Request::Effect(effect) => match effect.effect() {
                        Effect::Persist { command }
                            if matches!(command.recipe.get(), Recipe::ClaimDelivery(_)) =>
                        {
                            claim = Some((effect.id(), command.recipe.operation()));
                        }
                        _ => forward(request),
                    },
                    _ => forward(request),
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
        let (claim_effect, claim_operation) = claim.expect("claimed");
        // From here the business lane goes to the writer again.
        runtime.writer.threaded_mut().sender = original.clone();

        // G0's tracked PINGRESP, written, its receipt left uncollected: no
        // visit of the connections from here on.
        runtime.packet(g0, 0xc0, Vec::new()).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(read_frame(&mut g0_client).0, 0xd0);
        assert!(
            runtime
                .frames
                .values()
                .any(|frame| frame.connection.generation == g0),
            "G0's PINGRESP is not tracked"
        );

        // A and C: two opens in one lifecycle, their commands sent.
        runtime.hold_effects = true;
        let (a, mut a_client) = peer(runtime);
        runtime.connect(a, connect_packet(b"stale-a")).unwrap();
        let (c, _c_client) = peer(runtime);
        runtime.connect(c, connect_packet(b"stale-c")).unwrap();
        let stepped = |r: &Runtime<'_>, g: ConnectionGeneration| {
            r.session_requests
                .values()
                .any(|request| request.connection == g && request.operation.is_some())
        };
        let deadline = Instant::now() + PATIENCE;
        while !(stepped(runtime, a) && stepped(runtime, c)) {
            assert!(
                Instant::now() < deadline,
                "the two opens were never stepped; {}",
                runtime.rest_report()
            );
            runtime.writer_results().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            runtime.owner.lifecycle_count(),
            2,
            "the opens are not batched"
        );
        let a_operation = runtime
            .owner
            .lifecycle_op_for_connection(a)
            .expect("A's open");
        runtime.hold_effects = false;
        runtime.dispatch().unwrap();
        runtime.hold_effects = true;
        let c_operation = runtime
            .owner
            .lifecycle_op_for_connection(c)
            .expect("C's open");
        let mut answers = Vec::new();
        let deadline = Instant::now() + PATIENCE;
        while answers.len() < 2 {
            assert!(
                Instant::now() < deadline,
                "the store never answered both opens; {}",
                runtime.rest_report()
            );
            runtime.writer_results().unwrap();
            answers.extend(hold_lifecycle_answers(runtime));
            thread::sleep(Duration::from_millis(1));
        }

        // The box: G0's close, then A's change and CONNACK.
        runtime
            .queue(Input::StoreResult {
                effect: claim_effect,
                operation: claim_operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    mqttiumd_contract::outcome::RejectReason::CapacityExceeded(
                        mqttiumd_contract::capacity::Resource::ExchangeSlots,
                    ),
                )),
            })
            .unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.owner.outbox().pending().any(|pending| matches!(
                pending.effect(),
                Effect::CloseConnection { connection, .. } if *connection == g0
            )),
            "G0's close is not in the box"
        );
        release_answer(runtime, a_operation);
        runtime.drain_inputs().unwrap();
        release_answer(runtime, c_operation);
        runtime.peers[&g0].io.write_before_arm(true);

        let mark = super::journal_file_text(directory.join("events.jsonl")).len();
        runtime.hold_effects = false;
        runtime.dispatch().unwrap();
        let events = super::journal_file_text(directory.join("events.jsonl"));
        let order: Vec<_> = events[mark..]
            .lines()
            .filter_map(|line| {
                let kind = line.split("\"kind\":\"").nth(1)?.split('"').next()?;
                let connection = line
                    .split("\"connection\":\"")
                    .nth(1)
                    .and_then(|rest| rest.split('"').next())
                    .unwrap_or("-");
                matches!(
                    kind,
                    "session_changed" | "session_change_ignored" | "connection_closed"
                )
                .then(|| format!("{kind} {connection}"))
            })
            .collect();
        // C's change was applied inside that one dispatch (the nested
        // drain): the set-up reached the order it names.
        assert!(
            order.contains(&format!("session_changed {}", c.get())),
            "C's change was not applied inside the dispatch: {order:?}; {}",
            runtime.rest_report()
        );
        assert!(
            !events[mark..].contains("stale_lifecycle_result"),
            "A's change was ignored as stale: {order:?}"
        );
        assert!(
            runtime
                .peers
                .get(&a)
                .is_some_and(|peer| peer.session.is_some())
                && runtime.sessions.contains_key(b"stale-a".as_slice()),
            "A's committed session is not installed on its connection: {order:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(served_frame(runtime, &mut a_client).0, 0x20, "A's CONNACK");
    });
}
