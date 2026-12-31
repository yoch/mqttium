//! Work turns of the coordinator's adapter, as the
//! model `MReadyWork` (`models/ready-deadline`) states them.
//!
//! `reach-shared-slot`: two sessions made sendable by one report and one
//! place of room in the ordinary lane. The first rearmed gets the place,
//! the other is parked in `pending_work`; the place that returns serves the
//! parked one, without another report, scan or client packet. The step that
//! names both sessions is stood in for by the owner's steps of their two
//! PUBACKs and of the store's two finishes, applied without the adapter,
//! then the adapter's fold over the names (`Runtime::rearm_ready_work` once
//! per session), as the model's `StepSweep` and `RearmAll` do.
use super::*;

/// A connected client with no Keep Alive, a session that outlives its
/// connections and a Receive Maximum of one.
fn one_slot_subscriber(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        receive_maximum: 1,
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
    runtime
        .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90, "SUBACK");
    (generation, client)
}

/// The payload of the QoS 1 PUBLISH `client` reads, and its packet
/// identifier.
fn delivered(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> (u8, [u8; 2]) {
    let (kind, body) = served_frame(runtime, client);
    assert_eq!(kind & 0xf0, 0x30, "a PUBLISH");
    let at = 2 + usize::from(body[1]);
    (*body.last().unwrap(), [body[at], body[at + 1]])
}

#[test]
fn one_returned_slot_serves_two_sessions_one_report_made_ready() {
    with_runtime(128, |runtime, _| {
        let (a_generation, mut a) = one_slot_subscriber(runtime, b"shared-slot-a");
        let (b_generation, mut b) = one_slot_subscriber(runtime, b"shared-slot-b");
        let a_session = runtime.peers[&a_generation].session.unwrap();
        let b_session = runtime.peers[&b_generation].session.unwrap();
        let (publisher, mut publishing) = connected(runtime, b"shared-slot-publisher");
        for (packet_id, payload) in [(1u8, b'1'), (2, b'2')] {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b't', 0, packet_id, 0, payload])
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publishing).0, 0x40, "PUBACK");
        }
        // Each window holds m1; m2 waits behind it.
        let (first_a, a_id) = delivered(runtime, &mut a);
        let (first_b, b_id) = delivered(runtime, &mut b);
        assert_eq!((first_a, first_b), (b'1', b'1'));
        until(runtime, |r| {
            !r.inputs
                .iter()
                .any(|input| matches!(input, Input::WorkAvailable { .. }))
                && r.pending_work.is_empty()
        });
        assert!(!runtime.owner.has_ready_work(a_session));
        assert!(!runtime.owner.has_ready_work(b_session));
        // Both PUBACKs are read, then stepped by the owner alone: both
        // windows are free, m2 is sendable for both, no turn is queued.
        a.write_all(&[0x40, 2, a_id[0], a_id[1]]).unwrap();
        b.write_all(&[0x40, 2, b_id[0], b_id[1]]).unwrap();
        read_until(runtime, |r| r.ack_inputs.len() == 2);
        let acks: Vec<Input> = runtime.ack_inputs.drain(..).collect();
        for ack in acks {
            let outcome = runtime.owner.step(
                ack,
                TurnGrant {
                    work_limit: WorkUnits::new(65536),
                },
            );
            assert!(
                matches!(outcome, StepOutcome::Applied { .. }),
                "{outcome:?}"
            );
        }
        runtime.dispatch().unwrap();
        // The store's two finishes, stepped by the owner alone too: each
        // frees its window when it is applied.
        let deadline = Instant::now() + PATIENCE;
        let mut finished = 0;
        while finished < 2 {
            assert!(Instant::now() < deadline, "{finished} finish(es) answered");
            runtime.writer_results().unwrap();
            let mut kept = VecDeque::new();
            for input in std::mem::take(&mut runtime.inputs) {
                if matches!(
                    &input,
                    Input::StoreResult {
                        reply: StoreReply::Outcome(StoreOutcome::Committed(
                            CommitFacts::DeliveryFinished { .. }
                        )),
                        ..
                    }
                ) {
                    let outcome = runtime.owner.step(
                        input,
                        TurnGrant {
                            work_limit: WorkUnits::new(65536),
                        },
                    );
                    assert!(
                        matches!(outcome, StepOutcome::Applied { .. }),
                        "{outcome:?}"
                    );
                    finished += 1;
                } else {
                    kept.push_back(input);
                }
            }
            runtime.inputs = kept.into();
            runtime.dispatch().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.owner.has_ready_work(a_session));
        assert!(runtime.owner.has_ready_work(b_session));
        assert!(
            runtime.stranded_work().is_some(),
            "two sendable sessions with no turn are stranded until the report is rearmed"
        );
        // One place of room in the ordinary lane, then the report.
        let mut order = 1000;
        while runtime.ordinary_room() > 1 {
            order += 1;
            runtime
                .queue(Input::Packet {
                    connection: publisher,
                    ingress_order: order,
                    packet: InboundPacket::Pingreq,
                })
                .unwrap();
        }
        runtime.rearm_ready_work(a_session, false);
        runtime.rearm_ready_work(b_session, false);
        let turned = |session| {
            runtime
                .inputs
                .iter()
                .any(|input| matches!(input, Input::WorkAvailable { session: s } if *s == session))
        };
        assert!(turned(a_session), "the first session takes the place");
        assert!(!turned(b_session));
        assert_eq!(
            runtime.pending_work,
            [b_session],
            "the second is parked for the place that returns"
        );
        assert_eq!(runtime.stranded_work(), None);
        // Nothing else happens: the lane drains, its place returns, and
        // both sessions get m2.
        let deadline = Instant::now() + PATIENCE;
        let mut got = (None, None);
        a.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
        b.set_read_timeout(Some(Duration::from_millis(1))).unwrap();
        while got.0.is_none() || got.1.is_none() {
            assert!(Instant::now() < deadline, "m2 reached {got:?}");
            pump(runtime);
            if let Some(stranded) = runtime.stranded_work() {
                panic!("{stranded}");
            }
            for (client, slot) in [(&mut a, &mut got.0), (&mut b, &mut got.1)] {
                if slot.is_none()
                    && let Ok((kind, body)) = try_read_frame(client)
                {
                    assert_eq!(kind & 0xf0, 0x30, "a PUBLISH");
                    *slot = body.last().copied();
                }
            }
        }
        assert_eq!(got, (Some(b'2'), Some(b'2')));
    });
}

/// A message stored for clients that are away gives none of them a turn, and
/// each one gets it when it comes back. One that is connected has its turn.
#[test]
fn a_receiver_that_is_away_has_no_turn() {
    with_runtime(128, |runtime, _| {
        let names: [&[u8]; 4] = [b"away-1", b"away-2", b"away-3", b"away-4"];
        let away = names.map(|name| {
            let (generation, client) = one_slot_subscriber(runtime, name);
            let session = runtime.peers[&generation].session.unwrap();
            drop(client);
            until(runtime, |r| r.owner.connection_of(session).is_none());
            session
        });
        let (publisher, mut publishing) = connected(runtime, b"away-publisher");
        // The sessions that a message gives a turn.
        let turns_of = |runtime: &mut Runtime<'_>, publishing: &mut TcpStream, id: u8| {
            WORK_TURNS.with(|turns| turns.borrow_mut().clear());
            runtime
                .packet(publisher, 0x32, vec![0, 1, b't', 0, id, 0, id])
                .unwrap();
            assert_eq!(served_frame(runtime, publishing).0, 0x40, "PUBACK");
            until(runtime, |r| {
                r.inputs.is_empty() && r.pending_work.is_empty() && r.inflight.is_empty()
            });
            WORK_TURNS.with(|turns| turns.borrow().clone())
        };
        let turns = turns_of(runtime, &mut publishing, 1);
        assert!(!turns.iter().any(|one| away.contains(one)), "{turns:?}");
        for name in names {
            let (generation, mut client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                receive_maximum: 1,
                clean_start: false,
                ..connect_packet(name)
            };
            runtime.connect(generation, connect).unwrap();
            assert_eq!(served_frame(runtime, &mut client).0, 0x20, "CONNACK");
            assert_eq!(delivered(runtime, &mut client).0, 1);
        }
        let (generation, mut near) = one_slot_subscriber(runtime, b"near");
        let session = runtime.peers[&generation].session.unwrap();
        assert!(turns_of(runtime, &mut publishing, 2).contains(&session));
        assert_eq!(delivered(runtime, &mut near).0, 2);
    });
}

/// `count` clients, each in a session of its own, with nothing to do.
fn many_clients(
    runtime: &mut Runtime<'_>,
    count: usize,
) -> (Vec<(ConnectionGeneration, TcpStream)>, Vec<SessionId>) {
    runtime.set_limits(Limits::new(2 * count));
    let clients: Vec<_> = (0..count)
        .map(|n| {
            let (generation, mut client) = peer(runtime);
            let connect = connect_packet(format!("many-{n}").as_bytes());
            runtime.connect(generation, connect).unwrap();
            let answer = served_frame(runtime, &mut client);
            assert_eq!(answer.0, 0x20, "client {n}: {answer:?}");
            (generation, client)
        })
        .collect();
    until(runtime, |r| {
        r.inputs.is_empty() && r.pending_work.is_empty()
    });
    let session = |(generation, _): &(ConnectionGeneration, _)| {
        let peer = &runtime.peers[generation];
        peer.session.unwrap()
    };
    let sessions = clients.iter().map(session).collect();
    (clients, sessions)
}

/// A stop waits for as long as it advances. The lane is full again after each
/// load of turns, while other sessions wait for a place: each load is a step.
#[test]
fn a_stop_advances_with_each_load_of_turns() {
    with_runtime(128, |runtime, _| {
        let (_clients, sessions) = many_clients(runtime, 2 * LANE_TURNS);
        for session in sessions {
            runtime.queue_work(session);
        }
        let mut fewest = Fewest::new();
        let mut steps = fewest.steps(runtime.left_at_stop().steps());
        for _ in 0..2 {
            assert!(!runtime.inputs.is_empty());
            runtime.drain_inputs().unwrap();
            let now = fewest.steps(runtime.left_at_stop().steps());
            assert!(now > steps, "no step: {:?}", runtime.left_at_stop());
            steps = now;
        }
        assert!(runtime.inputs.is_empty() && runtime.pending_work.is_empty());
    });
}

/// One message makes more sessions ready than the lane takes turns. The packet
/// of another client finds `LANE_TURNS` of them before it at most, those that the
/// core refuses keep their places, so that a release is offered to no more, and
/// every session has its turn, in order; one named meanwhile goes last.
#[test]
fn the_turns_of_many_sessions_leave_its_own_to_another_client() {
    const MANY: usize = LANE_TURNS + 10;
    with_runtime(128, |runtime, _| {
        let (clients, sessions) = many_clients(runtime, MANY + 1);
        let (last, many) = sessions.split_last().unwrap();
        for session in many {
            runtime.queue_work(*session);
        }
        let turns = |r: &Runtime<'_>| {
            r.inputs
                .all()
                .filter(|input| matches!(input, Input::WorkAvailable { .. }))
                .count()
        };
        // The sessions that wait for a place in the lane, all of them.
        let waits = |r: &Runtime<'_>, these: &[SessionId]| {
            r.pending_work.len() == these.len() && these.iter().all(|s| r.pending_work.contains(s))
        };
        assert_eq!(turns(runtime), LANE_TURNS);
        assert!(waits(runtime, &many[LANE_TURNS..]));
        // The client of `last` sends a packet: nothing but those turns is
        // ahead of it.
        let ping = Input::Packet {
            connection: clients[MANY].0,
            ingress_order: 1000,
            packet: InboundPacket::Pingreq,
        };
        runtime.queue(ping).unwrap();
        assert_eq!(runtime.inputs.len(), LANE_TURNS + 1);
        // All refused: they wait aside, and none of the others is tried.
        runtime.test_controls.force_result_slots =
            Some(|input| matches!(input, Input::WorkAvailable { .. }));
        WORK_TURNS.with(|turns| turns.borrow_mut().clear());
        pump(runtime);
        assert_eq!(runtime.inputs.aside().len(), LANE_TURNS);
        assert!(waits(runtime, &many[LANE_TURNS..]));
        // A session named now goes behind those that wait.
        runtime.queue_work_front(*last);
        assert!(waits(runtime, &sessions[LANE_TURNS..]));
        // Released, each has its turn, `LANE_TURNS` at most in the lane.
        runtime.test_controls.force_result_slots = None;
        runtime.releases.results += 1;
        WORK_TURNS.with(|turns| turns.borrow_mut().clear());
        until(runtime, |r| {
            assert!(turns(r) <= LANE_TURNS);
            r.inputs.total() == 0 && r.pending_work.is_empty()
        });
        let mut first_turns = Vec::new();
        for session in WORK_TURNS.with(|turns| turns.borrow().clone()) {
            if !first_turns.contains(&session) {
                first_turns.push(session);
            }
        }
        assert_eq!(first_turns.len(), sessions.len());
        assert_eq!(first_turns[LANE_TURNS..], sessions[LANE_TURNS..]);
    });
}
