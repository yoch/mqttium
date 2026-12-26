//! The subscription changes of several clients are with the store together,
//! and one commit takes them. On the real writer and store.
use super::*;

/// The SUBSCRIBE `id` of `topic` at QoS 1.
fn subscribe_to(topic: &[u8], id: u16) -> Vec<u8> {
    let [high, low] = id.to_be_bytes();
    let mut body = vec![high, low, 0, 0, topic.len() as u8];
    body.extend_from_slice(topic);
    body.push(1);
    body
}

/// The UNSUBSCRIBE `id` of `topic`.
fn unsubscribe_from(topic: &[u8], id: u16) -> Vec<u8> {
    let [high, low] = id.to_be_bytes();
    let mut body = vec![high, low, 0, 0, topic.len() as u8];
    body.extend_from_slice(topic);
    body
}

/// The PUBLISH `id` of `payload` on `topic` at QoS 1.
fn publish_to(topic: &[u8], id: u16, payload: u8) -> Vec<u8> {
    let [high, low] = id.to_be_bytes();
    let mut body = vec![0, topic.len() as u8];
    body.extend_from_slice(topic);
    body.extend_from_slice(&[high, low, 0, payload]);
    body
}

fn at_rest(runtime: &Runtime<'_>) -> bool {
    runtime.inflight.is_empty()
        && runtime.lifecycle_inflight.is_empty()
        && runtime.inputs.is_empty()
        && runtime.deferred_inputs.is_empty()
        && runtime.owner.outbox_is_empty()
        && !runtime.owner.will_discovery_owed()
}

/// `client_id` subscribes and goes away: its session is kept.
fn leaves_a_session(runtime: &mut Runtime<'_>, client_id: &[u8]) {
    let expiry = SessionExpiry::After(600);
    let (former, mut client) = external_release::connected(runtime, client_id, expiry);
    runtime.packet(former, 0x82, subscribe_to(b"t", 1)).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x90);
    runtime.close(former, "test_close").unwrap();
    until(runtime, |r| {
        at_rest(r) && r.closing_facts() == 0 && !r.owner.session_status().lifecycle_pending
    });
}

/// The CONNECT `client_id` of `newcomer`, for a new session: that of
/// `leaves_a_session` ends, which changes the routes. The store has read the
/// Will of the client, and the answer is kept: `waits` gives it.
fn replaces(
    runtime: &mut Runtime<'_>,
    newcomer: ConnectionGeneration,
    client_id: &[u8],
) -> ControlResponse {
    runtime.hold_barrier_of = Some(newcomer);
    let connect = codec::Connect {
        clean_start: true,
        ..connect_packet(client_id)
    };
    runtime.connect(newcomer, connect).unwrap();
    until(runtime, |r| r.held_barrier.is_some());
    runtime.held_barrier.take().unwrap()
}

/// The CONNECT of `answer` may go from now on, and waits for its turn.
fn waits(runtime: &mut Runtime<'_>, answer: ControlResponse) {
    runtime.apply_control_response(answer).unwrap();
    pump(runtime);
    assert!(!runtime.lifecycle.is_empty(), "nothing holds it");
}

/// The payloads of the messages that `client` gets until the broker has been at
/// rest for a while, each with its retain flag.
fn received(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> Vec<(bool, u8)> {
    let mut messages = Vec::new();
    let mut quiet = 0;
    let deadline = Instant::now() + PATIENCE;
    while quiet < 100 {
        assert!(Instant::now() < deadline, "{}", runtime.rest_report());
        pump(runtime);
        client.set_nonblocking(true).unwrap();
        let more = client.peek(&mut [0]).is_ok_and(|bytes| bytes != 0);
        client.set_nonblocking(false).unwrap();
        if more {
            let (first, body) = served_frame(runtime, client);
            assert_eq!(first & 0xf0, 0x30, "a message, and not {first:#x}");
            messages.push((first & 1 == 1, *body.last().unwrap()));
            quiet = 0;
        } else {
            quiet = if at_rest(runtime) { quiet + 1 } else { 0 };
            thread::sleep(Duration::from_millis(1));
        }
    }
    messages
}

/// Twelve clients subscribe while the writer is held: one commit answers them
/// all.
#[test]
fn the_subscriptions_of_twelve_clients_share_one_commit() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let mut clients: Vec<_> = (0..12)
            .map(|n| qos0_order::client(runtime, format!("client-{n}").as_bytes(), 8))
            .collect();
        until(runtime, at_rest);
        gate.close();
        for (client, _) in &clients {
            runtime
                .packet(*client, 0x82, subscribe_to(b"t", 1))
                .unwrap();
        }
        until(runtime, |r| {
            r.inflight.len() == 12 && r.owner.outbox_is_empty()
        });
        let before = gate.commits.load(Ordering::Acquire);
        gate.grant();
        for (_, client) in &mut clients {
            assert_eq!(served_frame(runtime, client).0, 0x90);
        }
        assert_eq!(gate.commits.load(Ordering::Acquire), before + 1);
        gate.free();
    });
}

/// Two clients change the same filter in one commit, and a message of its topic
/// is retained. Both subscribe, and both get it. Then one leaves the filter as
/// the other asks for it again: only this one gets it, and the next message.
#[test]
fn two_clients_change_one_filter_with_a_retained_message_together() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let (source, mut publisher) = qos0_order::client(runtime, b"publisher", 8);
        let mut readers = [
            qos0_order::client(runtime, b"one", 8),
            qos0_order::client(runtime, b"two", 8),
        ];
        runtime
            .packet(source, 0x33, publish_to(b"t", 1, b'k'))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        until(runtime, at_rest);
        let mut together = |runtime: &mut Runtime<'_>, packets: [(u8, Vec<u8>); 2]| {
            gate.close();
            for ((client, _), (kind, body)) in readers.iter().zip(packets) {
                runtime.packet(*client, kind, body).unwrap();
            }
            until(runtime, |r| {
                r.inflight.len() == 2 && r.owner.outbox_is_empty()
            });
            gate.free();
            readers.each_mut().map(|(_, client)| {
                let answer = served_frame(runtime, client).0;
                (answer, received(runtime, client))
            })
        };
        let subscribes = [1, 1].map(|id| (0x82, subscribe_to(b"t", id)));
        let retained = vec![(true, b'k')];
        let both = [(0x90, retained.clone()), (0x90, retained.clone())];
        assert_eq!(together(runtime, subscribes), both);
        let changes = [
            (0xa2, unsubscribe_from(b"t", 2)),
            (0x82, subscribe_to(b"t", 2)),
        ];
        let one = [(0xb0, Vec::new()), (0x90, retained)];
        assert_eq!(together(runtime, changes), one);
        runtime
            .packet(source, 0x32, publish_to(b"t", 2, b'n'))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        let got = readers.map(|(_, mut client)| received(runtime, &mut client));
        assert_eq!(got, [vec![], vec![(false, b'n')]]);
    });
}

/// The access rules change while the subscriptions of two clients are with the
/// store: the rights that they lose are lost for both, and what they may still
/// read comes.
#[test]
fn a_reload_in_the_middle_of_a_group_takes_the_rights_of_all() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let (source, mut publisher) = qos0_order::client(runtime, b"publisher", 8);
        let mut readers = [
            qos0_order::client(runtime, b"one", 8),
            qos0_order::client(runtime, b"two", 8),
        ];
        for (id, topic) in [(1, b"t".as_slice()), (2, b"nothing/x")] {
            runtime
                .packet(source, 0x33, publish_to(topic, id, b'0' + id as u8))
                .unwrap();
            assert_eq!(served_frame(runtime, &mut publisher).0, 0x40);
        }
        until(runtime, at_rest);
        gate.close();
        for (client, _) in &readers {
            runtime
                .packet(*client, 0x82, subscribe_to(b"#", 1))
                .unwrap();
        }
        until(runtime, |r| {
            r.inflight.len() == 2 && r.owner.outbox_is_empty()
        });
        let rules = b"topic write t\ntopic readwrite nothing/#\n";
        let rules = crate::auth::acl::AclRules::parse(rules).unwrap();
        runtime.reload_begin_rules(Arc::new(crate::auth::acl::AclPolicy::new(rules)));
        runtime.reload_progress(Instant::now()).unwrap();
        gate.free();
        reconcile_schedules::until_reconciled(runtime, |r| r.reload.event.is_none());
        for (_, client) in &mut readers {
            assert_eq!(served_frame(runtime, client).0, 0x90);
            assert_eq!(received(runtime, client), [(true, b'2')]);
        }
        for (id, topic) in [(3, b"t".as_slice()), (4, b"nothing/x")] {
            runtime
                .packet(source, 0x32, publish_to(topic, id, b'0' + id as u8))
                .unwrap();
        }
        for (_, client) in &mut readers {
            assert_eq!(received(runtime, client), [(false, b'4')]);
        }
    });
}

/// Two clients that ask for changes in turn, each as soon as the last one of
/// the other is with the store: whenever an answer is read, a change is in
/// flight.
struct WithoutPause {
    gate: Arc<TurnGate>,
    clients: [(ConnectionGeneration, TcpStream); 2],
    asked: u16,
}

impl WithoutPause {
    fn new(runtime: &mut Runtime<'_>, gate: &Arc<TurnGate>) -> Self {
        Self {
            gate: Arc::clone(gate),
            clients: [b"one", b"two"].map(|id| qos0_order::client(runtime, id, 8)),
            asked: 0,
        }
    }

    /// Four of its changes go. Nothing waits for them.
    fn begins(&mut self, runtime: &mut Runtime<'_>) {
        until(runtime, at_rest);
        self.gate.close();
        for _ in 0..4 {
            assert!(self.goes_on(runtime), "nothing waits yet");
        }
    }

    /// The next change goes to the store as the answer to the last one is
    /// there and not read, or it waits.
    fn goes_on(&mut self, runtime: &mut Runtime<'_>) -> bool {
        self.gate.grant();
        self.asked += 1;
        let client = usize::from(self.asked) % 2;
        let subscribe = subscribe_to(b"t", self.asked);
        runtime
            .packet(self.clients[client].0, 0x82, subscribe)
            .unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        if !runtime.deferred_inputs.is_empty() {
            return false;
        }
        assert_eq!(runtime.inflight.len(), 1 + usize::from(self.asked > 1));
        if self.asked > 1 {
            let other = &mut self.clients[1 - client].1;
            assert_eq!(served_frame(runtime, other).0, 0x90);
        }
        true
    }
}

/// What `starts` begins beside changes that never stop waits for their end, so
/// the next change waits behind it, and `over` says that it goes before that
/// one.
fn goes_among_changes_without_pause<T, U>(
    prepare: impl FnOnce(&mut Runtime<'_>) -> T,
    starts: impl FnOnce(&mut Runtime<'_>, T) -> U,
    over: impl Fn(&Runtime<'_>, &U) -> bool,
) {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let mut flow = WithoutPause::new(runtime, &gate);
        let prepared = prepare(runtime);
        flow.begins(runtime);
        let waiting = starts(runtime, prepared);
        while flow.goes_on(runtime) {
            assert!(flow.asked < 8, "the changes go on beside what waits");
        }
        assert!(!over(runtime, &waiting));
        // The answer to the last change of the group.
        until(runtime, |r| {
            over(r, &waiting) || r.deferred_inputs.is_empty()
        });
        assert!(over(runtime, &waiting), "a change went before it");
        gate.free();
        until(runtime, at_rest);
    });
}

/// A client takes the place of its former session, which had a subscription,
/// among the changes of clients that never stop.
#[test]
fn a_connect_that_ends_a_session_goes_among_changes_without_pause() {
    goes_among_changes_without_pause(
        |runtime| {
            leaves_a_session(runtime, b"newcomer");
            let (generation, socket) = peer(runtime);
            (replaces(runtime, generation, b"newcomer"), socket)
        },
        |runtime, (answer, socket)| {
            waits(runtime, answer);
            socket
        },
        |runtime, _| runtime.lifecycle.is_empty() && !runtime.lifecycle_inflight.is_empty(),
    );
}

/// A client with no session connects among the changes of clients that never
/// stop. It waits for none of them, and none waits for it.
#[test]
fn a_connect_that_ends_no_session_goes_beside_the_changes() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let mut flow = WithoutPause::new(runtime, &gate);
        flow.begins(runtime);
        let (generation, _newcomer) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"newcomer"))
            .unwrap();
        for _ in 0..4 {
            assert!(flow.goes_on(runtime), "a change waited for it");
        }
        until(runtime, |r| r.sessions.contains_key(b"newcomer".as_slice()));
        gate.free();
    });
}

/// A client connects among the changes in flight, and leaves before its CONNECT
/// is sent. They take no other change all the same: it would pass the one that
/// was refused before, which nothing tries until they are answered.
#[test]
fn a_connect_that_is_withdrawn_does_not_open_the_changes_again() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let clients = [b"one", b"two", b"six"].map(|id| qos0_order::client(runtime, id, 8));
        leaves_a_session(runtime, b"newcomer");
        let (newcomer, _socket) = peer(runtime);
        let answer = replaces(runtime, newcomer, b"newcomer");
        until(runtime, at_rest);
        gate.close();
        let subscribes = |runtime: &mut Runtime<'_>, client: usize| {
            let subscribe = subscribe_to(b"t", 1);
            runtime.packet(clients[client].0, 0x82, subscribe).unwrap();
            until(runtime, |r| r.inputs.is_empty());
        };
        subscribes(runtime, 0);
        waits(runtime, answer);
        subscribes(runtime, 1);
        assert_eq!(runtime.deferred_inputs.len(), 1);
        runtime.close(newcomer, "test_close").unwrap();
        until(runtime, |r| r.lifecycle.is_empty());
        assert_eq!(runtime.inflight.len(), 1, "the change is not answered yet");
        subscribes(runtime, 2);
        assert_eq!(runtime.deferred_inputs.len(), 2, "it passes the other");
        gate.grant();
        until(runtime, |r| r.deferred_inputs.is_empty());
        assert_eq!(runtime.inflight.len(), 2, "both go together");
        gate.free();
        until(runtime, at_rest);
    });
}

/// A client asks for a new session, and as many ends of sessions as may wait to
/// be sent again do. That may last: the changes of the others go on together.
#[test]
fn a_connect_that_waits_for_a_place_does_not_part_the_changes() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 129, writer, Hooks::default(), |runtime, _| {
        let mut flow = WithoutPause::new(runtime, &gate);
        leaves_a_session(runtime, b"newcomer");
        let _ends: Vec<_> = (0..LIFECYCLE_LIMITS.places)
            .map(|n| leaves(runtime, format!("leaving-{n}").as_bytes()))
            .collect();
        let (generation, _newcomer) = peer(runtime);
        let answer = replaces(runtime, generation, b"newcomer");
        flow.begins(runtime);
        waits(runtime, answer);
        for _ in 0..4 {
            assert!(flow.goes_on(runtime), "a change waited for nothing");
            assert!(!runtime.lifecycle.is_empty());
        }
        gate.free();
    });
}

/// Every place is taken, and a change waits for one. A place is free as
/// another client asks for a change: the first of the two takes it.
#[test]
fn a_new_change_does_not_take_the_place_of_one_that_waits() {
    let places = mqttiumd_core::owner::MAX_CHANGES_TOGETHER;
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 129, writer, Hooks::default(), |runtime, _| {
        let clients: Vec<_> = (0..places + 2)
            .map(|n| qos0_order::client(runtime, format!("client-{n}").as_bytes(), 8))
            .collect();
        until(runtime, at_rest);
        gate.close();
        let asks = |runtime: &mut Runtime<'_>, client: usize| {
            let generation = clients[client].0;
            runtime
                .packet(generation, 0x82, subscribe_to(b"t", 1))
                .unwrap();
        };
        let line = |runtime: &Runtime<'_>| -> Vec<_> {
            let line = runtime.deferred_inputs.iter();
            line.filter_map(input_connection).collect()
        };
        // The first is answered, and nobody has read it.
        asks(runtime, 0);
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        gate.grant();
        for client in 1..=places {
            asks(runtime, client);
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
        }
        assert_eq!(line(runtime), [clients[places].0]);
        runtime.writer_results().unwrap();
        asks(runtime, places + 1);
        until(runtime, |r| r.inputs.is_empty());
        assert_eq!(line(runtime), [clients[places + 1].0]);
        gate.free();
        until(runtime, at_rest);
    });
}

/// The deadline `token` ends now.
fn ends(runtime: &mut Runtime<'_>, token: DeadlineToken) {
    let now = LogicalTime::new(0);
    runtime.queue(Input::Deadline { token, now }).unwrap();
    runtime.drain_inputs().unwrap();
}

/// A retained message whose first command was fenced is sent again among the
/// changes of clients that never stop.
#[test]
fn a_retained_message_sent_again_goes_among_changes_without_pause() {
    goes_among_changes_without_pause(
        |runtime| {
            let (publisher, socket) = qos0_order::client(runtime, b"publisher", 8);
            fenced_retained::step_retained(runtime, publisher, b"kept", b"value");
            fenced_retained::fence_pending_retained(runtime);
            let mut kept = runtime.timers.keys();
            let token = kept.find(|token| runtime.owner.retained_kept_until(*token));
            (token.expect("kept until its delay ends"), socket)
        },
        |runtime, (token, socket)| {
            ends(runtime, token);
            (token, socket)
        },
        |runtime, (token, _)| !runtime.owner.retained_kept_until(*token),
    );
}

/// `client` leaves, and the first command of the end of its session is fenced:
/// it is to be sent again at the deadline returned.
fn leaves(runtime: &mut Runtime<'_>, client: &[u8]) -> (DeadlineToken, TcpStream) {
    let expiry = SessionExpiry::After(60);
    let (generation, socket) = external_release::connected(runtime, client, expiry);
    let cached = runtime.sessions[client].clone();
    let observed_at = runtime.session_now().unwrap();
    let end = Input::DetachSession {
        connection: ConnectionKey {
            session: cached.id,
            generation,
        },
        opened_by: cached.opened_by,
        expiry,
        observed_at,
    };
    let known: Vec<_> = runtime.timers.keys().collect();
    fenced_end::step(runtime, end);
    fenced_end::fence_pending_end(runtime);
    let mut live = runtime.timers.keys().filter(|token| !known.contains(token));
    let token = live.find(|token| runtime.owner.lifecycle_deadline_is_live(*token));
    (token.expect("kept until its delay ends"), socket)
}

/// The end of a session with subscriptions whose first command was fenced is
/// sent again among the changes of clients that never stop.
#[test]
fn a_session_end_sent_again_goes_among_changes_without_pause() {
    goes_among_changes_without_pause(
        |runtime| {
            fenced_end::fenced_with_subscriptions(runtime);
            // Its deadline leaves the box.
            runtime.dispatch().unwrap();
            let mut kept = runtime.timers.keys();
            let token = kept.find(|token| runtime.owner.lifecycle_deadline_is_live(*token));
            token.expect("kept until its delay ends")
        },
        |runtime, token| {
            ends(runtime, token);
            token
        },
        |runtime, token| !runtime.owner.lifecycle_deadline_is_live(*token),
    );
}

/// Five clients subscribe while a CONNECT that ends a session waits, and one
/// more comes.
/// The first of the five gives way to the first CONNECT, then the five go
/// together: the second CONNECT waits for them, and does not part them.
#[test]
fn a_client_that_waits_does_not_part_the_changes_of_the_line() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let mut clients: Vec<_> = (0..6)
            .map(|n| qos0_order::client(runtime, format!("client-{n}").as_bytes(), 8))
            .collect();
        for newcomer in [b"newcomer-0", b"newcomer-1"] {
            leaves_a_session(runtime, newcomer);
        }
        let mut newcomers = [peer(runtime), peer(runtime)];
        let first = replaces(runtime, newcomers[0].0, b"newcomer-0");
        let second = replaces(runtime, newcomers[1].0, b"newcomer-1");
        until(runtime, at_rest);
        gate.close();
        let subscribes = |runtime: &mut Runtime<'_>, of: &[(ConnectionGeneration, TcpStream)]| {
            for (client, _) in of {
                runtime
                    .packet(*client, 0x82, subscribe_to(b"t", 1))
                    .unwrap();
            }
            until(runtime, |r| r.inputs.is_empty());
        };
        subscribes(runtime, &clients[..1]);
        waits(runtime, first);
        subscribes(runtime, &clients[1..]);
        assert_eq!(runtime.deferred_inputs.len(), 5);
        gate.grant();
        until(runtime, |r| {
            r.lifecycle_inflight.len() == 1 && r.owner.outbox_is_empty()
        });
        assert_eq!(runtime.deferred_inputs.len(), 5);
        waits(runtime, second);
        gate.grant();
        // The second CONNECT cannot go before the store answers them.
        until(runtime, |r| r.deferred_inputs.is_empty());
        assert_eq!(runtime.inflight.len(), 5, "the group was parted");
        gate.free();
        for (_, client) in &mut clients {
            assert_eq!(served_frame(runtime, client).0, 0x90);
        }
        for (_, client) in &mut newcomers {
            assert_eq!(served_frame(runtime, client).0, 0x20);
        }
    });
}

/// Clients take the place of their former sessions without a pause. A change
/// that waits lets those that are
/// ready go before it, together and once: the next one goes behind it.
#[test]
fn a_change_gives_way_once_to_clients_that_connect_without_pause() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let clients = [b"one", b"two"].map(|id| qos0_order::client(runtime, id, 8));
        let ids = [b"newcomer-0", b"newcomer-1", b"newcomer-2"];
        for newcomer in ids {
            leaves_a_session(runtime, newcomer);
        }
        let newcomers = [peer(runtime), peer(runtime), peer(runtime)];
        let [first, second, third] = [0, 1, 2].map(|n| replaces(runtime, newcomers[n].0, ids[n]));
        until(runtime, at_rest);
        gate.close();
        let subscribes = |runtime: &mut Runtime<'_>, client: usize| {
            let subscribe = subscribe_to(b"t", 1);
            runtime.packet(clients[client].0, 0x82, subscribe).unwrap();
            until(runtime, |r| r.inputs.is_empty());
        };
        subscribes(runtime, 0);
        waits(runtime, first);
        waits(runtime, second);
        subscribes(runtime, 1);
        // One step in a pass: the pass that sends them ends before the change
        // is tried.
        runtime.limits.drain_steps = 1;
        gate.grant();
        until(runtime, |r| r.lifecycle_inflight.len() == 2);
        assert!(runtime.inflight.is_empty(), "both go before it");
        waits(runtime, third);
        gate.grant();
        until(runtime, |r| {
            r.lifecycle.is_empty() || !r.inflight.is_empty()
        });
        assert_eq!(runtime.inflight.len(), 1, "the change waits again");
        assert!(runtime.lifecycle_inflight.is_empty());
        gate.free();
        until(runtime, at_rest);
    });
}
