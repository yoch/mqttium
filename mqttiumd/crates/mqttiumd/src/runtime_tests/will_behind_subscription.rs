//! A client that returns while its Will is still stored waits for that
//! Will, and the subscribers of the Will return at the same time, as after
//! a power cut. A subscription changes the routes, which the command of the
//! Will names: the Will is not refused for it and the client is answered
//! within its CONNECT deadline. Nor do clients that subscribe without pause
//! hold a Will or a session command, or many Wills hold the others: each
//! waits for one turn of the others. On the real writer and store.
use super::*;

const TOPIC: &[u8] = b"atelier/sensor/status";

/// The SUBSCRIBE `id` of `topic`.
pub(super) fn subscribe_to(topic: &[u8], id: u16) -> Vec<u8> {
    let [high, low] = id.to_be_bytes();
    let mut body = vec![high, low, 0, 0, topic.len() as u8];
    body.extend_from_slice(topic);
    body.push(1);
    body
}

/// A SUBSCRIBE of an MQTT 3.1.1 client that the broker refuses: that of a
/// shared subscription that lacks its filter.
pub(super) fn refused_subscribe() -> Vec<u8> {
    let filter = b"$share/group";
    let mut body = vec![0, 1, 0, filter.len() as u8];
    body.extend_from_slice(filter);
    body.push(1);
    body
}

/// The SUBSCRIBE `id` of the topic of the Will.
fn subscribe(id: u16) -> Vec<u8> {
    subscribe_to(TOPIC, id)
}

/// A Will left by `sensor`, whose connection was lost, owed to nobody yet.
fn lost_sensor(runtime: &mut Runtime<'_>) {
    lost(runtime, b"sensor");
}

/// A Will left by `client`, whose connection was lost.
fn lost(runtime: &mut Runtime<'_>, client: &[u8]) {
    let (dying, _dying_client) = with_a_will(runtime, client);
    runtime.close(dying, "test_close").unwrap();
}

/// `client`, connected with a Will.
fn with_a_will(runtime: &mut Runtime<'_>, client: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (dying, mut dying_client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..will_connect(client, SessionExpiry::After(600))
    };
    runtime.connect(dying, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut dying_client).0, 0x20);
    (dying, dying_client)
}

/// `sensor` returns: its connection, once its CONNECT waits for its Will.
fn returned_sensor(runtime: &mut Runtime<'_>) -> TcpStream {
    let (again, client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..will_connect(b"sensor", SessionExpiry::After(600))
    };
    runtime.connect(again, connect).unwrap();
    until(runtime, |r| {
        r.will_connects
            .get(&again)
            .is_some_and(|waiting| waiting.reported_pending)
    });
    client
}

fn accepted(runtime: &mut Runtime<'_>, client: &mut TcpStream) {
    let (first, body) = served_frame(runtime, client);
    assert_eq!(
        (first, &body[..2]),
        (0x20, [1, 0].as_slice()),
        "the client that waited for its Will is refused; the Wills: {:?}",
        runtime.owner.will_status()
    );
}

/// The Will is read, a subscription arrives, and only then does the page of
/// the Will reach the owner.
#[test]
fn a_subscription_during_the_read_of_a_will_refuses_neither_the_will_nor_its_client() {
    with_runtime(128, |runtime, _| {
        let (subscriber, mut receiving) = connected(runtime, b"dashboard");
        lost_sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        until(runtime, |r| !r.test_controls.held_results.is_empty());
        let mut sensor = returned_sensor(runtime);
        runtime.packet(subscriber, 0x82, subscribe(1)).unwrap();
        let page = runtime.test_controls.held_results.pop().unwrap();
        runtime.inputs.push_back(page);
        runtime.drain_inputs().unwrap();
        accepted(runtime, &mut sensor);
        // The subscription went first: the Will waited for it.
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
    });
}

/// The page of a Will finds the box of effects full: it is tried again as soon
/// as the box is handed on, whatever becomes of these effects, and the Will goes.
#[test]
fn a_will_without_room_in_the_box_goes_once_it_empties() {
    with_runtime(128, |runtime, _| {
        let (filler, _pinging) = connected(runtime, b"filler");
        lost_sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty()
                && r.lifecycle_inflight.is_empty()
                && r.inflight.is_empty()
        });
        let page = runtime.test_controls.held_results.pop().unwrap();
        runtime.inputs.push_back(page);
        requested_release_wake::fill_the_box(runtime, filler);
        runtime.test_controls.hold_effects = true;
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.deferred_inputs.holds_will_page(),
            "there was room in the box"
        );
        assert_eq!(runtime.deferred_inputs.retries(), 0);
        runtime.test_controls.hold_effects = false;
        assert_ne!(runtime.dispatch_returning_accepted().unwrap(), 0);
        assert_eq!(
            runtime.deferred_inputs.retries(),
            1,
            "nothing tries it again"
        );
        until(runtime, |r| {
            let status = r.owner.will_status();
            !r.owner.will_discovery_owed() && !status.reading && !status.admission_pending
        });
        assert!(runtime.owner.will_retry().is_none(), "the Will was put off");
    });
}

/// Two subscriptions arrive while a Will is read: the first goes beside the
/// read, the second goes behind the Will.
#[test]
fn one_subscription_alone_goes_before_a_will_that_is_read() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let (subscriber, _receiving) = qos0_order::client(runtime, b"dashboard", 8);
        lost_sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty()
                && r.lifecycle_inflight.is_empty()
                && r.inflight.is_empty()
        });
        gate.close();
        for id in 1..=2 {
            runtime.packet(subscriber, 0x82, subscribe(id)).unwrap();
        }
        until(runtime, |r| left(r) == 1);
        let page = runtime.test_controls.held_results.pop().unwrap();
        runtime.inputs.push_back(page);
        pump(runtime);
        assert!(!runtime.owner.will_status().admission_pending);
        // The answer of the first.
        gate.grant();
        until(runtime, |r| {
            r.owner.will_status().admission_pending && left(r) == 0
        });
        let (will, _) = runtime.owner.will_dispatch().expect("the Will");
        assert!(
            (runtime.inflight.values()).any(|id| drawn_before(*id) > drawn_before(will)),
            "both subscriptions went before the Will"
        );
        gate.free();
        until(runtime, |r| left(r) == 0 && r.inflight.is_empty());
        assert!(runtime.owner.will_retry().is_none(), "the Will was refused");
    });
}

/// The change of a client is with the store as the page of a Will comes, and
/// another client subscribes: its change goes behind the Will, not with the
/// first one.
#[test]
fn no_change_joins_a_group_that_a_page_waits_for() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let clients = [b"one", b"two"].map(|id| qos0_order::client(runtime, id, 8));
        lost_sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty()
                && r.lifecycle_inflight.is_empty()
                && r.inflight.is_empty()
        });
        gate.close();
        runtime.packet(clients[0].0, 0x82, subscribe(1)).unwrap();
        until(runtime, |r| !r.inflight.is_empty());
        let page = runtime.test_controls.held_results.pop().unwrap();
        runtime.inputs.push_back(page);
        until(runtime, |r| r.deferred_inputs.holds_will_page());
        runtime.packet(clients[1].0, 0x82, subscribe(1)).unwrap();
        until(runtime, |r| r.inputs.is_empty());
        assert_eq!(left(runtime), 1, "it joined the first");
        gate.grant();
        until(runtime, |r| {
            r.owner.will_status().admission_pending && left(r) == 0
        });
        let (will, _) = runtime.owner.will_dispatch().expect("the Will");
        assert!(
            (runtime.inflight.values()).any(|id| drawn_before(*id) > drawn_before(will)),
            "both changes went before the Will"
        );
        gate.free();
        until(runtime, |r| left(r) == 0 && r.inflight.is_empty());
    });
}

/// The SUBSCRIBE packets that wait.
fn left(runtime: &Runtime<'_>) -> usize {
    (runtime.inputs.all().chain(runtime.deferred_inputs.iter()))
        .filter(|input| {
            matches!(
                input,
                Input::Packet {
                    packet: InboundPacket::Subscribe { .. },
                    ..
                }
            )
        })
        .count()
}

/// Serves the runtime until no SUBSCRIBE waits and the store has nothing left to
/// answer. A slow store may take its time: this fails once nothing has moved for
/// `PATIENCE`, and says whether an answer was still awaited then.
#[track_caller]
fn until_the_line_is_done(runtime: &mut Runtime<'_>) {
    let line = left(runtime);
    let mut rest = (line, runtime.inflight.len());
    let mut moved = Instant::now();
    while rest != (0, 0) {
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
        let now = (left(runtime), runtime.inflight.len());
        if now != rest {
            rest = now;
            moved = Instant::now();
        }
        assert!(
            moved.elapsed() < PATIENCE,
            "nothing moved for {PATIENCE:?}: {} of {line} changes left the line, {} commands are with the store; {}",
            line - rest.0,
            rest.1,
            runtime.rest_report()
        );
    }
}

/// Subscribers in a long line, each served as soon as the store has
/// answered the one before: the client that waits for its Will is answered
/// before the end of the line, and the line goes on to its end. The line
/// comes once the Will is being read, or before.
fn a_line_of_subscriptions(read: bool) {
    const LINE: u16 = 200;
    with_runtime(1024, |runtime, _| {
        let (subscriber, mut receiving) = connected(runtime, b"dashboard");
        lost_sensor(runtime);
        if read {
            runtime.test_controls.hold_will_page = true;
            until(runtime, |r| !r.test_controls.held_results.is_empty());
        } else {
            until(runtime, |r| !r.lifecycle_inflight.is_empty());
        }
        for id in 1..=LINE {
            runtime.packet(subscriber, 0x82, subscribe(id)).unwrap();
        }
        let mut sensor = returned_sensor(runtime);
        assert!(left(runtime) > usize::from(LINE) / 2);
        if let Some(page) = runtime.test_controls.held_results.pop() {
            runtime.inputs.push_back(page);
        }
        accepted(runtime, &mut sensor);
        assert!(
            left(runtime) != 0,
            "the Will waited for the end of the line of subscriptions"
        );
        until_the_line_is_done(runtime);
        let mut answered = 0;
        while answered < LINE {
            answered += u16::from(served_frame(runtime, &mut receiving).0 == 0x90);
        }
    });
}

#[test]
fn a_line_of_subscriptions_does_not_hold_a_will_and_its_client() {
    a_line_of_subscriptions(true);
}

#[test]
fn a_line_of_subscriptions_does_not_hold_the_read_of_a_will() {
    a_line_of_subscriptions(false);
}

/// The store is slow, and the end of a session is answered once a whole line
/// of changes waits. The read of its Will waits for the change that goes then
/// and for one more at most, however long a commit takes.
#[test]
fn the_read_of_a_will_waits_for_one_change_of_the_line() {
    const LINE: usize = 200;
    for longer in [0, 2, 5].map(Duration::from_millis) {
        let gate = Arc::new(TurnGate::default());
        let writer = TestWriter::DurableGated(Arc::clone(&gate));
        with_runtime_sessions(1024, 128, writer, Hooks::default(), |runtime, _| {
            let (subscriber, _receiving) = connected(runtime, b"dashboard");
            let (sensor, _lost) = with_a_will(runtime, b"sensor");
            // The read made at the start is answered.
            until(runtime, |r| {
                !r.owner.will_discovery_owed() && !r.owner.will_status().reading
            });
            gate.close();
            gate.slow_down(longer);
            runtime.close(sensor, "test_close").unwrap();
            until(runtime, |r| !r.lifecycle_inflight.is_empty());
            for id in 1..=LINE as u16 {
                runtime.packet(subscriber, 0x82, subscribe(id)).unwrap();
            }
            // The first goes beside the end of the session.
            until(runtime, |r| r.deferred_inputs.len() == LINE - 1);
            gate.free();
            until(runtime, |r| r.owner.will_status().reading);
            let gone = LINE - left(runtime);
            // One beside the end of the session, and the two that may go before.
            assert!(
                gone <= 3,
                "{gone} changes went before the read, {longer:?} more a commit"
            );
            let (again, mut client) = peer(runtime);
            let connect = will_connect(b"sensor", SessionExpiry::After(600));
            runtime.connect(again, connect).unwrap();
            accepted(runtime, &mut client);
            until_the_line_is_done(runtime);
        });
    }
}

/// A client whose SUBSCRIBE the broker refuses, and which reads nothing more: no
/// command goes to the store for it, and its answer is never written. The Wills
/// are held, as while the broker starts, and are still to be read.
fn with_a_silent_client(
    test: impl FnOnce(
        &mut Runtime<'_>,
        &TurnGate,
        ConnectionGeneration,
        &std::sync::mpsc::Receiver<net::Write>,
    ),
) {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        runtime.owner.set_will_gated(true);
        let (silent, mut client) = peer(runtime);
        let connect = codec::Connect {
            version: codec::Version::V311,
            keep_alive: 0,
            ..connect_packet(b"silent")
        };
        runtime.connect(silent, connect).unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        let (lane, answers) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        let _output = std::mem::replace(
            &mut runtime.peers.get_mut(&silent).unwrap().io.outgoing,
            lane.into(),
        );
        test(runtime, &gate, silent, &answers);
    });
}

/// Whether the broker has read the Wills that are owed, and none is with the
/// store.
fn wills_are_read(runtime: &Runtime<'_>) -> bool {
    let status = runtime.owner.will_status();
    !runtime.owner.will_discovery_owed() && !status.reading && !status.admission_pending
}

/// The read of a Will stands behind a SUBSCRIBE that the broker refuses, which
/// waited for the end of a session with subscriptions, and its client reads
/// nothing more. The read goes after it at once, on a broker that has nothing
/// else to do.
#[test]
fn the_read_of_a_will_goes_after_a_packet_that_needs_no_command() {
    with_a_silent_client(|runtime, gate, silent, answers| {
        runtime.owner.set_will_gated(false);
        let (leaving, _left) = will_beside_session_ends::receiver(runtime, b"leaving");
        let (sensor, _lost) = with_a_will(runtime, b"sensor");
        // The read made at the start is answered.
        until(runtime, wills_are_read);
        gate.close();
        for connection in [leaving, sensor] {
            runtime.close(connection, "test_close").unwrap();
        }
        until(runtime, |r| r.lifecycle_inflight.len() == 2);
        runtime.packet(silent, 0x82, refused_subscribe()).unwrap();
        until(runtime, |r| r.deferred_inputs.len() == 1);
        gate.free();
        until(runtime, |r| {
            r.lifecycle_inflight.is_empty() && wills_are_read(r)
        });
        assert_eq!(answers.try_iter().count(), 1, "the answers of the client");
    });
}

/// The read of the Wills that a broker makes as it starts finds none. It stands
/// behind that same SUBSCRIBE, which waited for the end of a session with
/// subscriptions, and the change of another client behind both. The change goes
/// after the read, on a broker that has nothing else to do: neither the packet
/// nor the read brings an answer that would have it tried again.
#[test]
fn a_change_goes_after_a_read_that_finds_no_will() {
    with_a_silent_client(|runtime, gate, silent, _| {
        let (other, mut receiving) = connected(runtime, b"other");
        let (leaving, _left) = will_beside_session_ends::receiver(runtime, b"leaving");
        assert!(runtime.owner.will_discovery_owed());
        gate.close();
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| !r.lifecycle_inflight.is_empty());
        runtime.packet(silent, 0x82, refused_subscribe()).unwrap();
        until(runtime, |r| r.deferred_inputs.len() == 1);
        runtime.last_will_scan -= Duration::from_secs(1);
        runtime.owner.set_will_gated(false);
        until(runtime, |r| r.deferred_inputs.len() == 2);
        assert!(matches!(
            runtime.deferred_inputs.back(),
            Some(Input::DiscoverWills)
        ));
        runtime.packet(other, 0x82, subscribe(1)).unwrap();
        until(runtime, |r| r.deferred_inputs.len() == 3);
        gate.free();
        until(runtime, |r| {
            r.lifecycle_inflight.is_empty() && wills_are_read(r) && r.inflight.is_empty()
        });
        assert_eq!(left(runtime), 0, "nothing tries the change again");
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
    });
}

/// The page of a Will waits for the change of a client, and the change of
/// another one behind it. A reload begins: no Will goes until it ends, and the
/// page brings no answer of the store. The change behind it does not wait.
#[test]
fn a_change_goes_after_a_page_whose_will_does_not() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let (one, _receiving) = qos0_order::client(runtime, b"one", 8);
        let (two, mut receiving) = qos0_order::client(runtime, b"two", 8);
        lost_sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty()
                && r.lifecycle_inflight.is_empty()
                && r.inflight.is_empty()
        });
        gate.close();
        runtime.packet(one, 0x82, subscribe(1)).unwrap();
        until(runtime, |r| !r.inflight.is_empty());
        let page = runtime.test_controls.held_results.pop().unwrap();
        runtime.inputs.push_back(page);
        until(runtime, |r| r.deferred_inputs.holds_will_page());
        runtime.packet(two, 0x82, subscribe(1)).unwrap();
        until(runtime, |r| r.inputs.is_empty());
        assert_eq!(left(runtime), 1, "it joined the first");
        runtime.owner.set_will_gated(true);
        gate.free();
        until(runtime, |r| {
            !r.deferred_inputs.holds_will_page() && r.inputs.is_empty() && r.inflight.is_empty()
        });
        assert!(!runtime.owner.will_status().admission_pending);
        assert_eq!(left(runtime), 0, "nothing tries the change again");
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        // The reload ends: the Will goes.
        runtime.owner.set_will_gated(false);
        until(runtime, wills_are_read);
        assert!(runtime.owner.will_retry().is_none(), "the Will was put off");
    });
}

/// Two clients subscribe without pause: one of them always waits when the
/// store answers the other. What `ask` starts after `prepare` is done,
/// `served` says, long before the end of their subscriptions; and these go
/// on, each client in its turn. How many came in between.
pub(super) fn beside_endless_subscriptions<T>(
    prepare: impl FnOnce(&mut Runtime<'_>) -> T,
    ask: impl FnOnce(&mut Runtime<'_>, &T),
    served: impl Fn(&Runtime<'_>, &T) -> bool,
) -> u16 {
    const LIMIT: u16 = 200;
    let mut between = 0;
    with_runtime(1024, |runtime, _| {
        let mut subscribers = [
            qos0_order::client(runtime, b"one", 8),
            qos0_order::client(runtime, b"two", 8),
        ];
        let waiting = prepare(runtime);
        let turn = |id: u16| usize::from(id) % 2;
        let mut sent = 0;
        let mut subscribing = |runtime: &mut Runtime<'_>| {
            while left(runtime) < 2 {
                sent += 1;
                let generation = subscribers[turn(sent)].0;
                runtime
                    .packet(generation, 0x82, subscribe_to(b"other", sent))
                    .unwrap();
            }
            sent
        };
        // From the third on, each replaces the one before of its client.
        while subscribing(runtime) < 8 {
            pump(runtime);
        }
        let before = subscribing(runtime);
        ask(runtime, &waiting);
        while !served(runtime, &waiting) {
            let sent = subscribing(runtime);
            assert!(sent < LIMIT, "{sent} subscriptions went before it");
            pump(runtime);
        }
        let last = subscribing(runtime);
        between = last - before;
        until_the_line_is_done(runtime);
        for id in 1..=last {
            let (first, body) = served_frame(runtime, &mut subscribers[turn(id)].1);
            assert_eq!((first, &body[..2]), (0x90, id.to_be_bytes().as_slice()));
        }
    });
    between
}

/// Whether `client` has `count` packets to read, all as long as the first.
fn received(client: &TcpStream, count: usize) -> bool {
    let mut bytes = [0; 4096];
    client.set_nonblocking(true).unwrap();
    let read = client.peek(&mut bytes).unwrap_or(0);
    client.set_nonblocking(false).unwrap();
    read != 0 && read == count * (2 + usize::from(bytes[1]))
}

/// Whether `client` has something to read.
fn answered(client: &TcpStream) -> bool {
    client.set_nonblocking(true).unwrap();
    let answered = client.peek(&mut [0]).is_ok_and(|bytes| bytes != 0);
    client.set_nonblocking(false).unwrap();
    answered
}

#[test]
fn clients_that_subscribe_without_pause_hold_no_open() {
    beside_endless_subscriptions(
        peer,
        |runtime, (generation, _)| {
            let newcomer = connect_packet(b"newcomer");
            runtime.connect(*generation, newcomer).unwrap();
        },
        |_, (_, client)| answered(client),
    );
}

#[test]
fn clients_that_subscribe_without_pause_hold_no_disconnect() {
    beside_endless_subscriptions(
        |runtime| {
            let client = connected(runtime, b"leaving");
            (client, runtime.sessions[b"leaving".as_slice()].id)
        },
        |runtime, ((leaving, _), _)| runtime.packet(*leaving, 0xe0, Vec::new()).unwrap(),
        |runtime, (_, session)| runtime.owner.connection_of(*session).is_none(),
    );
}

#[test]
fn clients_that_subscribe_without_pause_hold_no_will() {
    beside_endless_subscriptions(
        |runtime| {
            let (subscriber, mut receiving) = connected(runtime, b"dashboard");
            runtime.packet(subscriber, 0x82, subscribe(1)).unwrap();
            assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
            receiving
        },
        |runtime, _| lost_sensor(runtime),
        |_, receiving| answered(receiving),
    );
}

/// A Will with too many receivers is put off, and read again by each pass.
/// Behind it are more Wills than a page holds: the next page is read as soon
/// as this one is answered, not after the delay between two passes, which here
/// is longer than the test. Their receiver has them all meanwhile.
#[test]
fn a_will_put_off_does_not_slow_the_others_among_subscriptions_without_pause() {
    const WILLS: usize = mqttiumd_contract::will::MAX_WILLS_READ as usize + 8;
    ADMISSION_TARGETS.with(|targets| targets.set(Some(will_fanout_reconnect::LIMIT)));
    beside_endless_subscriptions(
        |runtime| {
            let destinations = will_fanout_reconnect::deferred_will(runtime);
            let (watcher, mut watching) = qos0_order::client(runtime, b"watcher", 8);
            let mut at_qos0 = subscribe(1);
            *at_qos0.last_mut().unwrap() = 0;
            runtime.packet(watcher, 0x82, at_qos0).unwrap();
            assert_eq!(served_frame(runtime, &mut watching).0, 0x90);
            runtime.owner.set_will_gated(true);
            for n in 0..WILLS {
                lost(runtime, format!("sensor-{n}").as_bytes());
            }
            until(runtime, |r| {
                r.closing_facts() == 0 && r.lifecycle_inflight.is_empty()
            });
            (watching, destinations)
        },
        |runtime, _| {
            assert!(runtime.owner.will_retry().is_some(), "no Will is put off");
            let asked = crate::mono::now();
            runtime.last_will_scan = runtime.started;
            runtime.owner.set_will_gated(false);
            until(runtime, |r| r.last_will_scan >= asked);
            runtime.last_will_scan = crate::mono::now() + Duration::from_secs(3600);
        },
        |_, (watching, _)| received(watching, WILLS),
    );
    ADMISSION_TARGETS.with(|targets| targets.set(None));
}

/// A client returns behind its own Will, which is put off. The next pass
/// over the Wills has to wait, and holds no session command meanwhile, each
/// subscription owing one more read.
#[test]
fn a_will_put_off_holds_no_session_command_among_subscriptions_without_pause() {
    ADMISSION_TARGETS.with(|targets| targets.set(Some(will_fanout_reconnect::LIMIT)));
    let between = beside_endless_subscriptions(
        |runtime| {
            let destinations = will_fanout_reconnect::deferred_will(runtime);
            let (again, waiting) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                clean_start: true,
                ..connect_packet(b"presence")
            };
            runtime.connect(again, connect).unwrap();
            until(runtime, |r| {
                r.will_connects
                    .get(&again)
                    .is_some_and(|waiting| waiting.reported_pending)
            });
            (peer(runtime), waiting, destinations)
        },
        |runtime, ((newcomer, _), ..)| {
            until(runtime, |r| !r.owner.will_status().reading);
            // The pace of the passes, for as long as the test.
            runtime.last_will_scan = crate::mono::now() + Duration::from_secs(3600);
            let connect = connect_packet(b"newcomer");
            runtime.connect(*newcomer, connect).unwrap();
        },
        // Not once the client has it: the thread that sends it takes its time,
        // and more subscriptions would be counted.
        |runtime, ((newcomer, _), ..)| runtime.peers[newcomer].connected,
    );
    ADMISSION_TARGETS.with(|targets| targets.set(None));
    // Three as a rule, up to nine when the threads are slow. Held, it would see
    // all of them go.
    assert!(
        between <= 20,
        "{between} subscriptions went before the CONNECT"
    );
}

/// The writer has no room left for one more answer when a change waits, and
/// the read of a Will behind it: the read is asked for once, and the answers
/// that give the room back are applied. Both go then.
#[test]
fn a_read_without_room_stops_the_line_of_subscriptions_until_room_returns() {
    with_runtime(128, |runtime, _| {
        let (subscriber, _receiving) = connected(runtime, b"dashboard");
        runtime.owner.set_will_gated(true);
        lost_sensor(runtime);
        until(runtime, |r| {
            r.owner.will_discovery_owed() && r.lifecycle_inflight.is_empty()
        });
        for id in 1..=2 {
            runtime.packet(subscriber, 0x82, subscribe(id)).unwrap();
        }
        until(runtime, |r| left(r) == 1 && !r.inflight.is_empty());
        // The last pass over the Wills is long over.
        runtime.last_will_scan -= Duration::from_secs(1);
        runtime.owner.set_will_gated(false);
        FORCE_REPLY_ROOM.with(|room| room.set(Some(0)));
        until(runtime, |r| r.inflight.is_empty());
        for _ in 0..20 {
            pump(runtime);
        }
        let reads = |r: &Runtime<'_>| {
            let asked = r.control_inputs.iter().chain(r.deferred_inputs.iter());
            asked.filter(|i| matches!(i, Input::DiscoverWills)).count()
        };
        assert_eq!((reads(runtime), left(runtime)), (1, 1));
        assert!(runtime.owner.will_discovery_owed());
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        runtime.reply_room_returned().unwrap();
        until(runtime, |r| {
            left(r) == 0 && r.inflight.is_empty() && !r.owner.will_discovery_owed()
        });
    });
}

/// The end of a session waits for a change that is with the store, and the
/// next change waits for both. The box of 64 effects holds 17 for a client that
/// did not read, and whose transport has ended since. The next pass finds that
/// out as the change that waits gives way: it hands the box on, to make room
/// for the session end, and the close of the lost client takes the turn of the
/// change. It is refused, as the session end has no answer yet, and it is not
/// tried again for the same wake.
#[test]
fn a_subscription_that_gives_way_may_be_served_by_the_close_of_a_client() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let renewed = runtime.owner.renew_box(
            &mut runtime._authority,
            NonZeroUsize::new(64).unwrap(),
            NonZeroU32::new(65_536).unwrap(),
        );
        assert!(renewed.is_ok(), "{renewed:?}");
        let (first, mut receiving) = qos0_order::client(runtime, b"first", 8);
        let (other, mut other_receiving) = qos0_order::client(runtime, b"other", 8);
        let ends = SessionExpiry::OnDisconnect;
        let (leaving, mut left) = external_release::connected(runtime, b"leaving", ends);
        // Its end changes the routes: it waits for the change before it.
        runtime.packet(leaving, 0x82, subscribe(1)).unwrap();
        assert_eq!(served_frame(runtime, &mut left).0, 0x90);
        let (slow, _slow) = qos0_order::client(runtime, b"slow", 8);
        until(runtime, |r| {
            r.frames.is_empty() && !r.owner.will_discovery_owed()
        });
        gate.close();
        runtime.packet(first, 0x82, subscribe(1)).unwrap();
        until(runtime, |r| {
            !r.inflight.is_empty() && r.owner.outbox_is_empty()
        });
        runtime.close(leaving, "test_close").unwrap();
        runtime.drain_inputs().unwrap();
        runtime.packet(other, 0x82, subscribe(2)).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.deferred_inputs.len(), 1, "it joined the first");
        runtime.peers[&slow].io.hold_output(true);
        // A frame of it that is not written: its close drains the inputs.
        runtime.packet(slow, 0xc0, Vec::new()).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(runtime.frames_of(slow));
        let output = &runtime.peers[&slow].io;
        while output
            .try_send_outgoing(reply_permits::unreported())
            .is_ok()
        {}
        for _ in 0..17 {
            runtime.packet(slow, 0xc0, Vec::new()).unwrap();
        }
        runtime.drain_inputs().unwrap();
        runtime.peers[&slow].io.close();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&slow].io.is_finished() {
            assert!(Instant::now() < deadline, "the transport ends");
            thread::sleep(Duration::from_millis(1));
        }
        // The first change is answered. The step of that answer wakes the line,
        // and leaves in the box what is for the lost client. Another input that
        // is due may go before it.
        gate.grant();
        runtime.writer_results().unwrap();
        runtime.test_controls.hold_effects = true;
        let steps = std::mem::replace(&mut runtime.limits.drain_steps, 1);
        let deadline = Instant::now() + PATIENCE;
        while runtime.deferred_inputs.retries() == 0 {
            assert!(Instant::now() < deadline, "the answer wakes the line");
            runtime.drain_inputs().unwrap();
        }
        runtime.limits.drain_steps = steps;
        runtime.test_controls.hold_effects = false;
        let lost =
            |r: &Runtime<'_>| (r.peers.get(&slow)).is_none_or(|peer| peer.retire_code().is_some());
        let state = format!(
            "lost={} free={} {}",
            lost(runtime),
            runtime.owner.outbox().free_slots(),
            runtime.rest_report()
        );
        assert!(runtime.owner.outbox().free_slots() <= 64 - 17, "{state}");
        assert!(!lost(runtime) && !runtime.lifecycle.is_empty(), "{state}");
        assert!(runtime.head_lets_others_go(), "{state}");
        DEFERRED_RETRIES_REFUSED.with(|refused| refused.set(0));
        runtime.drain_inputs().unwrap();
        assert!(lost(runtime), "the box was not handed on: {state}");
        // The close used the wake that the pass had seen before it gave way.
        assert_eq!(
            DEFERRED_RETRIES_REFUSED.with(std::cell::Cell::get),
            1,
            "the change that waits was tried twice for one wake"
        );
        gate.free();
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        assert_eq!(served_frame(runtime, &mut other_receiving).0, 0x90);
        until(runtime, |r| {
            r.lifecycle.is_empty() && r.lifecycle_inflight.is_empty()
        });
    });
}

/// The operations the owner drew before `operation`, of any kind.
fn drawn_before(operation: OperationId) -> u64 {
    operation.sequence().get()
}

/// `until` for a condition on the commands in flight. A pass hands to the
/// writer last what it planned: `condition` sees each command before its
/// answer is read, whatever the speed of the writer.
#[track_caller]
fn until_seen(runtime: &mut Runtime<'_>, command: &str, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(Instant::now() < deadline, "{command} never seen in flight");
        runtime.test_controls.hold_effects = true;
        pump(runtime);
        runtime.test_controls.hold_effects = false;
        runtime.dispatch().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

/// Wills go page after page, all due at once, to nobody. A message, a
/// subscription, its end, a session opening or a session end comes in the
/// middle: it goes behind the page then in flight, and one more at the latest.
#[test]
fn a_line_of_wills_holds_no_other_command_for_more_than_a_page() {
    for command in ["publish", "subscribe", "unsubscribe", "open", "end"] {
        comes_during_a_page(command);
    }
}

fn comes_during_a_page(command: &str) {
    const PAGE: u64 = mqttiumd_contract::will::MAX_WILLS_READ as u64;
    const WILLS: u64 = 3 * PAGE;
    /// The topic of none of these Wills.
    const ANOTHER: &[u8] = b"atelier/lamp";
    with_runtime_sessions(128, 256, TestWriter::Log, Hooks::default(), |runtime, _| {
        runtime.set_limits(Limits::new(128));
        let (subscriber, mut receiving) = qos0_order::client(runtime, b"dashboard", 8);
        if command == "unsubscribe" {
            // Without this one, its end would ask nothing of the store.
            runtime
                .packet(subscriber, 0x82, subscribe_to(ANOTHER, 3))
                .unwrap();
            assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        }
        // A session that ends with its connection: its end is a command.
        let (leaving, mut left) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            expiry: SessionExpiry::OnDisconnect,
            ..connect_packet(b"leaving")
        };
        runtime.connect(leaving, connect).unwrap();
        assert_eq!(served_frame(runtime, &mut left).0, 0x20);
        runtime.owner.set_will_gated(true);
        for n in 0..WILLS {
            let (dying, mut client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..will_connect(format!("sensor-{n}").as_bytes(), SessionExpiry::After(600))
            };
            runtime.connect(dying, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            runtime.close(dying, "test_close").unwrap();
        }
        until(runtime, |r| {
            r.closing_facts() == 0 && r.lifecycle_inflight.is_empty() && r.inflight.is_empty()
        });
        runtime.owner.set_will_gated(false);

        let will_in_flight = |r: &Runtime<'_>| {
            (r.inflight.values().copied()).find(|id| r.owner.will_operation_is_live(*id))
        };
        let mut opening = None;
        // The last command may still be with the store: only one drawn
        // after the Will counts.
        let ordinary = |r: &Runtime<'_>, will: OperationId| {
            (r.inflight.values().copied())
                .filter(|id| !r.owner.will_operation_is_live(*id))
                .find(|id| drawn_before(*id) > drawn_before(will))
        };
        let lifecycle = |r: &Runtime<'_>, will: OperationId| {
            (r.lifecycle_inflight.values().copied())
                .filter(|id| r.owner.lifecycle_operation_is_live(*id))
                .find(|id| drawn_before(*id) > drawn_before(will))
        };
        until_seen(runtime, "a Will", |r| will_in_flight(r).is_some());
        let before = will_in_flight(runtime).expect("a Will in flight");
        match command {
            "publish" => runtime.packet(subscriber, 0x33, publish_body(1)).unwrap(),
            "subscribe" => runtime.packet(subscriber, 0x82, subscribe(1)).unwrap(),
            "unsubscribe" => {
                let mut body = vec![0, 2, 0, 0, ANOTHER.len() as u8];
                body.extend_from_slice(ANOTHER);
                runtime.packet(subscriber, 0xa2, body).unwrap();
            }
            "open" => {
                let (generation, client) = peer(runtime);
                runtime
                    .connect(generation, connect_packet(b"newcomer"))
                    .unwrap();
                opening = Some(client);
            }
            _ => runtime.close(leaving, "test_close").unwrap(),
        }
        let sent = std::cell::Cell::new(None);
        until_seen(runtime, command, |r| {
            sent.set(match command {
                "open" | "end" => lifecycle(r, before),
                _ => ordinary(r, before),
            });
            sent.get().is_some()
        });
        let after = drawn_before(sent.get().unwrap()) - drawn_before(before);
        assert!(
            after <= 2 * PAGE,
            "{} Wills went before the {command} that came during one",
            after - 1
        );
        assert!(
            runtime.owner.will_discovery_owed(),
            "the Wills were over: the {command} waited for none"
        );
        until(runtime, |r| !r.owner.will_discovery_owed());
        drop(opening);
    });
}
