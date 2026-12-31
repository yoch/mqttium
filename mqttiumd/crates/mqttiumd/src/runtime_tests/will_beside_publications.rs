//! A Will that is due on a broker at work: two clients publish at QoS 1, each
//! its next message before the answer to the last, so one is always with the
//! store. The Will goes among them, not after them, and what waits for a place
//! beside it goes in its turn. On the real writer and the log store.
use super::*;

const TOPIC: &[u8] = b"atelier/sensor/status";
/// How long the two clients publish if the Will does not come.
const TRAFFIC: Duration = Duration::from_secs(3);
/// The messages a client leaves without an answer, fewer than it may.
const UNANSWERED: u16 = 4;

/// Whether a frame waits in `client`.
fn heard(client: &TcpStream) -> bool {
    client.set_nonblocking(true).unwrap();
    let heard = matches!(client.peek(&mut [0]), Ok(1..));
    client.set_nonblocking(false).unwrap();
    heard
}

#[test]
fn a_will_goes_while_two_clients_publish() {
    with_runtime_layout(128, TestWriter::Log, Hooks::default(), |runtime, _| {
        let (watcher, mut watching) = connected(runtime, b"dashboard");
        let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
        subscribe.extend_from_slice(TOPIC);
        subscribe.push(1);
        runtime.packet(watcher, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut watching).0, 0x90);
        let mut publishers = [connected(runtime, b"one"), connected(runtime, b"two")];

        let (dying, mut client) = peer(runtime);
        let sensor = will_connect(b"sensor", SessionExpiry::After(600));
        runtime.connect(dying, sensor).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);

        let mut sent = 0;
        let mut publish = |runtime: &mut Runtime<'_>| {
            sent += 1;
            for (generation, client) in &mut publishers {
                if sent > UNANSWERED {
                    assert_eq!(served_frame(runtime, client).0, 0x40);
                }
                let message = publish_body(sent);
                runtime.packet(*generation, 0x33, message).unwrap();
            }
            pump(runtime);
            sent
        };
        publish(runtime);
        runtime.close(dying, "test_close").unwrap();
        let started = Instant::now();
        let mut messages = 0;
        while !heard(&watching) && started.elapsed() < TRAFFIC {
            messages = publish(runtime);
        }
        let amid = heard(&watching);
        let (first, body) = served_frame(runtime, &mut watching);
        assert_eq!((first >> 4, &body[2..2 + TOPIC.len()]), (3, TOPIC));
        assert!(
            amid,
            "each client published {messages} messages in {TRAFFIC:?} and the Will did not come; it came {:?} after the last",
            started.elapsed().saturating_sub(TRAFFIC)
        );
    });
}

/// Room for no more answer of the store, or for all of them.
fn room(runtime: &mut Runtime<'_>, room: Option<usize>) {
    FORCE_REPLY_ROOM.with(|forced| forced.set(room));
    if room.is_none() {
        runtime.reply_room_returned().unwrap();
    }
}

/// `sensor` is lost and leaves a Will, which nobody has read yet.
fn a_will_is_due(runtime: &mut Runtime<'_>) {
    let (dying, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..will_connect(b"sensor", SessionExpiry::After(600))
    };
    runtime.connect(dying, connect).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    runtime.owner.set_will_gated(true);
    runtime.close(dying, "test_close").unwrap();
    until(runtime, |r| {
        r.closing_facts() == 0 && r.lifecycle_inflight.is_empty() && r.owner.will_discovery_owed()
    });
    // The last pass over the Wills is long over.
    runtime.last_will_scan -= Duration::from_secs(1);
}

/// Every Will that was due has gone.
fn no_will_is_due(runtime: &Runtime<'_>) -> bool {
    let status = runtime.owner.will_status();
    !(runtime.owner.will_discovery_owed() || status.reading || status.admission_pending)
}

/// The commands with the store, from the oldest: whether each is a Will.
fn commands(runtime: &Runtime<'_>) -> Vec<bool> {
    let mut sent: Vec<_> = runtime.inflight.values().copied().collect();
    sent.sort_unstable();
    (sent.iter())
        .map(|id| runtime.owner.will_operation_is_live(*id))
        .collect()
}

/// A message waits for a place when a Will is due: the read of the Will takes
/// its place behind the message, and goes in its turn.
#[test]
fn the_read_of_the_wills_waits_in_the_line() {
    with_runtime(128, |runtime, _| {
        let (sender, mut sending) = connected(runtime, b"sender");
        a_will_is_due(runtime);
        room(runtime, Some(0));
        runtime.packet(sender, 0x33, publish_body(1)).unwrap();
        pump(runtime);
        runtime.owner.set_will_gated(false);
        until(runtime, |r| r.will_read_asked());
        assert!(
            matches!(
                runtime.deferred_inputs.iter().collect::<Vec<_>>()[..],
                [Input::Packet { .. }, Input::DiscoverWills]
            ),
            "{:?}",
            *runtime.deferred_inputs
        );
        room(runtime, None);
        assert_eq!(served_frame(runtime, &mut sending).0, 0x40);
        until(runtime, no_will_is_due);
    });
}

/// Clients keep every exchange, and the message of another waits for one. That
/// may last: the broker is at work, and closes nobody. A Will takes no exchange,
/// so its read goes past that message. When it is asked for, the message waits
/// already, or stands in the line behind one that then takes the last exchange.
#[test]
fn the_read_of_the_wills_goes_past_a_message_that_waits_for_an_exchange() {
    for later in [false, true] {
        with_runtime(1 + u32::from(later), |runtime, _| {
            let (keeper, mut keeping) = connected(runtime, b"keeper");
            let (second, _second) = connected(runtime, b"second");
            let (sender, _sending) = connected(runtime, b"sender");
            a_will_is_due(runtime);
            runtime.packet(keeper, 0x34, publish_body(1)).unwrap();
            assert_eq!(served_frame(runtime, &mut keeping).0, 0x50);
            if later {
                room(runtime, Some(0));
                runtime.packet(second, 0x34, publish_body(1)).unwrap();
            }
            runtime.packet(sender, 0x33, publish_body(1)).unwrap();
            let waiting = 1 + usize::from(later);
            until(runtime, |r| r.deferred_inputs.len() == waiting);
            runtime.owner.set_will_gated(false);
            if later {
                until(runtime, |r| r.will_read_asked());
                assert_eq!(runtime.deferred_inputs.len(), waiting + 1);
                room(runtime, None);
            }
            // The store answers somebody all the time.
            let mut others = Vec::new();
            while !no_will_is_due(runtime) {
                assert!(others.len() < 100, "the Will waits for the exchange");
                others.push(connected(runtime, b"other"));
            }
            assert_eq!(runtime.capacity_waiters, 1);
            assert!(matches!(
                runtime.deferred_inputs.iter().collect::<Vec<_>>()[..],
                [Input::Packet { connection, .. }] if *connection == sender
            ));
        });
    }
}

/// Messages wait for a place when the page of a Will comes: the Will goes
/// first, and a message that comes after them goes last.
#[test]
fn a_page_of_wills_goes_before_the_line() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        let mut senders = [connected(runtime, b"one"), connected(runtime, b"two")];
        a_will_is_due(runtime);
        runtime.test_controls.hold_will_page = true;
        runtime.owner.set_will_gated(false);
        until(runtime, |r| !r.test_controls.held_results.is_empty());
        gate.close();
        room(runtime, Some(0));
        for (sender, _) in &senders {
            runtime.packet(*sender, 0x33, publish_body(1)).unwrap();
        }
        pump(runtime);
        let page = runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        runtime.inputs.push_back(page);
        pump(runtime);
        assert_eq!(runtime.deferred_inputs.len(), 3);
        assert!(
            runtime.deferred_inputs.holds_will_page(),
            "it waits behind the messages"
        );
        room(runtime, None);
        until(runtime, |r| r.inflight.len() == 3);
        assert_eq!(commands(runtime), [true, false, false]);
        gate.free();
        for (_, sending) in &mut senders {
            assert_eq!(served_frame(runtime, sending).0, 0x40);
        }
    });
}

/// A message waits for a place, and another comes as the place is given back:
/// the first goes first.
#[test]
fn a_publication_does_not_pass_the_line() {
    with_runtime(128, |runtime, _| {
        let (watcher, mut watching) = qos0_order::client(runtime, b"watcher", 8);
        let subscribe = vec![0, 1, 0, 0, 1, b't', 0];
        runtime.packet(watcher, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut watching).0, 0x90);
        let (first, _first) = connected(runtime, b"first");
        let (second, _second) = connected(runtime, b"second");
        let message = |payload| vec![0, 1, b't', 0, 1, 0, payload];
        room(runtime, Some(0));
        runtime.packet(first, 0x33, message(b'1')).unwrap();
        pump(runtime);
        assert_eq!(runtime.deferred_inputs.len(), 1);
        runtime.packet(second, 0x33, message(b'2')).unwrap();
        room(runtime, None);
        for payload in *b"12" {
            let (_, body) = served_frame(runtime, &mut watching);
            assert_eq!(body.last(), Some(&payload));
        }
    });
}
