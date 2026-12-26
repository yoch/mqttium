//! A flow of retained messages at QoS 0, on the real writer and store: they
//! wait for no answer of each other, and share their commits. A fence among
//! them changes neither the value the store keeps nor the last one a client
//! reads. The rules are those of `models/retained-order`.
use super::super::fenced_retained::{delays_end, refuse_retained, step_subscribe};
use super::*;
use crate::writer::StorageMode;

const OTHER: u8 = b'u';

/// The retained value of `topic` in the store.
fn stored(directory: &Path, topic: u8) -> Option<char> {
    let state =
        mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
    let kept = state.retained.get(&[topic][..])?;
    let body = &state.payloads[&state.publications[&kept.publication].payload].bytes;
    Some(char::from(*body.as_slice().last().unwrap()))
}

/// While the store commits nothing, the messages take half of the commands it
/// is given at once, and the next one waits. Their connected receiver has them
/// already, and the message of another client goes to the store beside them.
/// They then share their commits.
#[test]
fn a_flow_of_retained_messages_shares_its_commits() {
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::DurableGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, directory| {
            let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            subscribe(runtime, subscriber, TOPIC, 0);
            settle(runtime);
            quiet(runtime);
            gate.close();
            let count = runtime.limits.in_flight / 2;
            let last = b'a' + u8::try_from(count).unwrap();
            for body in b'a'..=last {
                publish(runtime, publisher, KEPT, TOPIC, body);
                pump(runtime);
            }
            assert_eq!(runtime.inflight.len(), count);
            assert_eq!(runtime.deferred_inputs.len(), 1);
            // A frame reported written lets the one that waits be tried again,
            // in the place of this message in the pass: it may take another.
            publish(runtime, subscriber, 0x32, OTHER, 1);
            until(runtime, |r| r.inflight.len() == count + 1);
            assert_eq!(runtime.deferred_inputs.len(), 1);
            let all: String = (b'a'..last).map(char::from).collect();
            assert_eq!(payloads(runtime, &mut subscribed, count, true), all);
            let before = gate.commits.load(Ordering::Acquire);
            gate.free();
            until(runtime, |r| r.deferred_inputs.is_empty());
            settle(runtime);
            let last = char::from(last);
            assert_eq!(
                payloads(runtime, &mut subscribed, 1, true),
                last.to_string()
            );
            // The gate counts the commits of groups, not of a command alone.
            let commits = gate.commits.load(Ordering::Acquire) - before;
            assert!(
                (1..=4).contains(&commits),
                "{commits} shared commits for {count} messages"
            );
            assert_eq!(stored(directory, TOPIC), Some(last));
        },
    );
}

/// However many commands the store may be given, the retained messages of a
/// flow take no more than one commit does. The message of another client,
/// received behind them, is stored by the next one.
#[test]
fn a_flow_of_retained_messages_holds_another_client_for_one_commit() {
    let gated: [fn(Arc<TurnGate>) -> TestWriter; 2] =
        [TestWriter::DurableGated, TestWriter::LogGated];
    for (writer, store) in gated
        .into_iter()
        .zip([StorageMode::Durable, StorageMode::Log])
    {
        let gate = Arc::new(TurnGate::default());
        with_runtime_layout(
            128,
            writer(Arc::clone(&gate)),
            Hooks::default(),
            |runtime, _| {
                let (publisher, _publishing) = client(runtime, b"publisher", 8);
                let (other, mut answered) = client(runtime, b"other", 8);
                settle(runtime);
                quiet(runtime);
                runtime.set_in_flight_limit(MOST_READS);
                let most = retained_in_flight(MOST_READS, store);
                runtime.owner.set_retained_in_flight(most, 1 << 20);
                let most = messages_in_flight(MOST_READS, store);
                runtime.owner.set_messages_in_flight(most);
                gate.close();
                while runtime.deferred_inputs.is_empty() {
                    publish(runtime, publisher, KEPT, TOPIC, b'a');
                    pump(runtime);
                }
                publish(runtime, other, 0x32, OTHER, 1);
                pump(runtime);
                let before = gate.commits.load(Ordering::Acquire);
                gate.grant();
                let commits = gate.commits.load(Ordering::Acquire) - before;
                assert_eq!(commits, 2, "{store:?}: the flow, then the other client");
                gate.free();
                assert_eq!(served_frame(runtime, &mut answered).0, 0x40);
                settle(runtime);
            },
        );
    }
}

/// `a` to `d` on two topics, all in flight; one is fenced. Behind a newer
/// value of its topic it is dropped, else it is issued again. A SUBSCRIBE
/// and a message received meanwhile are served before its delay ends.
#[test]
fn a_fence_in_the_middle_of_a_flow_keeps_the_last_values() {
    for fenced in 0..4 {
        both_modes(|mode, runtime, directory| {
            let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            let (asking, mut asked) = client(runtime, b"asking", 8);
            subscribe(runtime, subscriber, TOPIC, 0);
            settle(runtime);
            quiet(runtime);
            for (topic, body) in [(TOPIC, b"a"), (OTHER, b"b"), (TOPIC, b"c"), (OTHER, b"d")] {
                step_retained(runtime, publisher, &[topic], body);
            }
            refuse_retained(runtime, fenced, RejectReason::Fenced);
            quiet(runtime);
            subscribe(runtime, asking, b'v', 0);
            publish(runtime, publisher, KEPT, b'v', b'e');
            // The message waits for the store to have the SUBSCRIBE, and for
            // nothing else: the delay of the fenced one is ten seconds.
            until_within(runtime, Duration::from_secs(5), |r| {
                r.inputs.is_empty() && r.deferred_inputs.is_empty()
            });
            assert_eq!(payloads(runtime, &mut asked, 1, true), "e");
            delays_end(runtime);
            settle(runtime);
            assert_eq!(payloads(runtime, &mut subscribed, 2, true), "ac");
            for (topic, value) in [(TOPIC, 'c'), (OTHER, 'd'), (b'v', 'e')] {
                assert_eq!(stored(directory, topic), Some(value), "{mode} {fenced}");
            }
        });
    }
}

/// A clear, then a value, on one topic; and the reverse. The first is
/// fenced, the second committed: the store keeps what the second did.
#[test]
fn a_fenced_clear_or_value_does_not_undo_the_next_one() {
    for (first, second) in [(&b""[..], &b"n"[..]), (b"o", b"")] {
        both_modes(|mode, runtime, directory| {
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            publish(runtime, publisher, KEPT, TOPIC, b'a');
            settle(runtime);
            step_retained(runtime, publisher, &[TOPIC], first);
            step_retained(runtime, publisher, &[TOPIC], second);
            refuse_retained(runtime, 0, RejectReason::Fenced);
            quiet(runtime);
            delays_end(runtime);
            settle(runtime);
            let kept = second.first().copied().map(char::from);
            assert_eq!(stored(directory, TOPIC), kept, "{mode}");
        });
    }
}

/// A session comes back in the middle of a flow. It reads the messages in
/// order, those stored for it, then the live ones, and none twice. One that
/// was fenced before it came is not among them: a newer value is stored before
/// its second issue, which would come after it.
#[test]
fn a_session_that_returns_in_a_flow_reads_it_in_order() {
    for fence in [false, true] {
        both_modes(|mode, runtime, _| {
            let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            subscribe(runtime, subscriber, TOPIC, 0);
            settle(runtime);
            assert_eq!(read_frame(&mut subscribed).0, 0x90);
            leave(runtime, subscriber);
            let mut expected = String::new();
            for body in b'0'..b'@' {
                publish(runtime, publisher, KEPT, TOPIC, body);
                expected.push(char::from(body));
            }
            if fence {
                settle(runtime);
                step_retained(runtime, publisher, &[TOPIC], b"@");
                refuse_retained(runtime, 0, RejectReason::Fenced);
            }
            let (_, mut subscribed) = client(runtime, b"subscriber", 8);
            for body in b'A'..=b'Z' {
                publish(runtime, publisher, KEPT, TOPIC, body);
                pump(runtime);
                expected.push(char::from(body));
            }
            if fence {
                quiet(runtime);
                delays_end(runtime);
            }
            let read = payloads(runtime, &mut subscribed, expected.len(), true);
            assert_eq!(read, expected, "{mode} {fence}");
        });
    }
}

/// A session comes back, and messages are served in the turn that applies the
/// answer to its CONNECT, before its CONNACK is queued and its delivery shard
/// knows its connection. It reads them once, and those that follow: those of
/// each QoS in order (MQTT-4.6.0-5).
#[test]
fn a_message_served_with_the_answer_to_a_connect_reaches_the_session() {
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 100);
        subscribe(runtime, subscriber, TOPIC, 1);
        settle(runtime);
        assert_eq!(read_frame(&mut subscribed).0, 0x90);
        leave(runtime, subscriber);
        let (back, mut subscribed) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            receive_maximum: 8,
            ..connect_packet(b"subscriber")
        };
        runtime.connect(back, connect).unwrap();
        let (mut zero, mut one) = (String::new(), String::new());
        let mut bodies = b'a'..=b'z';
        let deadline = Instant::now() + PATIENCE;
        while !runtime.session_requests.is_empty() {
            assert!(Instant::now() < deadline, "{mode}: no answer");
            runtime.writer_results().unwrap();
            runtime.connections().unwrap();
            if !runtime.control_inputs.is_empty() {
                for header in [KEPT, 0x32, KEPT] {
                    let body = bodies.next().expect("a few answers");
                    publish(runtime, publisher, header, TOPIC, body);
                    let sent = if header == KEPT { &mut zero } else { &mut one };
                    sent.push(char::from(body));
                }
            }
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
        }
        assert!(!one.is_empty(), "{mode}: no turn with an answer");
        publish(runtime, publisher, PLAIN, TOPIC, b'!');
        zero.push('!');
        let read = payloads(runtime, &mut subscribed, zero.len() + one.len(), true);
        let read: (String, String) = read.chars().partition(|body| !one.contains(*body));
        assert_eq!(read, (zero, one), "{mode}");
    });
}

/// A SUBSCRIBE goes to the store behind a retained message, which is then
/// fenced: the store gives its client the previous value. The second issue
/// brings it the new one, or the clear, which is no answer to a SUBSCRIBE and
/// has RETAIN not set.
#[test]
fn a_subscribe_that_crosses_a_fenced_message_ends_with_its_value() {
    for value in [&b"n"[..], b""] {
        both_modes(|mode, runtime, directory| {
            let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            publish(runtime, publisher, KEPT, TOPIC, b'o');
            settle(runtime);
            step_retained(runtime, publisher, &[TOPIC], value);
            step_subscribe(runtime, subscriber, &[TOPIC]);
            refuse_retained(runtime, 0, RejectReason::Fenced);
            settle(runtime);
            assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90);
            let (kind, body) = served_frame(runtime, &mut subscribed);
            assert_eq!((kind, body.last()), (KEPT, Some(&b'o')), "{mode}");
            quiet(runtime);
            delays_end(runtime);
            let (kind, body) = served_frame(runtime, &mut subscribed);
            let expected = if value.is_empty() { 0x30 } else { KEPT };
            assert_eq!(kind, expected, "{mode}");
            assert!(body.ends_with(value) && !body.ends_with(b"o"), "{mode}");
            settle(runtime);
            let kept = value.first().copied().map(char::from);
            assert_eq!(stored(directory, TOPIC), kept, "{mode}");
        });
    }
}
