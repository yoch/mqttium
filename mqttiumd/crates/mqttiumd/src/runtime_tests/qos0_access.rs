//! A reload of the access rules and the messages published at QoS 0 that
//! wait for a connected client, behind stored messages or behind a full
//! window. Each is judged again as it leaves, by the rules then in force: no
//! message that has not started to leave is sent to a client that may no
//! longer read its topic.
use super::fenced_retained::{fence_pending_retained, step_retained};
use super::qos0_order::{
    KEPT, PLAIN, TOPIC, acknowledge, back_to_a_stored_message, both_modes, both_modes_with, client,
    client_with_will, leave, payloads, publish, quiet, settle, subscribe,
};
use super::reconcile_schedules::{claimed_names, connect_as, until_reconciled};
use super::*;
use crate::auth::acl::{AclPolicy, AclRules};
use mqttiumd_core::owner::QOS0_WINDOW;

/// The topic every client may read, whatever the reload.
const OTHER: u8 = b'u';
const REVOKED: &[u8] = b"topic write t\ntopic readwrite u\n";
const GIVEN: &[u8] = b"topic readwrite t\ntopic readwrite u\n";
/// Room for a full window and what waits behind it.
const ROOM: u32 = 4096;

fn begin(runtime: &mut Runtime<'_>, rules: &[u8]) {
    let rules = AclRules::parse(rules).unwrap();
    runtime.reload_begin_rules(Arc::new(AclPolicy::new(rules)));
}

fn reload(runtime: &mut Runtime<'_>, rules: &[u8]) {
    begin(runtime, rules);
    until_reconciled(runtime, |r| r.reload.event.is_none());
}

/// What the subscriber waits for on the topic.
#[derive(Clone, Copy, Debug)]
enum Message {
    Plain,
    Retained,
    Will,
}

const MESSAGES: [Message; 3] = [Message::Plain, Message::Retained, Message::Will];

/// `b` on the topic, as far as the queue of its receivers.
fn send(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    publisher: ConnectionGeneration,
    message: Message,
) {
    match message {
        Message::Plain => publish(runtime, publisher, PLAIN, TOPIC, b'b'),
        Message::Retained => publish(runtime, publisher, KEPT, TOPIC, b'b'),
        Message::Will => {
            let (dying, _socket) = client_with_will(runtime, b'b');
            runtime.close(dying, "test_close").unwrap();
            // Its receivers are chosen once the store has decided it.
            until(runtime, |r| {
                !r.owner.will_status().admission_pending && decided(directory)
            });
        }
    }
    settle(runtime);
    quiet(runtime);
}

/// Whether the store holds no Will still to be published.
fn decided(directory: &Path) -> bool {
    mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
        .unwrap()
        .wills
        .is_empty()
}

/// The records of a message dropped because its receiver lost the right.
fn revoked_drops(directory: &Path) -> usize {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| line.contains("\"qos0_dropped\"") && line.contains("\"access_revoked\""))
        .count()
}

/// `subscriber`, who reads both topics, with a full window of messages on
/// the other one, and `message` behind them.
fn behind_a_full_window(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    publisher: ConnectionGeneration,
    message: Message,
) -> (ConnectionGeneration, TcpStream) {
    let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
    for topic in [OTHER, TOPIC] {
        subscribe(runtime, subscriber, topic, 0);
        settle(runtime);
        assert_eq!(read_frame(&mut subscribed).0, 0x90);
    }
    runtime.peers[&subscriber].io.hold_output(true);
    for _ in 0..QOS0_WINDOW {
        publish(runtime, publisher, PLAIN, OTHER, b'y');
        settle(runtime);
    }
    quiet(runtime);
    send(runtime, directory, publisher, message);
    (subscriber, subscribed)
}

/// What `subscriber` reads once its window opens, `c` published after.
fn read_behind_the_window(
    runtime: &mut Runtime<'_>,
    publisher: ConnectionGeneration,
    (subscriber, subscribed): &mut (ConnectionGeneration, TcpStream),
    behind: usize,
) -> String {
    runtime.peers[subscriber].io.hold_output(false);
    publish(runtime, publisher, PLAIN, OTHER, b'c');
    let read = payloads(runtime, subscribed, QOS0_WINDOW + behind, true);
    read.replace('y', "")
}

/// Nothing of the topic is sent once the client may no longer read it, its
/// drop is recorded, and its lane goes on: a later message is received.
#[test]
fn a_waiting_qos0_message_is_not_sent_once_its_topic_is_revoked() {
    let seen = std::cell::RefCell::new(Vec::new());
    for message in MESSAGES {
        both_modes(|mode, runtime, directory| {
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            let mut subscribed = back_to_a_stored_message(runtime, publisher, 8);
            send(runtime, directory, publisher, message);
            reload(runtime, REVOKED);
            acknowledge(&mut subscribed, 8);
            publish(runtime, publisher, PLAIN, OTHER, b'c');
            let read = payloads(runtime, &mut subscribed, 1, true);
            let case = format!("{mode}, {message:?}, behind a stored message");
            seen.borrow_mut()
                .push((case, read, revoked_drops(directory)));
        });
        both_modes_with(ROOM, |mode, runtime, directory| {
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            let mut waiting = behind_a_full_window(runtime, directory, publisher, message);
            reload(runtime, REVOKED);
            let read = read_behind_the_window(runtime, publisher, &mut waiting, 1);
            let case = format!("{mode}, {message:?}, behind a full window");
            seen.borrow_mut()
                .push((case, read, revoked_drops(directory)));
        });
    }
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, read, drops)| (read.as_str(), *drops) != ("c", 1));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn sharded(test: impl Fn(&mut Runtime<'_>, &Path)) {
    let writer = TestWriter::Sharded(NonZeroUsize::new(2).unwrap());
    with_runtime_layout(ROOM, writer, Hooks::default(), test);
}

/// The shard of the session of `subscriber`.
fn its_shard(runtime: &Runtime<'_>) -> usize {
    let session = runtime.sessions.get(b"subscriber".as_slice()).unwrap().id;
    runtime.shards.as_ref().unwrap().shard_index(session)
}

/// Replaces the rules, no more: the shards may be stopped.
fn swap(runtime: &mut Runtime<'_>, rules: &[u8]) {
    begin(runtime, rules);
    until_reconciled(runtime, |r| {
        r.access.can_read(None, b"subscriber", &[TOPIC]) == (rules == GIVEN)
    });
}

/// A shard finds the end of a write, which makes room for the message that
/// waits, in the same pass as rules replaced before it: the new ones decide,
/// whether they take the right away or give it back.
#[test]
fn a_write_that_ended_after_a_reload_sends_nothing_by_the_former_rules() {
    for (former, new, expected) in [(GIVEN, REVOKED, ("c", 1)), (REVOKED, GIVEN, ("bc", 0))] {
        sharded(|runtime, directory| {
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            let (subscriber, mut subscribed) =
                behind_a_full_window(runtime, directory, publisher, Message::Plain);
            reload(runtime, former);
            quiet(runtime);
            let shard = its_shard(runtime);
            let held = (runtime.shards.as_mut().unwrap()).hold_before_a_pass(shard);
            swap(runtime, new);
            runtime.peers[&subscriber].io.hold_output(false);
            until(runtime, |r| {
                r.shards.as_ref().unwrap().ended_write_waits(shard)
            });
            drop(held);
            publish(runtime, publisher, PLAIN, OTHER, b'c');
            let count = QOS0_WINDOW + expected.0.len();
            let read = payloads(runtime, &mut subscribed, count, true).replace('y', "");
            assert_eq!((read.as_str(), revoked_drops(directory)), expected);
        });
    }
}

/// A shard takes a message in the same pass as one published after a
/// reload: the reload came before it leaves, and decides.
#[test]
fn a_message_a_shard_takes_after_a_reload_is_judged_by_the_new_rules() {
    sharded(|runtime, directory| {
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        for topic in [OTHER, TOPIC] {
            subscribe(runtime, subscriber, topic, 0);
            settle(runtime);
            assert_eq!(read_frame(&mut subscribed).0, 0x90);
        }
        quiet(runtime);
        let shard = its_shard(runtime);
        let held = (runtime.shards.as_mut().unwrap()).hold_in_the_lane(shard);
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        settle(runtime);
        swap(runtime, REVOKED);
        publish(runtime, publisher, PLAIN, OTHER, b'c');
        settle(runtime);
        drop(held);
        let read = payloads(runtime, &mut subscribed, 1, true);
        assert_eq!((read.as_str(), revoked_drops(directory)), ("c", 1));
    });
}

/// The rules in force as it leaves decide: a right taken and given back
/// while the message waits changes nothing.
#[test]
fn a_waiting_qos0_message_is_sent_when_its_topic_is_given_back() {
    let seen = std::cell::RefCell::new(Vec::new());
    for message in MESSAGES {
        both_modes_with(ROOM, |mode, runtime, directory| {
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            let mut waiting = behind_a_full_window(runtime, directory, publisher, message);
            reload(runtime, REVOKED);
            quiet(runtime);
            reload(runtime, GIVEN);
            let read = read_behind_the_window(runtime, publisher, &mut waiting, 2);
            let case = format!("{mode}, {message:?}");
            seen.borrow_mut()
                .push((case, read, revoked_drops(directory)));
        });
    }
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, read, drops)| (read.as_str(), *drops) != ("bc", 0));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Two receivers of one message, whose user names and ClientIDs are crossed:
/// each is judged by its own, whichever the rules name.
#[test]
fn each_receiver_of_a_waiting_qos0_message_is_judged_for_itself() {
    let seen = std::cell::RefCell::new(Vec::new());
    for (own, expected) in [("%c", ["bc", "c"]), ("%u", ["c", "bc"])] {
        both_modes_with(ROOM, |mode, runtime, directory| {
            runtime.auth = claimed_names();
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            let mut receivers = [(b"t", "z"), (b"z", "t")].map(|(name, user)| {
                let (receiver, mut socket) = peer(runtime);
                let connect = codec::Connect {
                    keep_alive: 0,
                    ..connect_as(name, user)
                };
                runtime.connect(receiver, connect).unwrap();
                until(runtime, |r| r.session_requests.is_empty());
                assert_eq!(read_frame(&mut socket).0, 0x20);
                for topic in [OTHER, TOPIC] {
                    subscribe(runtime, receiver, topic, 0);
                    settle(runtime);
                    assert_eq!(read_frame(&mut socket).0, 0x90);
                }
                runtime.peers[&receiver].io.hold_output(true);
                (receiver, socket)
            });
            for _ in 0..QOS0_WINDOW {
                publish(runtime, publisher, PLAIN, OTHER, b'y');
                settle(runtime);
            }
            send(runtime, directory, publisher, Message::Plain);
            let rules = format!(
                "topic write t\ntopic readwrite u\nuser t\ntopic read u\nuser z\ntopic read u\n\
                 pattern read {own}\n"
            );
            reload(runtime, rules.as_bytes());
            for (receiver, _) in &receivers {
                runtime.peers[receiver].io.hold_output(false);
            }
            publish(runtime, publisher, PLAIN, OTHER, b'c');
            let read = [0, 1].map(|n| {
                let count = QOS0_WINDOW + expected[n].len();
                payloads(runtime, &mut receivers[n].1, count, true).replace('y', "")
            });
            let case = format!("{mode}, {own}");
            seen.borrow_mut()
                .push((case, read, expected, revoked_drops(directory)));
        });
    }
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, read, expected, drops)| read != expected || *drops != 1);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A right the reload gives is used at once, by a message published just
/// after it: a shard, which reads nothing meanwhile, finds the new rules
/// before the message, and does not refuse it by the old ones.
#[test]
fn a_right_a_reload_gives_serves_the_next_qos0_message() {
    both_modes(|mode, runtime, directory| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        subscribe(runtime, subscriber, TOPIC, 0);
        settle(runtime);
        assert_eq!(read_frame(&mut subscribed).0, 0x90);
        reload(runtime, REVOKED);
        publish(runtime, publisher, PLAIN, TOPIC, b'a');
        quiet(runtime);
        let paused: Vec<_> = (runtime.shards.iter_mut())
            .flat_map(|shards| {
                [0, 1].map(|shard| {
                    let (release, pause) = std::sync::mpsc::channel();
                    let pause = crate::delivery_shard::ShardTest::Pause(pause);
                    shards.send_for_test(shard, pause);
                    release
                })
            })
            .collect();
        begin(runtime, GIVEN);
        until_reconciled(runtime, |r| {
            r.access.can_read(None, b"subscriber", &[TOPIC])
        });
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        runtime.drain_inputs().unwrap();
        drop(paused);
        let read = payloads(runtime, &mut subscribed, 1, true);
        assert_eq!(read, "b", "{mode}");
        assert_eq!(revoked_drops(directory), 0, "{mode}");
    });
}

/// A retained message fenced before a reload and issued again after it is
/// stored for nobody who may no longer read it: the purge is over. Its
/// receiver, connected meanwhile or not, gets the messages that follow.
#[test]
fn a_retained_message_issued_again_skips_who_may_no_longer_read_it() {
    let seen = std::cell::RefCell::new(Vec::new());
    for back_before in [true, false] {
        both_modes(|mode, runtime, _| {
            let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            for topic in [OTHER, TOPIC] {
                subscribe(runtime, subscriber, topic, 0);
                settle(runtime);
                assert_eq!(read_frame(&mut subscribed).0, 0x90);
            }
            leave(runtime, subscriber);
            step_retained(runtime, publisher, &[TOPIC], b"a");
            fence_pending_retained(runtime);
            let before = back_before.then(|| client(runtime, b"subscriber", 8));
            reload(runtime, REVOKED);
            let tokens: Vec<_> = runtime.timers.keys().collect();
            for token in tokens {
                let now = LogicalTime::new(0);
                runtime.queue(Input::Deadline { token, now }).unwrap();
            }
            runtime.drain_inputs().unwrap();
            quiet(runtime);
            settle(runtime);
            let (_, mut subscribed) = before.unwrap_or_else(|| client(runtime, b"subscriber", 8));
            publish(runtime, publisher, PLAIN, OTHER, b'c');
            let read = payloads(runtime, &mut subscribed, 1, true);
            seen.borrow_mut()
                .push((format!("{mode}, back before: {back_before}"), read));
        });
    }
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, read)| read != "c");
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The shards are built with the rules of the start: a message chosen under
/// the rules in force is not judged again as it leaves.
#[test]
fn a_qos0_message_is_judged_once_while_the_rules_stay() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Counted(AtomicUsize);
    impl mqttiumd_contract::access::AccessCheck for Counted {
        fn can_read(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst);
            true
        }
        fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            true
        }
        fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
            false
        }
    }
    let rules = Arc::new(Counted(AtomicUsize::new(0)));
    START_ACCESS.set(Some(rules.clone()));
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        subscribe(runtime, subscriber, TOPIC, 0);
        settle(runtime);
        assert_eq!(read_frame(&mut subscribed).0, 0x90);
        let before = rules.0.load(Ordering::SeqCst);
        publish(runtime, publisher, PLAIN, TOPIC, b'a');
        assert_eq!(payloads(runtime, &mut subscribed, 1, true), "a", "{mode}");
        assert_eq!(rules.0.load(Ordering::SeqCst) - before, 1, "{mode}");
    });
    START_ACCESS.set(None);
}
