//! The retained messages of a new subscription, read as its client takes them,
//! from the program: more of them than one packet, one commit or one queue
//! holds.
#![cfg(target_os = "linux")]
use crate::recorded::recorded;
use crate::support::{Broker, Client, broker_command, packet, read_varint, text};

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

const V5: u8 = 5;
const WAIT: Duration = Duration::from_secs(20);
/// How many messages the reader takes before it acknowledges any.
const WINDOW: u16 = 10;

fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mqttiumd-pages-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The broker on the store of `dir`, for the `run`th time.
fn broker(dir: &Path, mode: &str, lines: &str, run: usize) -> Broker {
    let conf = dir.join("mosquitto.conf");
    std::fs::write(&conf, format!("allow_anonymous true\n{lines}")).unwrap();
    let events = dir.join(format!("events-{run}.jsonl"));
    let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
    command
        .arg("-c")
        .arg(conf)
        .arg(if run == 0 { "--db" } else { "--existing-db" })
        .arg(dir.join("store.sqlite"))
        .args([
            "--listen",
            "127.0.0.1:0",
            "--storage-mode",
            mode,
            "--events",
        ])
        .arg(&events);
    Broker::start(&mut command)
        .in_dir(dir.to_owned(), false)
        .with_events(events)
}

fn topic(number: usize) -> String {
    format!("r/{number:05}")
}

/// Publishes these to retain at QoS 1, and reads that each is taken.
fn retain(client: &mut Client, messages: impl Iterator<Item = (usize, &'static str)>) {
    let messages: Vec<_> = messages.collect();
    for some in messages.chunks(16) {
        let mut bytes = Vec::new();
        for (id, (number, payload)) in (1u16..).zip(some) {
            let mut body = Vec::new();
            text(&topic(*number), &mut body);
            body.extend_from_slice(&id.to_be_bytes());
            body.push(0);
            body.extend_from_slice(payload.as_bytes());
            bytes.extend_from_slice(&packet(0x33, &body));
        }
        client.send(&bytes);
        for id in (1u16..).take(some.len()) {
            let (first, ack) = client.read();
            assert_eq!((first, &ack[..2]), (0x40, &id.to_be_bytes()[..]));
            assert!(ack.get(2).is_none_or(|&reason| reason < 0x80), "{ack:02x?}");
        }
    }
}

/// The reader, whose session outlives its connections; and whether the broker
/// had it already.
fn reader(broker: &Broker) -> (Client, bool) {
    Client::persistent(broker.addr, V5, "reader", Some(WINDOW), 600, WAIT)
}

#[derive(Debug, PartialEq, Eq, Clone)]
struct Message {
    retain: bool,
    topic: String,
    payload: String,
}

/// The next PUBLISH, at QoS 1, and its packet identifier.
fn message(client: &mut Client) -> (Message, u16) {
    let (first, body) = client.read();
    assert_eq!(first & 0xf6, 0x32, "a PUBLISH at QoS 1: {first:02x}");
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let (topic, rest) = body[2..].split_at(length);
    let id = u16::from_be_bytes([rest[0], rest[1]]);
    let (properties, taken) = read_varint(&rest[2..]);
    let utf8 = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
    let message = Message {
        retain: first & 1 == 1,
        topic: utf8(topic),
        payload: utf8(&rest[2 + taken + properties..]),
    };
    (message, id)
}

fn acknowledge(client: &mut Client, id: u16) {
    client.send(&packet(0x40, &id.to_be_bytes()));
}

/// Takes and acknowledges messages until `last` says that one is the last.
fn take(client: &mut Client, last: impl Fn(&Message) -> bool) -> Vec<Message> {
    let mut taken = Vec::new();
    loop {
        let (message, id) = message(client);
        acknowledge(client, id);
        taken.push(message);
        if last(&taken[taken.len() - 1]) {
            return taken;
        }
    }
}

/// A client gets what was retained when its SUBSCRIBE was answered, in the
/// order of the topics and each once, whatever is retained since, and though
/// the broker is killed when it has read ten messages. What has come since
/// follows.
#[test]
fn a_new_subscriber_gets_what_was_retained_at_its_subscribe() {
    const TOPICS: usize = 5_000;
    for mode in ["durable", "log"] {
        let dir = directory(mode);
        let mut first = broker(&dir, mode, "", 0);
        first.keep_dir = true;
        let mut source = Client::connect(first.addr, V5, "source");
        retain(&mut source, (0..TOPICS).map(|number| (number, "first")));
        let (mut client, _) = reader(&first);
        client.subscribe(1, "r/#");
        for number in 0..usize::from(WINDOW) {
            let expected = Message {
                retain: true,
                topic: topic(number),
                payload: "first".into(),
            };
            assert_eq!(message(&mut client).0, expected);
        }
        // Topics that the reader has not come to: one replaced, one cleared.
        let changed = [(4_990, "second"), (4_991, "")];
        retain(&mut source, changed.into_iter());
        first.kill();

        let again = broker(&dir, mode, "", 1);
        let (mut client, present) = reader(&again);
        assert!(present, "{mode}");
        let taken = take(&mut client, |message| {
            !message.retain && message.payload.is_empty()
        });
        let mut expected: Vec<_> = (0..TOPICS)
            .map(|number| (true, topic(number), "first"))
            .collect();
        expected.extend(changed.map(|(number, payload)| (false, topic(number), payload)));
        let taken: Vec<_> = (taken.iter())
            .map(|message| (message.retain, message.topic.clone(), &*message.payload))
            .collect();
        assert!(taken == expected, "{mode}: {} messages", taken.len());
        client.alive();
    }
}

/// UNSUBSCRIBE ends what was still to be sent: the client gets what the store
/// had copied for it, and nothing after. A new SUBSCRIBE begins again with what
/// is retained then.
#[test]
fn unsubscribe_ends_the_retained_messages_still_to_come() {
    const TOPICS: usize = 1_000;
    let dir = directory("unsubscribe");
    let broker = broker(&dir, "log", "", 0);
    let mut source = Client::connect(broker.addr, V5, "source");
    retain(&mut source, (0..TOPICS).map(|number| (number, "first")));
    let (mut client, _) = reader(&broker);
    client.subscribe(1, "r/#");
    let ids: Vec<u16> = (0..WINDOW).map(|_| message(&mut client).1).collect();
    let mut body = vec![0, 2, 0];
    text("r/#", &mut body);
    client.send(&packet(0xa2, &body));
    assert_eq!(client.read(), (0xb0, vec![0, 2, 0, 0]), "UNSUBACK");
    // A message of its own tells the end.
    client.subscribe(3, "end");
    retain(&mut source, [(0, "")].into_iter());
    source.publish(1, "end", 1);
    ids.into_iter().for_each(|id| acknowledge(&mut client, id));
    let left = take(&mut client, |message| message.topic == "end");
    assert!(left.len() <= 2 * 64, "{} messages were left", left.len());
    client.subscribe(4, "r/#");
    let taken = take(&mut client, |message| message.topic == topic(TOPICS - 1));
    let expected = (1..TOPICS).map(topic);
    assert!(
        taken
            .iter()
            .map(|message| message.topic.clone())
            .eq(expected)
    );
    client.alive();
}

/// What a slow client has not come to and is replaced is kept for it, an eighth
/// of the stored messages at most: past it the oldest leave, no publisher is
/// refused, the journal says how many, and the client gets all the others.
#[test]
fn the_journal_counts_the_values_that_a_slow_client_loses() {
    const TOPICS: usize = 300;
    const KEPT: usize = 100;
    let lines = "mqttiumd_max_stored_messages 800\nmqttiumd_max_retained_messages 300\n";
    for mode in ["durable", "log", "volatile"] {
        let dir = directory(&format!("lost-{mode}"));
        let broker = broker(&dir, mode, lines, 0);
        let mut source = Client::connect(broker.addr, V5, "source");
        retain(&mut source, (0..TOPICS).map(|number| (number, "first")));
        let (mut client, _) = reader(&broker);
        client.subscribe(1, "r/#");
        let ids: Vec<_> = (0..WINDOW).map(|_| message(&mut client)).collect();
        // The reader has at most two pages of its copies: the last 160 topics
        // are not among them.
        let changed = TOPICS - 160..TOPICS;
        retain(
            &mut source,
            changed.clone().map(|number| (number, "second")),
        );
        let lost = changed.len() - KEPT;
        let told = recorded("the values given up", || {
            let told = broker.events("replay_overtaken");
            let total = |event: &serde_json::Value| {
                let total = &event["details"]["total"];
                total.as_u64().or_else(|| total.as_str()?.parse().ok())
            };
            told.last().and_then(total)
        });
        assert!((1..=lost as u64).contains(&told), "{mode}: {told}");
        let mut first = BTreeMap::new();
        for (message, id) in ids {
            acknowledge(&mut client, id);
            first.insert(message.topic, message.payload);
        }
        let end = topic(TOPICS - 1);
        let taken = take(&mut client, |message| {
            message.topic == end && message.payload == "second"
        });
        let (kept, live): (Vec<_>, Vec<_>) = taken.into_iter().partition(|message| message.retain);
        first.extend(
            kept.into_iter()
                .map(|message| (message.topic, message.payload)),
        );
        assert!(first.values().all(|payload| payload == "first"), "{mode}");
        let lost = changed.start..changed.start + lost;
        let expected = (0..TOPICS)
            .filter(|number| !lost.contains(number))
            .map(topic);
        assert!(first.into_keys().eq(expected), "{mode}");
        assert!(
            live.into_iter()
                .map(|message| message.topic)
                .eq(changed.map(topic))
        );
        client.alive();
    }
}
