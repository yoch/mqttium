//! What leaves the memory once the file holds it for good, where the messages
//! are kept on file: the topic, the properties and the content of each but the
//! topic and the properties of a retained value. The clients see no difference.
use mqttiumd_contract::command::{AnnotatedPublication, ClaimedPublication, InlineClaim};
use mqttiumd_contract::properties::PublishProperties;

use super::*;

const LENGTH: usize = 20_000;

fn large() -> Limits {
    Limits {
        budget: Budget::of(4 << 20),
        exchange_slots: ExchangeSlots::new(256),
        ..roomy()
    }
}

fn bytes(text: &[u8]) -> SharedBytes {
    SharedBytes::copy_from(text, text.len()).expect("its own length")
}

fn altered_recipe(message: &Command, change: impl FnOnce(Recipe) -> Recipe) -> Command {
    let mut canonical = Vec::new();
    let recipe = message.recipe.get();
    recipe
        .encode_canonical(&mut canonical)
        .expect("well formed");
    let recipe = Recipe::decode_canonical(&canonical, 16, 1024).expect("its own bytes");
    Command {
        payload: message.payload.clone(),
        ..command(change(recipe))
    }
}

/// This message on a long topic with long properties, both of its own.
fn long(message: &Command, sequence: u8) -> Command {
    let properties = PublishProperties {
        content_type: Some(bytes(&[b'a' + sequence; 40])),
        correlation_data: Some(bytes(&vec![sequence; LENGTH])),
        ..PublishProperties::default()
    };
    altered_recipe(message, |recipe| {
        Recipe::AnnotatedPublication(AnnotatedPublication {
            inner: Box::new(recipe),
            properties: std::sync::Arc::new(properties),
        })
    })
}

/// This message, sent at once to its first receiver as the packet 1.
fn sent(message: &Command) -> Command {
    altered_recipe(message, |recipe| {
        let Recipe::AdmitPublication(admission) = recipe else {
            panic!("not an admission");
        };
        Recipe::ClaimedPublication(ClaimedPublication {
            admission,
            claim: InlineClaim {
                target_index: 0,
                packet_id: OutboundPacketId::new(1).expect("not zero"),
            },
        })
    })
}

impl Twin {
    /// What waits for each session is the same in the three stores, to the byte.
    fn delivers(&mut self) {
        for session in [self.model.b, self.model.c] {
            let page = self.each(|store| store.read_work(session, None, 8));
            assert!(page.expect("healthy").next.is_none(), "one page");
        }
    }

    /// The contents in memory, and the messages with their topic and their
    /// properties there.
    fn in_memory(&self) -> (usize, usize) {
        let [grouped, sequential] = [&self.grouped, &self.sequential].map(|world| {
            let (contents, _, whole) = world.store.held_and_filed();
            (contents, whole)
        });
        assert_eq!(grouped, sequential);
        grouped
    }
}

const ON_FILE: Case = Case {
    contents: Contents::OnFile,
    checkpointed: true,
};
const IN_THE_LOG: Case = Case {
    contents: Contents::OnFile,
    checkpointed: false,
};

#[test]
fn the_long_topics_and_properties_of_a_file_are_not_in_memory() {
    let mut twin = Twin::new(ON_FILE, large());
    let world = &twin.model;
    let (epoch, b, c) = (world.epoch, world.b, world.c);
    let topic = [b't'; 250];
    let on_topic = |message| {
        long(
            &altered(message, |admit| admit.topic = bytes(&topic)),
            message_number(message),
        )
    };
    let commands = [
        on_topic(&world.admission(1, 2, b"for two", &[b, c])),
        on_topic(&world.admission(2, 3, b"", &[b])),
        // An exchange alone keeps it.
        on_topic(&world.admission(3, 4, b"for nobody", &[])),
        long(&sent(&qos1(&world.admission(4, 5, b"sent", &[b, c]))), 4),
    ];
    for command in commands {
        assert!(twin.apply(&command).committed_now());
        assert_eq!(twin.in_memory(), (0, 0));
        twin.delivers();
    }
    let mut twin = twin.reopen();
    assert_eq!(twin.in_memory(), (0, 0));
    twin.delivers();
    // What the log brings after a checkpoint stays until the next one.
    twin.files
        .iter_mut()
        .for_each(|files| files.case = IN_THE_LOG);
    let more = long(&twin.model.admission(5, 6, b"more", &[b]), 5);
    let end = finish(epoch, 6, delivery(epoch, 4, 0), b, 1, 4);
    for command in [more, end] {
        assert!(twin.apply(&command).committed_now());
        assert_eq!(twin.in_memory(), (1, 1));
    }
    let mut twin = twin.reopen();
    assert_eq!(twin.in_memory(), (1, 1));
    twin.delivers();
}

fn message_number(message: &Command) -> u8 {
    let sequence = operation(message).sequence().get();
    u8::try_from(sequence).expect("small")
}

/// The retained value of a topic keeps its topic and its properties, which a
/// replay copies. They leave with its place, at once if the file holds them,
/// and what waits is sent as it was.
#[test]
fn a_retained_value_that_is_replaced_leaves_the_memory() {
    for replaced in [&b"new"[..], b""] {
        for again in [false, true] {
            let mut twin = Twin::new(ON_FILE, large());
            let world = &twin.model;
            let (epoch, b, c) = (world.epoch, world.b, world.c);
            let value = |world: &World<MemoryStore>, sequence, payload: &[u8], targets: &[_]| {
                let packet = sequence as u16 + 1;
                let message = world.admission(sequence, packet, payload, targets);
                long(&kept(&message, None), sequence as u8)
            };
            let old = value(world, 1, b"old", &[b]);
            let copied = replay(
                epoch,
                10,
                c,
                world.route_revision,
                100_000,
                Qos::AtLeastOnce,
                &[TOPIC],
            );
            for command in [&old, &copied] {
                assert!(twin.apply(command).committed_now());
                assert_eq!(twin.in_memory(), (0, 1), "the value alone");
            }
            if again {
                twin = twin.reopen();
                assert_eq!(twin.in_memory(), (0, 1));
            }
            twin.model.route_revision = twin.state().route_revision;
            twin.files
                .iter_mut()
                .for_each(|files| files.case = IN_THE_LOG);
            let new = value(&twin.model, 2, replaced, &[]);
            assert!(twin.apply(&new).committed_now());
            let held = usize::from(!replaced.is_empty());
            // At QoS 2 its exchange keeps a message that has no receiver.
            assert_eq!(twin.in_memory(), (held, 1), "the old one has left");
            twin.delivers();
            // As a kill leaves it: the log has the value that took its place.
            let mut twin = twin.reopen();
            assert_eq!(twin.in_memory(), (held, 1));
            twin.delivers();
            twin.files.iter_mut().for_each(|files| files.case = ON_FILE);
            let mut twin = twin.reopen();
            assert_eq!(twin.in_memory(), (0, held));
            twin.delivers();
            let copy = delivery(epoch, 100_000, 0);
            for command in [
                claim(epoch, 20, copy, c, 1),
                finish(epoch, 21, copy, c, 1, 20),
            ] {
                assert!(twin.apply(&command).committed_now());
            }
            twin.delivers();
        }
    }
}

/// A checkpoint takes the value that was replaced after the one before.
#[test]
fn a_value_replaced_before_its_checkpoint_leaves_with_it() {
    let mut twin = Twin::new(IN_THE_LOG, large());
    let b = twin.model.b;
    for (sequence, payload) in [(1, b"old"), (2, b"new")] {
        let message = twin
            .model
            .admission(sequence, 2 + sequence as u16, payload, &[b]);
        let command = long(&kept(&message, None), sequence as u8);
        assert!(twin.apply(&command).committed_now());
    }
    assert_eq!(twin.in_memory(), (2, 2));
    twin.files.iter_mut().for_each(|files| files.case = ON_FILE);
    twin.checkpoint();
    assert_eq!(twin.in_memory(), (0, 1));
    twin.delivers();
}

/// The claim that came with a message is still the one of its operation when
/// the message has left the memory: a PUBACK ends it, once.
#[test]
fn a_claim_of_a_message_that_left_ends_once() {
    for again in [false, true] {
        let mut twin = Twin::new(ON_FILE, large());
        let world = &twin.model;
        let (epoch, b, c) = (world.epoch, world.b, world.c);
        let message = sent(&qos1(&world.admission(1, 2, b"sent", &[b, c])));
        assert!(twin.apply(&message).committed_now());
        let mut twin = if again { twin.reopen() } else { twin };
        assert_eq!(twin.in_memory(), (0, 0));
        let copy = delivery(epoch, 1, 0);
        let another = finish(epoch, 2, copy, b, 1, 7);
        assert!(!twin.apply(&another).committed_now());
        let end = finish(epoch, 3, copy, b, 1, 1);
        assert!(twin.apply(&end).committed_now());
        let mut twin = if again { twin.reopen() } else { twin };
        assert!(!twin.apply(&end).committed_now());
        let end_again = finish(epoch, 4, copy, b, 1, 1);
        assert!(!twin.apply(&end_again).committed_now());
        assert_eq!(twin.state().obligations.len(), 1);
        twin.delivers();
    }
}
