//! Who waits for a message to more receivers than an ordinary command lists
//! (`runtime/wide_line.rs`, model `MWideTurns`). The store takes its turns when
//! the test lets it: one such message is alone in its commit.
use super::qos0_beside_commands::{AT_LEAST_ONCE, DISCONNECT, Held, passing};
use super::qos0_order::{KEPT, PLAIN, client, payloads, publish, settle, subscribe};
use super::*;
use mqttiumd_contract::wide::MIN_WIDE_TARGETS;
use mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
use std::sync::OnceLock;

/// The topic of the wide messages, that of the others, and one without messages.
const WIDE: u8 = b'w';
const FEW: u8 = b'f';
const OTHER: u8 = b'o';
/// The clients connected at once while the receivers are made.
const BATCH: usize = 12;
/// Clients that connect together: more than two groups take, for one or two go
/// before the answer to the first wide message is known.
const ARRIVING: usize = 7 * MAX_CONCURRENT_SESSION_OPENS / 2;

type Done<'a> = Box<dyn Fn(&World<'_, '_>) -> bool + 'a>;

struct World<'r, 'w> {
    runtime: &'r mut Runtime<'w>,
    gate: Arc<TurnGate>,
    /// The wide messages whose commit the runtime knows.
    stored: usize,
    /// The CONNECTs that waited when a wide message was given to the store. The
    /// store may still take them first here, for it takes nothing until its
    /// next turn.
    passed: usize,
}

/// The files of a store, by name.
type Files = Vec<(std::ffi::OsString, Vec<u8>)>;

/// On a store where as many sessions as a wide command needs subscribe to
/// `WIDE`, and are away. The store in memory has no turns to take:
/// `a_flow_of_wide_messages_holds_nobody_for_more_than_one`, on the executable,
/// plays the three.
fn with_receivers(test: impl Fn(World<'_, '_>)) {
    // Made once for all the tests, which would spend most of their time on it.
    static STORES: [OnceLock<Files>; 2] = [const { OnceLock::new() }; 2];
    let gated: [fn(Arc<TurnGate>) -> TestWriter; 2] =
        [TestWriter::LogGated, TestWriter::DurableGated];
    let modes = ["log", "durable"].into_iter().zip(gated).zip(&STORES);
    for ((mode, writer), store) in modes {
        eprintln!("{mode}");
        let directory = Directory::new();
        for (name, bytes) in store.get_or_init(|| receivers(writer)) {
            std::fs::write(directory.0.join(name), bytes).unwrap();
        }
        let gate = Arc::new(TurnGate::default());
        on_store(&directory, writer(Arc::clone(&gate)), |runtime| {
            let sessions = runtime.owner.session_status().sessions;
            assert_eq!(sessions, MIN_WIDE_TARGETS, "all recovered");
            let _held = Held(Arc::clone(&gate));
            test(World {
                runtime,
                gate,
                stored: 0,
                passed: 0,
            });
        });
    }
}

fn on_store(directory: &Directory, writer: TestWriter, test: impl FnOnce(&mut Runtime<'_>)) {
    let sessions = MIN_WIDE_TARGETS as u32 + 128;
    let hooks = Hooks::default();
    with_runtime_at(
        &directory.0,
        1 << 15,
        sessions,
        writer,
        hooks,
        |runtime, _| {
            test(runtime);
        },
    );
}

/// The store that the receivers leave.
fn receivers(writer: fn(Arc<TurnGate>) -> TestWriter) -> Files {
    let directory = Directory::new();
    on_store(&directory, writer(Arc::default()), |runtime| {
        for first in (0..MIN_WIDE_TARGETS).step_by(BATCH) {
            let last = MIN_WIDE_TARGETS.min(first + BATCH);
            let batch: Vec<_> = (first..last)
                .map(|n| {
                    let (generation, socket) = peer(runtime);
                    let connect = codec::Connect {
                        keep_alive: 0,
                        ..connect_packet(format!("receiver-{n}").as_bytes())
                    };
                    runtime.connect(generation, connect).unwrap();
                    (generation, socket)
                })
                .collect();
            until(runtime, |r| r.session_requests.is_empty());
            for (generation, _) in &batch {
                subscribe(runtime, *generation, WIDE, 1);
            }
            for (generation, mut socket) in batch {
                assert_eq!(served_frame(runtime, &mut socket).0, 0x20);
                assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
                runtime.close(generation, "test_close").unwrap();
            }
            until(runtime, |r| r.peers.is_empty());
        }
        settle(runtime);
    });
    let files = std::fs::read_dir(&directory.0).unwrap().map(Result::unwrap);
    files
        .filter(|file| file.file_type().unwrap().is_file() && file.file_name() != "events.jsonl")
        .map(|file| (file.file_name(), std::fs::read(file.path()).unwrap()))
        .collect()
}

impl World<'_, '_> {
    fn client(&mut self, name: &str) -> (ConnectionGeneration, TcpStream) {
        client(self.runtime, name.as_bytes(), 8)
    }

    /// A CONNECT, not answered yet.
    fn arrives(&mut self, name: &str) -> (ConnectionGeneration, TcpStream) {
        let (generation, socket) = peer(self.runtime);
        let connect = passing(name.as_bytes());
        self.runtime.connect(generation, connect).unwrap();
        (generation, socket)
    }

    /// A session of `name` with a subscription stays: the CONNECT that ends it
    /// changes the routes.
    fn leaves_a_session(&mut self, name: &str) {
        let (generation, mut socket) = self.client(name);
        subscribe(self.runtime, generation, OTHER, 1);
        assert_eq!(served_frame(self.runtime, &mut socket).0, 0x90);
        self.runtime.close(generation, "test_close").unwrap();
        until(self.runtime, |r| !r.peers.contains_key(&generation));
        settle(self.runtime);
    }

    /// The packets in the common line. The read of the Wills has a place there
    /// too, whenever it is owed.
    fn in_line(&self) -> usize {
        (self.runtime.deferred_inputs.iter())
            .filter(|input| deferral_connection(input).is_some())
            .count()
    }

    /// The message to `FEW` is retained: it needs the store without a receiver.
    fn publishes(&mut self, from: ConnectionGeneration, topic: u8, id: u8) {
        let retained = u8::from(topic == FEW);
        publish(self.runtime, from, AT_LEAST_ONCE | retained, topic, id);
    }

    /// Serves the runtime until it does nothing more without the store.
    fn serve(&mut self) {
        let mut still = 0;
        while still < 20 {
            let before = self.runtime.progress;
            let in_flight = self.runtime.owner.wide_commands_full();
            let gone = self.runtime.owner.wide_commands();
            let waiting = self.runtime.lifecycle.opens_waiting() + self.runtime.will_connects.len();
            pump(self.runtime);
            self.stored += usize::from(in_flight && !self.runtime.owner.wide_commands_full());
            if self.runtime.owner.wide_commands() != gone {
                self.passed += waiting;
            }
            still = if self.runtime.progress == before {
                still + 1
            } else {
                0
            };
        }
    }

    /// The store takes one turn, and the runtime applies its answers.
    fn turn(&mut self) {
        self.serve();
        self.gate.grant_turn();
        self.serve();
    }

    /// The store takes its turns until `done`.
    fn turns_until(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        for _ in 0..100 {
            if done(self) {
                return;
            }
            self.turn();
        }
        panic!("{what}");
    }

    /// Whether the message `id` of `from` is stored.
    fn stored(&self, from: ConnectionGeneration, id: u8) -> bool {
        let runtime = &self.runtime;
        let waits = |input: &Input| {
            matches!(input, Input::Packet {
                connection,
                packet: InboundPacket::Publish { packet_id: Some(packet), .. },
                ..
            } if *connection == from && packet.get() == u16::from(id))
        };
        let session = runtime.peers.get(&from).unwrap().session.unwrap();
        let mut lanes = (runtime.inputs.all()).chain(runtime.deferred_inputs.all());
        !lanes.any(waits)
            && (runtime.owner)
                .exchange(session, InboundPacketId::new(u16::from(id)).unwrap())
                .is_none()
    }

    /// Lets the store take turns until each of `done` holds, and says how many
    /// wide messages it has committed by then.
    fn stored_before(&mut self, done: &[&dyn Fn(&Self) -> bool]) -> Vec<usize> {
        let mut before = vec![None; done.len()];
        for _ in 0..200 {
            for (done, before) in done.iter().zip(&mut before) {
                if before.is_none() && done(self) {
                    *before = Some(self.stored);
                }
            }
            if before.iter().all(Option::is_some) {
                break;
            }
            self.turn();
        }
        let answered: Option<Vec<usize>> = before.iter().copied().collect();
        answered.unwrap_or_else(|| panic!("no answer for some: {before:?}"))
    }
}

/// A client whose session has a subscription and ends with its connection: that
/// end changes the routes.
fn leaving(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let ends = SessionExpiry::OnDisconnect;
    let (leaving, mut socket) = external_release::connected(runtime, b"leaving", ends);
    subscribe(runtime, leaving, OTHER, 1);
    assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
    (leaving, socket)
}

/// `name`, connected, whose Will is to the receivers of `WIDE`.
fn with_a_will(runtime: &mut Runtime<'_>, name: &str) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let mut connect = will_connect(name.as_bytes(), SessionExpiry::After(600));
    connect.keep_alive = 0;
    connect.will.as_mut().expect("a Will").topic = SharedBytes::copy_from(&[WIDE], 1).unwrap();
    runtime.connect(generation, connect).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    (generation, client)
}

fn connected(world: &World<'_, '_>, generation: ConnectionGeneration) -> bool {
    let peer = world.runtime.peers.get(&generation);
    peer.expect("it waits for its CONNACK").connected
}

/// A client sends its wide messages without a pause. The others wait for one
/// of them at most: the clients that connect, and a small message and a
/// SUBSCRIBE that come while the end of a session changes the routes.
#[test]
fn the_others_wait_for_one_wide_message() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        let (small, _small) = world.client("small");
        let (reader, _reader) = world.client("reader");
        let (leaving, _left) = leaving(world.runtime);
        world.gate.close();
        for id in 1..=8 {
            world.publishes(publisher, WIDE, id);
        }
        world.serve();
        assert!(world.runtime.owner.wide_commands_full());
        assert_eq!(world.runtime.deferred_inputs.wide_packets(), 7, "aside");
        assert_eq!(world.in_line(), 0);
        // They come while the store commits the first one: the end of a session
        // first, so that it has a place among them.
        world.runtime.close(leaving, "test_close").unwrap();
        // It ends all that it was given, for a read may come before the message
        // and take a turn. The runtime learns nothing of it yet.
        world.gate.grant();
        let arrived: Vec<_> = (0..ARRIVING)
            .map(|n| world.arrives(&format!("arriving-{n}")))
            .collect();
        // The answer to the first one lets a group go: the store takes no other
        // turn unless that is not enough.
        world.serve();
        assert_eq!(world.stored, 1);
        world.turns_until("a group of them goes", |world| {
            world.runtime.owner.lifecycle_count() > 1
        });
        assert!(world.runtime.owner.lifecycle_mutates_routes());
        let runtime = &world.runtime;
        let left = runtime.lifecycle.opens_waiting() + runtime.will_connects.len();
        assert!(
            left > MAX_CONCURRENT_SESSION_OPENS,
            "more than a group is left: {left}"
        );
        assert_eq!(
            runtime.deferred_inputs.wide_packets(),
            7,
            "aside until the others went"
        );
        world.publishes(small, FEW, 1);
        subscribe(world.runtime, reader, FEW, 1);
        world.serve();
        assert_eq!(world.in_line(), 2, "they wait for it");
        let subscribed = |world: &World<'_, '_>| {
            !world.runtime.deferred_inputs.holds_packets_of(reader)
                && world.runtime.owner.changes_in_flight() == ChangesInFlight::None
        };
        let mut done: Vec<Done<'_>> = vec![
            Box::new(move |world: &World<'_, '_>| world.stored(small, 1)),
            Box::new(subscribed),
        ];
        for (generation, _) in &arrived {
            let generation = *generation;
            done.push(Box::new(move |world: &World<'_, '_>| {
                connected(world, generation)
            }));
        }
        let done: Vec<&dyn Fn(&World<'_, '_>) -> bool> = done.iter().map(|d| &**d).collect();
        let before = world.stored_before(&done);
        assert!(before.iter().all(|&stored| stored <= 1), "{before:?}");
        assert_eq!(world.passed, 0, "the second went before some CONNECTs");
        let last = world.stored_before(&[&|world| world.stored(publisher, 8)]);
        assert_eq!(last, [8], "nothing is lost, one at a time");
    });
}

/// A message of another client waits in the line, for a CONNECT that ends a
/// session with subscriptions. The
/// wide messages of the publisher wait aside, or in the same line before it
/// when they came during that CONNECT: nobody knows yet that they are wide.
/// Either way they go behind it: it has waited for a wide one already.
#[test]
fn a_wide_message_goes_behind_what_waits_in_the_line() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        let (small, _small) = world.client("small");
        let mut sockets = Vec::new();
        for (id, aside) in [(1, true), (3, false)] {
            let arriving = format!("arriving-{id}");
            world.leaves_a_session(&arriving);
            world.gate.close();
            let (arriving, socket) = world.arrives(&arriving);
            sockets.push(socket);
            world.runtime.test_controls.hold_lifecycle_plan = true;
            world.turns_until("its Will is read", |w| w.runtime.will_connects.is_empty());
            world.stored = 0;
            world.publishes(publisher, WIDE, id);
            world.serve();
            if aside {
                world.publishes(publisher, WIDE, id + 1);
                world.serve();
            }
            world.runtime.test_controls.hold_lifecycle_plan = false;
            world.serve();
            assert!(world.runtime.owner.wide_commands_full());
            assert_eq!(world.runtime.owner.lifecycle_count(), 1);
            if !aside {
                world.publishes(publisher, WIDE, id + 1);
            }
            world.publishes(small, FEW, id);
            world.serve();
            assert_eq!(
                world.runtime.deferred_inputs.wide_packets(),
                usize::from(aside)
            );
            assert_eq!(world.in_line(), 2 - usize::from(aside));
            let before = world.stored_before(&[
                &|world| world.stored(small, id),
                &|world| connected(world, arriving),
                &|world| world.stored(publisher, id + 1),
            ]);
            assert!(before[0] <= 1 && before[1] <= 1, "{aside}: {before:?}");
            assert_eq!(before[2], 2, "aside: {aside}");
            world.gate.free();
            settle(world.runtime);
        }
    });
}

/// A CONNECT waits when a wide message is stored, whose client has nothing
/// more to send, and it goes before the next wide message, though that one
/// comes when nothing else is in its way.
#[test]
fn a_new_wide_message_does_not_pass_a_connect_that_waits() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        world.gate.close();
        let (arriving, _socket) = world.arrives("arriving");
        world.runtime.test_controls.hold_lifecycle_plan = true;
        world.turns_until("its Will is read", |w| w.runtime.will_connects.is_empty());
        world.publishes(publisher, WIDE, 1);
        world.turns_until("the first is stored", |world| world.stored == 1);
        world.publishes(publisher, WIDE, 2);
        world.serve();
        assert_eq!(
            world.runtime.deferred_inputs.wide_packets(),
            1,
            "it takes no place"
        );
        world.runtime.test_controls.hold_lifecycle_plan = false;
        let before = world.stored_before(&[&|world| connected(world, arriving), &|world| {
            world.stored(publisher, 2)
        }]);
        assert_eq!(before, [1, 2]);
    });
}

/// A small message waits in the line for room for its answer when a wide one
/// is stored. The next wide one comes only then, and goes behind it.
#[test]
fn a_new_wide_message_does_not_pass_the_line() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        let (small, _small) = world.client("small");
        world.gate.close();
        world.publishes(publisher, WIDE, 1);
        world.serve();
        FORCE_REPLY_ROOM.with(|room| room.set(Some(0)));
        world.publishes(small, FEW, 1);
        world.turns_until("the first is stored", |world| world.stored == 1);
        let state = world.runtime.rest_report();
        assert_eq!(world.in_line(), 1, "it still waits: {state}");
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        world.publishes(publisher, WIDE, 2);
        let before = world.stored_before(&[&|world| world.stored(small, 1), &|world| {
            world.stored(publisher, 2)
        }]);
        assert_eq!(before, [1, 2]);
    });
}

/// The first step of a CONNECT is the read of its client's Will, which the
/// store may answer after the wide message in flight: it counts from then.
#[test]
fn a_connect_is_counted_from_its_first_step() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        world.gate.close();
        world.publishes(publisher, WIDE, 1);
        world.publishes(publisher, WIDE, 2);
        world.serve();
        let (arriving, _socket) = world.arrives("arriving");
        world.runtime.test_controls.hold_barrier_of = Some(arriving);
        world.turns_until("the first is stored", |world| {
            world.stored == 1 && world.runtime.test_controls.held_barrier.is_some()
        });
        assert!(world.runtime.will_connects.contains_key(&arriving));
        assert_eq!(
            world.runtime.deferred_inputs.wide_packets(),
            1,
            "the second waits for it"
        );
        let answer = world
            .runtime
            .test_controls
            .held_barrier
            .take()
            .expect("held");
        world.runtime.apply_control_response(answer).unwrap();
        let before = world.stored_before(&[&|world| connected(world, arriving)]);
        assert_eq!(before, [1]);
    });
}

/// Others connect all the time, each before the one before it has gone: only
/// those that waited when the place was free go before the next wide message.
#[test]
fn clients_that_connect_without_a_pause_do_not_hold_a_wide_message() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        world.gate.close();
        world.publishes(publisher, WIDE, 1);
        world.publishes(publisher, WIDE, 2);
        let mut arrived = vec![world.arrives("arriving")];
        while !world.stored(publisher, 2) {
            assert!(arrived.len() <= 8, "behind {} CONNECTs", arrived.len());
            world.serve();
            world.gate.grant_turn();
            // The answers of that turn are not applied yet.
            arrived.push(world.arrives(&format!("arriving-{}", arrived.len())));
            world.serve();
        }
    });
}

/// The others leave no pass without work: the next wide message goes once they
/// have had the core for as long as the last one held it.
#[test]
fn a_wide_message_goes_though_no_pass_is_empty() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        let (small, _small) = world.client("small");
        world.gate.close();
        world.publishes(publisher, WIDE, 1);
        world.publishes(publisher, WIDE, 2);
        world.serve();
        assert!(world.runtime.owner.wide_commands_full());
        assert_eq!(world.runtime.deferred_inputs.wide_packets(), 1, "aside");
        let gone = world.runtime.owner.wide_commands();
        world.gate.free();
        let deadline = Instant::now() + Duration::from_secs(10);
        while world.runtime.owner.wide_commands() == gone {
            assert!(Instant::now() < deadline, "it waits for an empty pass");
            // As a socket is read: only with room. The turns of the receivers
            // fill the queue at first.
            if world.runtime.ordinary_room() >= 2 {
                publish(world.runtime, small, PLAIN, FEW, b'x');
            }
            pump(world.runtime);
        }
    });
}

/// The packets of one connection keep their order, and all that it sent before
/// its DISCONNECT is taken.
#[test]
fn a_client_that_leaves_waits_for_its_own_wide_messages() {
    with_receivers(|mut world| {
        let (publisher, mut told) = world.client("publisher");
        world.gate.close();
        for (topic, id) in [(WIDE, 1), (WIDE, 2), (FEW, 3), (WIDE, 4), (FEW, 5)] {
            world.publishes(publisher, topic, id);
        }
        publish(world.runtime, publisher, KEPT, FEW, b'k');
        (world.runtime)
            .packet(publisher, DISCONNECT, Vec::new())
            .unwrap();
        // The third could go beside the first. It goes behind the second.
        let session = world.runtime.peers[&publisher].session.unwrap();
        let third = InboundPacketId::new(3).unwrap();
        world.turns_until("the third goes", |world| {
            world.runtime.owner.exchange(session, third).is_some()
        });
        assert!(world.stored(publisher, 2), "in this order");
        world.gate.free();
        until(world.runtime, |r| !r.peers.contains_key(&publisher));
        // The turns of the receivers fill the lane, where a CONNECT needs room.
        settle(world.runtime);
        // Its connection ends with its DISCONNECT, answered or not.
        let mut answers = Vec::new();
        told.read_to_end(&mut answers).unwrap();
        let mut left = &answers[..];
        for id in 1.. {
            let [kind, length, rest @ ..] = left else {
                break;
            };
            let (body, next) = rest.split_at(usize::from(*length));
            assert_eq!((*kind, &body[..2]), (0x40, &[0, id][..]), "in this order");
            left = next;
        }
        let (receiver, mut socket) = world.client("receiver-0");
        let stored = payloads(world.runtime, &mut socket, 3, true);
        assert_eq!(stored, "\u{1}\u{2}\u{4}", "all of them, in this order");
        world.runtime.close(receiver, "test_close").unwrap();
        let (reader, mut socket) = world.client("reader");
        subscribe(world.runtime, reader, FEW, 1);
        assert_eq!(served_frame(world.runtime, &mut socket).0, 0x90);
        let kept = served_frame(world.runtime, &mut socket);
        assert_eq!(kept.1.last(), Some(&b'k'), "the retained message is kept");
    });
}

/// The turn of a message comes, and it takes no place: a receiver has left, so
/// its command is an ordinary one; or its client has gone. No answer to a wide
/// command wakes the next one then.
#[test]
fn a_turn_that_takes_no_place_goes_on_to_the_next() {
    with_receivers(|mut world| {
        let (first, _first) = world.client("first");
        let (second, _second) = world.client("second");
        let (third, _third) = world.client("third");
        world.gate.close();
        world.publishes(first, WIDE, 1);
        world.serve();
        world.publishes(second, WIDE, 1);
        world.publishes(first, WIDE, 2);
        world.publishes(third, WIDE, 1);
        world.serve();
        assert_eq!(world.runtime.deferred_inputs.wide_packets(), 3);
        world.runtime.close(second, "test_close").unwrap();
        world.stored_before(&[&|world| world.stored(first, 2), &|world| {
            world.stored(third, 1)
        }]);

        // `receiver-0` leaves the filter while the next one is in flight.
        world.gate.free();
        let (receiver, mut socket) = world.client("receiver-0");
        until(world.runtime, |r| r.inflight.is_empty());
        world.gate.close();
        world.publishes(first, WIDE, 3);
        world.serve();
        world.publishes(first, WIDE, 4);
        world.publishes(third, WIDE, 2);
        (world.runtime)
            .packet(receiver, 0xa2, vec![0, 2, 0, 0, 1, WIDE])
            .unwrap();
        world.serve();
        assert_eq!(world.runtime.deferred_inputs.wide_packets(), 2);
        world.stored_before(&[&|world| world.stored(first, 4), &|world| {
            world.stored(third, 2)
        }]);
        assert!(!world.runtime.owner.wide_commands_full());
        world.gate.free();
        let mut answers = Vec::new();
        while !answers.contains(&0xb0) {
            answers.push(served_frame(world.runtime, &mut socket).0);
        }
    });
}

/// Two clients change their subscriptions in turn: at each answer one waits
/// and the other is with the store. A wide message whose turn has come is
/// refused for that, and keeps its turn: it goes at the next answer. It holds
/// nobody who could go: a message at QoS 0 names no route.
#[test]
fn a_wide_message_keeps_its_turn_while_the_subscriptions_change() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        let (small, _small) = world.client("small");
        let (reader, mut read) = world.client("reader");
        subscribe(world.runtime, reader, FEW, 1);
        assert_eq!(served_frame(world.runtime, &mut read).0, 0x90);
        let (first, second) = (world.client("changing-0"), world.client("changing-1"));
        let (changing, mut told) = ([first.0, second.0], [first.1, second.1]);
        for socket in &told {
            let short = Some(Duration::from_millis(1));
            socket.set_read_timeout(short).unwrap();
        }
        world.gate.close();
        let change = |world: &mut World<'_, '_>, n: usize| {
            let filter = b'0' + u8::try_from(n).unwrap();
            subscribe(world.runtime, changing[n % 2], filter, 1);
            world.serve();
        };
        change(&mut world, 0);
        world.publishes(publisher, WIDE, 1);
        change(&mut world, 1);
        let mut answered = 0;
        for _ in 0..100 {
            publish(world.runtime, small, 0x30, FEW, b'a');
            assert_eq!(payloads(world.runtime, &mut read, 1, false).len(), 1);
            world.turn();
            let before = answered;
            for socket in &mut told {
                while let Ok((kind, _)) = try_read_frame(socket) {
                    assert_eq!(kind, 0x90, "SUBACK");
                    answered += 1;
                }
            }
            if world.runtime.owner.wide_commands_full() || answered == 8 {
                break;
            }
            if answered != before {
                change(&mut world, 1 + answered);
            }
        }
        // One change was before it, and one passed it while it had no turn.
        assert_eq!(answered, 2);
        world.stored_before(&[&|world| world.stored(publisher, 1)]);
    });
}

/// A Will to as many receivers is with the store: the end of a session with
/// subscriptions, which may take one of them away, goes after its answer.
#[test]
fn a_session_command_waits_for_a_wide_will_before_it() {
    with_receivers(|world| {
        let World { runtime, gate, .. } = world;
        let (leaving, _left) = leaving(runtime);
        let (dying, _client) = with_a_will(runtime, "dying");
        runtime.test_controls.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        let page = runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, |r| r.owner.will_status().admission_pending);
        runtime.close(leaving, "test_close").unwrap();
        // Its command is planned, and stays in the box.
        until(runtime, |r| r.owner.lifecycle_count() == 1);
        for _ in 0..3 {
            pump(runtime);
        }
        let live = |r: &Runtime<'_>, id: &OperationId| r.owner.lifecycle_operation_is_live(*id);
        let mut commands = runtime.lifecycle_inflight.values();
        assert!(!commands.any(|id| live(runtime, id)), "the end passed it");
        gate.free();
        until(runtime, |r| {
            !r.owner.will_status().admission_pending && r.owner.lifecycle_count() == 0
        });
    });
}

/// Three clients die together, each with a Will to as many receivers, beside one
/// that publishes as wide messages without a pause. The Wills take their turns
/// as those of one client: they and the publisher go one after the other, and a
/// client that connects waits for one commit at most.
#[test]
fn the_wills_take_their_turns_as_one_client() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        let dying: Vec<_> = (0..3)
            .map(|n| with_a_will(world.runtime, &format!("dying-{n}")))
            .collect();
        world.runtime.test_controls.hold_will_page = true;
        for (generation, _) in &dying {
            world.runtime.close(*generation, "test_close").unwrap();
        }
        until(world.runtime, |r| {
            !r.test_controls.held_results.is_empty()
                && r.peers.len() == 1
                && r.lifecycle_inflight.is_empty()
        });
        world.gate.close();
        world.publishes(publisher, WIDE, 1);
        world.serve();
        assert!(world.runtime.owner.wide_commands_full());
        world.runtime.test_controls.hold_will_page = false;
        let page = world
            .runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        world.runtime.inputs.push_back(page);
        world.serve();
        for id in 2..=4 {
            world.publishes(publisher, WIDE, id);
        }
        let (arriving, _socket) = world.arrives("arriving");
        let before = world.stored_before(&[
            &|world| connected(world, arriving),
            &|world| world.stored(publisher, 2),
            &|world| world.stored(publisher, 3),
            &|world| world.stored(publisher, 4),
        ]);
        assert!(before[0] <= 1, "{before:?}");
        assert_eq!(before[1..], [3, 5, 7], "a Will before each");
        assert!(!world.runtime.owner.will_status().admission_pending);
        assert!(!world.runtime.owner.wide_will_waits());
    });
}

/// A CONNECT takes the place of a client whose messages wait aside: it waits
/// for them, so they do not wait for it.
#[test]
fn a_connect_that_replaces_the_publisher_is_not_waited_for() {
    with_receivers(|mut world| {
        let (publisher, _told) = world.client("publisher");
        world.gate.close();
        for id in 1..=3 {
            world.publishes(publisher, WIDE, id);
        }
        publish(world.runtime, publisher, KEPT, FEW, b'k');
        world.serve();
        let (successor, mut socket) = world.arrives("publisher");
        let before = world.stored_before(&[&|world| connected(world, successor)]);
        assert_eq!(before, [3], "all that was received before it is stored");
        world.gate.free();
        assert_eq!(served_frame(world.runtime, &mut socket).0, 0x20);
        subscribe(world.runtime, successor, FEW, 1);
        assert_eq!(served_frame(world.runtime, &mut socket).0, 0x90);
        let kept = served_frame(world.runtime, &mut socket);
        assert_eq!(kept.1.last(), Some(&b'k'));
    });
}
