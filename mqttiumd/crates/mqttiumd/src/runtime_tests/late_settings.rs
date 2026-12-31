//! The core knows a connection from its settings on. They wait in the ordinary
//! lane, which the answers of the store that open its session can pass when the
//! head of that lane waits for room. The session opens behind them all the
//! same, and those of a connection that is gone are nothing.
use super::qos0_order::{PLAIN, TOPIC, both_modes, client, payloads, publish, quiet};
use super::qos0_order::{settle, subscribe};
use super::*;
use std::net::Shutdown;

/// The settings of a connection, out of their lane.
pub(super) fn taken(runtime: &mut Runtime<'_>) -> Input {
    let at = (runtime.inputs.iter())
        .position(|input| matches!(input, Input::ConnectionSettings { .. }))
        .expect("its settings");
    runtime.inputs.remove(at).unwrap()
}

/// A client whose settings are held back.
fn asked(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream, Input) {
    let (generation, socket) = peer(runtime);
    runtime.connect(generation, connect).unwrap();
    let settings = taken(runtime);
    (generation, socket, settings)
}

/// A client that sets no Maximum Packet Size is sent no packet longer than the
/// broker can write: the core knows that length, and says that it is lost.
#[test]
fn a_client_without_a_limit_has_that_of_the_codec() {
    with_runtime(1024, |runtime, _| {
        for (asks, has) in [(u32::MAX, net::MAX_PACKET_BYTES as u32), (99, 99)] {
            let mut connect = no_keep_alive(b"client");
            connect.max_packet_size = asks;
            let (_, _socket, settings) = asked(runtime, connect);
            let Input::ConnectionSettings {
                maximum_packet_size,
                ..
            } = settings
            else {
                unreachable!()
            };
            assert_eq!(maximum_packet_size, has);
        }
    });
}

/// `asked`, once the store has answered that its session may open.
fn held(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream, Input) {
    let client = asked(runtime, connect);
    until(runtime, |r| {
        (r.will_connects.get(client.0)).is_none_or(|waiting| waiting.step() == Step::Settings)
    });
    client
}

/// A client connected though its settings came late.
pub(super) fn connected(
    runtime: &mut Runtime<'_>,
    connect: codec::Connect,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket, settings) = held(runtime, connect);
    quiet(runtime);
    runtime.queue(settings).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

fn no_keep_alive(client_id: &[u8]) -> codec::Connect {
    codec::Connect {
        keep_alive: 0,
        ..connect_packet(client_id)
    }
}

#[test]
fn a_client_whose_settings_come_late_gets_what_is_live() {
    both_modes(|mode, runtime, _| {
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        let (reader, mut socket) = connected(runtime, no_keep_alive(b"reader"));
        subscribe(runtime, reader, TOPIC, 0);
        settle(runtime);
        for body in *b"abc" {
            quiet(runtime);
            publish(runtime, publisher, PLAIN, TOPIC, body);
        }
        let read = payloads(runtime, &mut socket, 3, false);
        assert_eq!(read, "abc", "{mode}");
    });
}

/// Its Will goes first, once, then its session opens.
#[test]
fn a_client_with_a_will_comes_back_though_its_settings_come_late() {
    let with_will = || codec::Connect {
        will: Some(mqttiumd_contract::will::WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(&[TOPIC], 1024).unwrap(),
            payload: SharedBytes::copy_from(b"w", 1024).unwrap(),
            properties: Default::default(),
        }),
        ..no_keep_alive(b"back")
    };
    both_modes(|mode, runtime, _| {
        let (watcher, mut watching) = client(runtime, b"watcher", 8);
        subscribe(runtime, watcher, TOPIC, 0);
        settle(runtime);
        let (lost, mut socket) = peer(runtime);
        runtime.connect(lost, with_will()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut socket).0, 0x20);
        drop(socket);
        until(runtime, |r| !r.peers.contains_key(&lost));
        let (back, mut socket, settings) = held(runtime, with_will());
        assert_eq!(payloads(runtime, &mut watching, 1, false), "w", "{mode}");
        runtime.queue(settings).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let (kind, body) = read_frame(&mut socket);
        assert_eq!((kind, body[0]), (0x20, 1), "{mode}: the session");
        publish(runtime, back, PLAIN, TOPIC, b'x');
        assert_eq!(payloads(runtime, &mut watching, 1, false), "x", "{mode}");
    });
}

/// More clients leave than the core remembers closes. Each is let go while its
/// session waits to open, and its settings, which come after, give the core no
/// connection. The last one connects again.
#[test]
fn a_client_that_leaves_before_its_settings_come_leaves_nothing() {
    both_modes(|mode, runtime, _| {
        let mut gone = Vec::new();
        for name in b'a'..=b'l' {
            let (generation, socket, settings) = held(runtime, no_keep_alive(&[name]));
            let waits = runtime.will_connects.contains(generation);
            assert!(waits, "{mode}: the session opened");
            drop(socket);
            until(runtime, |r| !r.peers.contains_key(&generation));
            assert!(runtime.will_connects.is_empty() && runtime.session_requests.is_empty());
            gone.push((generation, settings));
        }
        until(runtime, |r| r.closing_facts() == 0);
        let mut known = 0;
        for (generation, settings) in gone {
            runtime.queue(settings).unwrap();
            settle(runtime);
            known += usize::from(runtime.owner.knows_connection(generation));
        }
        assert_eq!(known, 0, "{mode}: connections that nothing ends");
        let _ = client(runtime, b"l", 8);
    });
}

/// A client that sends a CONNECT, a message and maybe a DISCONNECT at once and
/// ends its side of the stream: its session opens and the message is taken, its
/// settings `late` or not. The CONNACK has left when the connection ends, unless
/// a DISCONNECT ended it, which waits for no answer.
#[test]
fn a_client_that_sends_everything_at_once_and_ends_is_served() {
    for case in 0..8 {
        let (tls, late, disconnects) = (case & 1 != 0, case & 2 != 0, case & 4 != 0);
        both_modes(|mode, runtime, directory| {
            let case = format!("{mode}, tls {tls}, late {late}, disconnects {disconnects}");
            let (watcher, mut watching) = client(runtime, b"watcher", 8);
            subscribe(runtime, watcher, TOPIC, 0);
            settle(runtime);
            let mut bytes = connect_then_subscribe(b"once");
            bytes.truncate(bytes.len() - 11);
            bytes.extend_from_slice(&[0x32, 7, 0, 1, TOPIC, 0, 1, 0, b'x']);
            if disconnects {
                bytes.extend_from_slice(&[0xe0, 0]);
            }
            let (generation, mut stream): (_, Box<dyn Read>) = if tls {
                let (generation, mut client) = tls_test_peer(runtime, directory);
                client.write_all(&bytes).unwrap();
                client.conn.send_close_notify();
                client.flush().unwrap();
                client.sock.shutdown(Shutdown::Write).unwrap();
                (generation, Box::new(client))
            } else {
                let (generation, mut client) = peer(runtime);
                client.write_all(&bytes).unwrap();
                client.shutdown(Shutdown::Write).unwrap();
                (generation, Box::new(client))
            };
            // All of it is there before the first visit.
            std::thread::sleep(Duration::from_millis(50));
            if late {
                let deadline = Instant::now() + PATIENCE;
                while !(runtime.inputs.iter())
                    .any(|input| matches!(input, Input::ConnectionSettings { .. }))
                {
                    assert!(Instant::now() < deadline, "{case}: no CONNECT");
                    runtime.connections().unwrap();
                    std::thread::sleep(Duration::from_millis(1));
                }
                let settings = taken(runtime);
                until(runtime, |r| {
                    (r.will_connects.get(generation))
                        .is_none_or(|waiting| waiting.step() == Step::Settings)
                });
                quiet(runtime);
                runtime.queue(settings).unwrap();
            }
            assert_eq!(payloads(runtime, &mut watching, 1, false), "x", "{case}");
            until(runtime, |r| !r.peers.contains_key(&generation));
            if !disconnects {
                let (kind, body) = read_frame(&mut stream);
                assert_eq!((kind, body[1]), (0x20, 0), "{case}: the answer");
            }
        });
    }
}

/// How the first of two CONNECTs of a client stops being waited for.
#[derive(Clone, Copy, Debug, PartialEq)]
enum First {
    Leaves,
    Opens,
    RunsOutOfTime,
}

/// The store is not asked for a CONNECT while an earlier one of its client
/// awaits its settings. Once that one is gone, whatever ended it, the later one
/// is due and gets the session, its own settings applied before or after.
#[test]
fn a_connect_behind_one_that_awaits_its_settings_gets_the_session() {
    for (goes, early) in [First::Leaves, First::Opens, First::RunsOutOfTime]
        .into_iter()
        .flat_map(|goes| [(goes, true), (goes, false)])
    {
        both_modes(|mode, runtime, _| {
            let case = format!("{mode}, {goes:?}, early {early}");
            let clock = crate::mono::Frozen::at(Instant::now());
            let (first, before, its_settings) = held(runtime, no_keep_alive(b"back"));
            clock.advance(Duration::from_secs(1));
            let (second, mut socket, settings) = asked(runtime, no_keep_alive(b"back"));
            let mut settings = Some(settings);
            if early {
                runtime.queue(settings.take().unwrap()).unwrap();
            }
            settle(runtime);
            assert!(
                !runtime.will_connects.get(second).unwrap().is_asked(),
                "{case}: asked"
            );
            let (mut before, mut its_settings) = (Some(before), Some(its_settings));
            match goes {
                First::Leaves => before = None,
                First::Opens => runtime.queue(its_settings.take().unwrap()).unwrap(),
                First::RunsOutOfTime => {
                    let end = runtime.peers[&first]
                        .connect_at(runtime.started, runtime.limits.settings.bounds.connect)
                        .expect("its deadline");
                    clock.advance(end - clock.now());
                }
            }
            if goes != First::Opens {
                until(runtime, |r| r.session_requests.len() == 1);
                let due = runtime.will_barrier_due(clock.now());
                let asked = (runtime.will_connects.get(second)).is_none_or(|w| w.is_asked());
                assert!(due.is_some() || asked, "{case}: nothing wakes it");
            }
            if let Some(settings) = settings {
                until(runtime, |r| {
                    r.will_connects.get(second).unwrap().step() == Step::Settings
                });
                runtime.queue(settings).unwrap();
            }
            until(runtime, |r| {
                r.session_requests.is_empty() && !r.peers.contains_key(&first)
            });
            drop(before);
            if let Some(late) = its_settings {
                runtime.queue(late).unwrap();
            }
            settle(runtime);
            let (kind, body) = read_frame(&mut socket);
            assert_eq!((kind, body[1]), (0x20, 0), "{case}: the answer");
            assert!(!runtime.owner.knows_connection(first), "{case}");
            let session = runtime.owner.session_for_connection(second);
            assert!(session.is_some(), "{case}: no session");
        });
    }
}

/// The core has no place left for the connection: its session is not opened,
/// even before the connection is closed for it.
#[test]
fn a_connection_the_core_has_no_place_for_opens_no_session() {
    both_modes(|mode, runtime, _| {
        let (generation, socket, settings) = held(runtime, no_keep_alive(b"last"));
        for n in 0..128 {
            let other = Input::ConnectionSettings {
                connection: ConnectionGeneration::new(1_000_000 + n),
                receive_maximum: 8,
                maximum_packet_size: 65536,
            };
            step_settings(runtime, other);
        }
        runtime.test_controls.hold_effects = true;
        runtime.queue(settings).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(!runtime.owner.knows_connection(generation), "{mode}");
        let opens = runtime.lifecycle.all().count() + runtime.owner.lifecycle_count();
        assert_eq!(opens, 0, "{mode}: a session opens");
        runtime.test_controls.hold_effects = false;
        until(runtime, |r| !r.peers.contains_key(&generation));
        assert!(runtime.will_connects.is_empty() && runtime.session_requests.is_empty());
        drop(socket);
    });
}
