//! A listener whose clients speak MQTT over WebSocket (MQTT 5.0 and 3.1.1,
//! section 6).
use super::admitted_open_deadline::closed_codes;
use super::qos0_order::both_modes;
use super::*;
use crate::config::WebSocket;
use crate::net::{REQUEST, client_frame};

fn over_websocket(runtime: &mut Runtime<'_>) {
    runtime.listeners[0].websocket = Some(Arc::new(WebSocket {
        request_bytes: 4_096,
        origins: Vec::new(),
    }));
}

fn accepted(runtime: &mut Runtime<'_>) -> TcpStream {
    let (client, server) = test_connection();
    let on = crate::security::ListenerId(0);
    assert!(runtime.accept(on, server).unwrap(), "there is room");
    client
}

/// Runs until the client has read `count` bytes more.
fn hears(runtime: &mut Runtime<'_>, client: &mut TcpStream, count: usize) -> Vec<u8> {
    let peek = client.try_clone().unwrap();
    peek.set_nonblocking(true).unwrap();
    until(runtime, |_| {
        let mut there = vec![0; count];
        peek.peek(&mut there).is_ok_and(|held| held == count)
    });
    peek.set_nonblocking(false).unwrap();
    let mut bytes = vec![0; count];
    client.read_exact(&mut bytes).unwrap();
    bytes
}

/// The client asks, and has the answer.
fn opened(runtime: &mut Runtime<'_>, client: &mut TcpStream) {
    client.write_all(REQUEST.as_bytes()).unwrap();
    let answer = hears(runtime, client, 159);
    assert!(answer.starts_with(b"HTTP/1.1 101 "));
    assert!(answer.ends_with(b"Sec-WebSocket-Protocol: mqtt\r\n\r\n"));
}

/// The client connects, subscribes and has the message that it publishes, each
/// packet in a frame, with the coordinator alone and with delivery shards.
#[test]
fn a_client_over_websocket_is_served_as_any_other() {
    both_modes(|mode, runtime, _| {
        over_websocket(runtime);
        let mut client = accepted(runtime);
        opened(runtime, &mut client);
        let mut say = |packet: &[u8]| client.write_all(&client_frame(0x82, packet)).unwrap();
        say(b"\x10\x0e\x00\x04MQTT\x04\x02\x00\x00\x00\x02ws");
        say(b"\x82\x06\x00\x01\x00\x01t\x01");
        say(b"\x32\x06\x00\x01t\x00\x02m");
        // The CONNACK; the SUBACK; then the PUBACK and the message.
        let mut packets = Vec::new();
        while packets.len() < 4 + 5 + 4 + 8 {
            let [first, length] = hears(runtime, &mut client, 2)[..] else {
                unreachable!()
            };
            assert_eq!(first, 0x82, "{mode}");
            packets.extend(hears(runtime, &mut client, length.into()));
        }
        let (first, last) = packets.split_at(4 + 5);
        assert_eq!(first, b"\x20\x02\x00\x00\x90\x03\x00\x01\x01", "{mode}");
        let (puback, message) = (b"\x40\x02\x00\x02", b"\x32\x06\x00\x01t\x00\x01m");
        assert!(
            last == [&puback[..], message].concat() || last == [&message[..], puback].concat(),
            "{mode}: {last:02x?}"
        );
    });
}

/// The time that a client has for its CONNECT runs from the accept, its
/// request included: a request that never ends is no longer wait.
#[test]
fn the_time_for_the_connect_covers_the_request() {
    with_runtime(128, |runtime, _| {
        over_websocket(runtime);
        runtime.limits.settings.bounds.connect = Duration::from_millis(200);
        let started = Instant::now();
        let mut unfinished = accepted(runtime);
        unfinished.write_all(&REQUEST.as_bytes()[..100]).unwrap();
        let mut silent = accepted(runtime);
        opened(runtime, &mut silent);
        until(runtime, |r| r.peers.is_empty());
        assert!(started.elapsed() >= Duration::from_millis(200));
        let mut rest = Vec::new();
        unfinished.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "nothing answers a part of a request");
        silent.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, [0x88, 2, 0x03, 0xe8]);
    });
}

/// The input of the client is stopped, and Pings alone wait there. It is not
/// judged before the broker has read them; it is then, soon, for they are no
/// packets (MQTT-3.1.2-22). A PINGREQ gives it its time again.
#[test]
fn pings_behind_a_stopped_input_do_not_keep_a_silent_client() {
    for speaks in [false, true] {
        with_runtime(128, |runtime, directory| {
            over_websocket(runtime);
            let mut client = accepted(runtime);
            opened(runtime, &mut client);
            let connect = b"\x10\x0e\x00\x04MQTT\x04\x02\x00\x3c\x00\x02ws";
            client.write_all(&client_frame(0x82, connect)).unwrap();
            hears(runtime, &mut client, 2 + 4);
            let generation = *runtime.peers.keys().next().unwrap();
            // The coordinator takes nothing meanwhile.
            let wait = |runtime: &Runtime<'_>, done: fn(&net::Connection) -> bool| {
                let end = Instant::now() + PATIENCE;
                while !done(&runtime.peers[&generation].io) {
                    assert!(Instant::now() < end, "the transport did not stop");
                    thread::sleep(Duration::from_millis(1));
                }
            };
            let packets = [0xc0, 0].repeat(net::INPUT_SLOTS + 1);
            client.write_all(&client_frame(0x82, &packets)).unwrap();
            wait(runtime, net::Connection::leaves_unread);
            let mut said = client_frame(0x89, b"here");
            if speaks {
                said.extend(client_frame(0x82, &[0xc0, 0]));
            }
            client.write_all(&said).unwrap();
            wait(runtime, |io| io.may_have_heard_since(io.heard_mark()));

            let peer = &runtime.peers[&generation];
            let (before, started) = (peer.io.heard_mark(), runtime.started);
            let basis = peer.last_heard_or_packet(started);
            let due = peer.keep_alive_at(basis, started).unwrap();
            runtime
                .peer_deadline_check(generation, due, false, false)
                .unwrap();
            let peer = &runtime.peers[&generation];
            assert!(peer.closing().is_none(), "judged before it is read");
            let again = peer.keep_alive_at(basis, started).unwrap();
            assert!(again <= due + Duration::from_secs(1), "judged much later");

            until(runtime, |r| {
                let io = &r.peers[&generation].io;
                !io.leaves_unread() && !io.may_have_heard_since(io.heard_mark())
            });
            let heard = runtime.peers[&generation].io.heard_mark() != before;
            assert_eq!(heard, speaks);
            if !speaks {
                runtime
                    .peer_deadline_check(generation, again, false, false)
                    .unwrap();
                until(runtime, |r| !r.peers.contains_key(&generation));
                assert_eq!(closed_codes(directory, generation), ["keep_alive"]);
            }
        });
    }
}
