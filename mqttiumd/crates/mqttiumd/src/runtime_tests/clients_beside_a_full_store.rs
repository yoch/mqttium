//! Messages wait for a place in the store while clients connect and leave.
//! Such a message waits for no session, and more of them take its turn as
//! soon as it goes: the clients that wait go in together all the same, others
//! join them, and the message waits for one group at most of the sessions with
//! subscriptions that end.
use super::will_beside_sessions::{leave_answers, take_answers};
use super::*;

fn quiet_connect(client: &[u8]) -> codec::Connect {
    let mut connect = connect_packet(client);
    connect.keep_alive = 0;
    connect
}

/// `count` clients whose CONNECT waits for its turn, nothing sent for them.
fn waiting(runtime: &mut Runtime<'_>, name: &str, count: usize) -> Vec<TcpStream> {
    let clients = (0..count)
        .map(|n| {
            let (generation, client) = peer(runtime);
            let connect = quiet_connect(format!("{name}-{n}").as_bytes());
            runtime.connect(generation, connect).unwrap();
            client
        })
        .collect();
    settings_applied(runtime);
    let deadline = Instant::now() + PATIENCE;
    while runtime.will_connects.values().any(|w| w.is_asked()) {
        runtime.writer_results().unwrap();
        assert!(Instant::now() < deadline, "a Will check did not come");
        thread::sleep(Duration::from_millis(1));
    }
    clients
}

/// The messages that wait for a place. What the broker asks for itself from
/// time to time, such as the next Wills, waits with them when it finds none.
fn messages_waiting(runtime: &Runtime<'_>) -> usize {
    (runtime.deferred_inputs.iter())
        .filter(|input| {
            matches!(
                input,
                Input::Packet {
                    packet: InboundPacket::Publish { .. },
                    ..
                }
            )
        })
        .count()
}

/// A client whose message waits: the store has no place for its answer.
pub(super) fn a_message_waits(runtime: &mut Runtime<'_>) -> TcpStream {
    let (publisher, mut client) = peer(runtime);
    runtime
        .connect(publisher, quiet_connect(b"publisher"))
        .unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    FORCE_REPLY_ROOM.with(|room| room.set(Some(0)));
    runtime.packet(publisher, 0x33, publish_body(1)).unwrap();
    runtime.drain_inputs().unwrap();
    assert_eq!(messages_waiting(runtime), 1, "the message waits");
    assert_eq!(runtime.owner.lifecycle_count(), 0, "for no session");
    client
}

/// The answers of the group with the store, applied in one drain.
fn answered(runtime: &mut Runtime<'_>) {
    let deadline = Instant::now() + PATIENCE;
    while !runtime.lifecycle_inflight.is_empty() || !runtime.owner.outbox_is_empty() {
        runtime.dispatch().unwrap();
        runtime.writer_results().unwrap();
        assert!(Instant::now() < deadline, "an answer did not come");
        thread::sleep(Duration::from_millis(1));
    }
    runtime.drain_inputs().unwrap();
}

#[test]
fn clients_go_in_together_while_a_message_waits_for_a_place() {
    with_runtime(128, |runtime, _| {
        let _publishing = a_message_waits(runtime);
        let mut clients = waiting(runtime, "client", 8);
        runtime.drain_inputs().unwrap();
        let together = runtime.owner.lifecycle_count();
        until(runtime, |r| r.session_requests.is_empty());
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        for client in &mut clients {
            assert_eq!(read_frame(client).0, 0x20);
        }
        assert_eq!(together, 8, "clients that went in together");
    });
}

/// Clients come while others are with the store, and a message waits for a
/// place: they do not wait for the answers of these.
#[test]
fn clients_join_others_while_a_message_waits_for_a_place() {
    with_runtime(128, |runtime, _| {
        let _publishing = a_message_waits(runtime);
        leave_answers(runtime);
        let mut clients = waiting(runtime, "first", 2);
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 2);
        clients.extend(waiting(runtime, "next", 2));
        runtime.drain_inputs().unwrap();
        let together = runtime.owner.lifecycle_count();
        take_answers(runtime);
        until(runtime, |r| r.session_requests.is_empty());
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        for client in &mut clients {
            assert_eq!(read_frame(client).0, 0x20);
        }
        assert_eq!(together, 4, "clients with the store together");
    });
}

#[test]
fn a_message_goes_after_one_group_of_ends_at_most() {
    with_runtime(128, |runtime, _| {
        let leaving: Vec<_> = (0..8)
            .map(|n| will_beside_session_ends::receiver(runtime, format!("leaving-{n}").as_bytes()))
            .collect();
        let mut publishing = a_message_waits(runtime);
        // The answers to the first group are not read until the others wait.
        leave_answers(runtime);
        for (generation, _) in &leaving[..4] {
            runtime.packet(*generation, 0xe0, vec![]).unwrap();
        }
        until(runtime, |r| r.owner.lifecycle_count() == 4);
        for (generation, _) in &leaving[4..] {
            runtime.packet(*generation, 0xe0, vec![]).unwrap();
        }
        until(runtime, |r| r.lifecycle.len() == 4);
        pump(runtime);
        assert_eq!(runtime.owner.lifecycle_count(), 4, "nobody joins it");
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        assert_eq!(messages_waiting(runtime), 1, "the message still waits");
        take_answers(runtime);
        answered(runtime);
        assert_eq!(
            messages_waiting(runtime),
            0,
            "the message waits for a second group"
        );
        assert_eq!(served_frame(runtime, &mut publishing).0, 0x40);
        until(runtime, |r| {
            r.session_requests.is_empty() && r.owner.lifecycle_count() == 0
        });
        for (_, mut client) in leaving {
            assert_eq!(client.read(&mut [0]).unwrap(), 0);
        }
    });
}
