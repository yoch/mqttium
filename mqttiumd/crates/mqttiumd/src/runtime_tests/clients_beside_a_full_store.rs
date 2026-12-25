//! Messages wait for a place in the store while clients connect and leave.
//! Such a message waits for no session, and more of them take its turn as
//! soon as it goes: the clients that wait go in together all the same, and
//! the message waits for one group of them at most.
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
    while runtime.will_connects.values().any(|w| w.awaiting) {
        runtime.writer_results().unwrap();
        assert!(Instant::now() < deadline, "a Will check did not come");
        thread::sleep(Duration::from_millis(1));
    }
    clients
}

/// A client whose message waits: the store has no place for its answer.
fn a_message_waits(runtime: &mut Runtime<'_>) -> TcpStream {
    let (publisher, mut client) = peer(runtime);
    runtime
        .connect(publisher, quiet_connect(b"publisher"))
        .unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    FORCE_REPLY_ROOM.with(|room| room.set(Some(0)));
    runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
    runtime.drain_inputs().unwrap();
    assert_eq!(runtime.deferred_inputs.len(), 1, "the message waits");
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

#[test]
fn a_message_goes_after_one_group_of_clients_at_most() {
    with_runtime(128, |runtime, _| {
        let leaving: Vec<_> = (0..4)
            .map(|n| {
                let (generation, mut client) = peer(runtime);
                let connect = codec::Connect {
                    clean_start: true,
                    expiry: SessionExpiry::OnDisconnect,
                    ..quiet_connect(format!("leaving-{n}").as_bytes())
                };
                runtime.connect(generation, connect).unwrap();
                assert_eq!(served_frame(runtime, &mut client).0, 0x20);
                (generation, client)
            })
            .collect();
        let mut publishing = a_message_waits(runtime);
        let _clients = waiting(runtime, "client", 4);
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 4);
        // The answers to this group are not read yet.
        for (generation, _) in &leaving {
            runtime.packet(*generation, 0xe0, vec![]).unwrap();
        }
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.owner.lifecycle_count(), 4, "nobody joins it");
        FORCE_REPLY_ROOM.with(|room| room.set(None));
        assert_eq!(runtime.deferred_inputs.len(), 1, "the message still waits");
        answered(runtime);
        assert!(
            runtime.deferred_inputs.is_empty(),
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
