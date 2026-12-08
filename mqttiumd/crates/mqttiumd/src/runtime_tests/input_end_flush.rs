//! The end of a peer's input on a transport that stays open for output:
//! what the core queued for the connection before it took the end, an
//! ordinary reply or a closing one, is written before the close.
use super::*;
use mqttiumd_contract::outcome::RejectReason;
use std::net::Shutdown;

/// Waits until the transport of `generation` has queued the end of its
/// peer's input behind what it read before.
fn end_queued(runtime: &Runtime<'_>, generation: ConnectionGeneration) {
    let deadline = Instant::now() + PATIENCE;
    while !runtime.peers[&generation].io.input_ended() {
        assert!(
            Instant::now() < deadline,
            "set-up: the transport never met the end"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// Serves the runtime until `generation` is closed.
fn closed(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    until(runtime, |r| !r.peers.contains_key(&generation));
}

/// The code the close of `generation` recorded.
fn close_code(directory: &Path, generation: ConnectionGeneration) -> Option<String> {
    let events = std::fs::read_to_string(directory.join("events.jsonl")).unwrap();
    events.lines().find_map(|line| {
        let event: serde_json::Value = serde_json::from_str(line).ok()?;
        (event["kind"] == "connection_closed"
            && event["connection"].as_str() == Some(&generation.get().to_string()))
        .then(|| {
            event["details"]["code"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
    })
}

/// A PINGREQ and the peer's end, read together and taken in one pass while
/// the output waits: the PINGRESP the pass queued is written, then the
/// stream ends, and the close records the end.
#[test]
fn a_reply_queued_with_the_peers_end_is_written_before_the_close() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = connected(runtime, b"ping-then-end");
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        client.write_all(&[0xc0, 0]).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        end_queued(runtime, generation);
        runtime.connections().unwrap();
        pause.hold_output(false);
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let reply = try_read_frame(&mut client);
        assert!(
            matches!(reply, Ok((0xd0, ref body)) if body.is_empty()),
            "the PINGRESP queued with the end was lost: {reply:?}"
        );
        closed(runtime, generation);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:02x?}");
        assert_eq!(close_code(directory, generation).as_deref(), Some("eof"));
    });
}

/// The same on TLS: the PINGRESP, then close_notify.
#[test]
fn a_tls_reply_queued_with_the_peers_end_is_written_before_the_close() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime
            .connect(generation, connect_packet(b"tls-ping-then-end"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        client.write_all(&[0xc0, 0]).unwrap();
        client.flush().unwrap();
        client.sock.shutdown(Shutdown::Write).unwrap();
        end_queued(runtime, generation);
        runtime.connections().unwrap();
        pause.hold_output(false);
        let reply = try_read_frame(&mut client);
        assert!(
            matches!(reply, Ok((0xd0, ref body)) if body.is_empty()),
            "the PINGRESP queued with the end was lost: {reply:?}"
        );
        closed(runtime, generation);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:02x?}");
        assert_eq!(
            close_code(directory, generation).as_deref(),
            Some("tls_eof")
        );
    });
}

/// A CONNECT whose Open the store refused, the refusal not yet applied
/// when the pass takes the peer's end: applying it queues the refusal
/// CONNACK, which is written before the close.
#[test]
fn a_refusal_applied_with_the_peers_end_is_written_before_the_close() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        runtime
            .connect(generation, connect_packet(b"refused-then-end"))
            .unwrap();
        // The store's answer to the Open, taken from the writer and given
        // as the refusal of a store at capacity: queued, not applied.
        let ControlResponse::Lifecycle {
            effect,
            operation,
            permit,
            ..
        } = next_control_reply(runtime)
        else {
            panic!("set-up: the store's answer to the Open")
        };
        client.shutdown(Shutdown::Write).unwrap();
        end_queued(runtime, generation);
        runtime
            .apply_control_response(ControlResponse::Lifecycle {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::SessionCapacityExceeded,
                )),
                permit,
            })
            .unwrap();
        runtime.connections().unwrap();
        pause.hold_output(false);
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let reply = try_read_frame(&mut client);
        assert!(
            matches!(reply, Ok((0x20, ref body)) if body.get(1) == Some(&0x97)),
            "the refusal applied with the end was lost: {reply:?}"
        );
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&generation) {
            assert!(Instant::now() < deadline, "the refused connection stayed");
            runtime.connections().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:02x?}");
    });
}
