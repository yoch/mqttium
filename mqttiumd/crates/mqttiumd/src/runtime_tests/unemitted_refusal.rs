//! MQTT-4.13.2-1 when the DISCONNECT cannot be emitted: an established
//! MQTT 5.0 peer whose output queue has no free slot sends a malformed
//! packet. The refusal DISCONNECT (0x81) finds no room, so it is never
//! queued. The connection must still be closed by the runtime itself: the
//! client's end of the socket reads its end (EOF or reset), with the output
//! still full and no further packet from the client.
//!
//! On the wire this case is a race: once the connection is closing, a
//! stalled writer ends it within the short write timeout. Here the precondition is constructed. The peer's
//! output is a bounded channel of `OUTPUT_SLOTS` frames, already full, and
//! the test keeps a second sender to show that it stays full.
use super::*;

/// An established connection of MQTT 5.0, with its CONNACK read.
fn established(runtime: &mut Runtime<'_>, client: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 0,
                ..connect_packet(client)
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(
        read_frame(&mut socket).0,
        0x20,
        "conformance-guard: connected (CONNACK)"
    );
    (generation, socket)
}

fn pingresp() -> net::Write {
    net::Write {
        expiry: None,
        correlation: None,
        bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
        payload: None,
        report: net::WriteReport::Complete,
        live: None,
    }
}

/// The bytes the client's end of the socket read, and how it ended, serving
/// the runtime meanwhile: `Ok` at EOF or reset, `Err` when the deadline
/// passed or the read failed otherwise. The client sends nothing.
fn passive_end(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> (Vec<u8>, Result<(), String>) {
    let deadline = Instant::now() + PATIENCE;
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let mut received = Vec::new();
    let mut buffer = [0u8; 64];
    let end = loop {
        match client.read(&mut buffer) {
            Ok(0) => break Ok(()),
            Ok(read) => received.extend_from_slice(&buffer[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => break Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                if Instant::now() >= deadline {
                    break Err(format!("still open after {PATIENCE:?}"));
                }
                pump(runtime);
            }
            Err(error) => break Err(format!("read failed: {error}")),
        }
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    (received, end)
}

#[test]
fn a_refusal_disconnect_without_room_still_closes_the_connection() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = established(runtime, b"unemitted-refusal");
        // The peer's output: `OUTPUT_SLOTS` frames, all taken.
        let (full, queued) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        for _ in 0..net::OUTPUT_SLOTS {
            full.try_send(pingresp()).unwrap();
        }
        let probe = full.clone();
        let original = std::mem::replace(
            &mut runtime.peers.get_mut(&generation).unwrap().io.outgoing,
            full.into(),
        );
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_some_and(|peer| peer.connected && peer.retire_code().is_none()),
            "conformance-guard: established-and-open"
        );
        assert!(
            matches!(
                probe.try_send(pingresp()),
                Err(std::sync::mpsc::TrySendError::Full(_))
            ),
            "conformance-guard: output-full"
        );
        // A SUBSCRIBE whose options byte sets the reserved bits 7-6: a
        // Malformed Packet, refused with a DISCONNECT of reason 0x81.
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 0xc0])
            .unwrap();
        let still_full = matches!(
            probe.try_send(pingresp()),
            Err(std::sync::mpsc::TrySendError::Full(_))
        );
        // The client's end of the socket, read while the full output and
        // the original sender are both kept, before the teardown closes
        // every peer, with no further packet from the client.
        let (received, end) = passive_end(runtime, &mut client);
        let retire_code = runtime
            .peers
            .get(&generation)
            .map(|peer| peer.retire_code());
        if let Some(peer) = runtime.peers.get_mut(&generation) {
            peer.io.outgoing = original;
        }
        let firsts: Vec<u8> = queued.try_iter().map(|write| write.bytes[0]).collect();
        assert!(
            still_full
                && firsts.len() == net::OUTPUT_SLOTS
                && firsts.iter().all(|&b| b == 0xd0)
                && received.is_empty(),
            "conformance-guard: disconnect-unqueued (output still full {still_full}; {} frames queued, first bytes {:02x?}; {} bytes reached the client {received:02x?})",
            firsts.len(),
            firsts.iter().collect::<std::collections::BTreeSet<_>>(),
            received.len()
        );
        assert!(
            end.is_ok(),
            "conformance-assert: unemitted-disconnect-closes (the client's socket did not end after the refusal found no room for the DISCONNECT: {}; retire code {retire_code:?})",
            end.as_ref().err().map_or("", String::as_str)
        );
        runtime.inputs.clear();
    });
}
