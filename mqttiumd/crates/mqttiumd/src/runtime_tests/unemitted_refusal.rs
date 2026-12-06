//! MQTT-4.13.2-1 when the DISCONNECT cannot be emitted: an established
//! MQTT 5.0 peer whose output queue has no free slot sends a malformed
//! packet. The refusal DISCONNECT (0x81) finds no room, so it is never
//! queued. The connection must still be closed by the runtime itself, in
//! the pass that reads the packet.
//!
//! On the wire this case is a race: a stalled writer is closed by its write
//! timeout within 250 ms. Here the precondition is constructed. The peer's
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
    }
}

#[test]
fn a_refusal_disconnect_without_room_still_closes_the_connection() {
    with_runtime(128, |runtime, _| {
        let (generation, _client) = established(runtime, b"unemitted-refusal");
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
        let open = runtime
            .peers
            .get(&generation)
            .is_some_and(|peer| peer.retire_code().is_none());
        let still_full = matches!(
            probe.try_send(pingresp()),
            Err(std::sync::mpsc::TrySendError::Full(_))
        );
        if let Some(peer) = runtime.peers.get_mut(&generation) {
            peer.io.outgoing = original;
        }
        let firsts: Vec<u8> = queued.try_iter().map(|write| write.bytes[0]).collect();
        assert!(
            still_full && firsts.len() == net::OUTPUT_SLOTS && firsts.iter().all(|&b| b == 0xd0),
            "conformance-guard: disconnect-unqueued (output still full {still_full}; {} frames queued, first bytes {:02x?})",
            firsts.len(),
            firsts.iter().collect::<std::collections::BTreeSet<_>>()
        );
        assert!(
            !open,
            "conformance-assert: unemitted-disconnect-closes (the peer is still open after its refusal found no room for the DISCONNECT)"
        );
        runtime.inputs.clear();
    });
}
