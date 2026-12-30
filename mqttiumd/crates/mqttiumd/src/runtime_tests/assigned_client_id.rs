//! An assigned ClientID never takes an identifier in use: one held by a
//! live or detached session, or by a pending session request, is drawn
//! again (at most four times); the draws are injected.
use super::*;

/// The assigned identifier whose 16 bytes are all `byte`.
fn assigned(byte: u8) -> String {
    let h = format!("{byte:02X}");
    format!(
        "auto-{0}{0}{0}{0}-{0}{0}-{0}{0}-{0}{0}-{0}{0}{0}{0}{0}{0}",
        h
    )
}

/// The draws of the test, in order, then the last one again.
fn draw(bytes: &'static [u8]) {
    let mut next = 0;
    super::ASSIGNED_ID_BITS.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |bits: &mut [u8; 16]| {
            bits.fill(bytes[next.min(bytes.len() - 1)]);
            next += 1;
        }));
    });
}

fn empty_connect() -> codec::Connect {
    codec::Connect {
        clean_start: true,
        expiry: SessionExpiry::OnDisconnect,
        ..connect_packet(b"")
    }
}

/// The Assigned Client Identifier of a CONNACK body.
fn assigned_of(body: &[u8]) -> Option<String> {
    let props = body.get(3..)?;
    let at = props.iter().position(|&b| b == 0x12)?;
    let n = usize::from(u16::from_be_bytes([props[at + 1], props[at + 2]]));
    Some(String::from_utf8(props[at + 3..at + 3 + n].to_vec()).unwrap())
}

#[test]
fn an_assigned_client_id_never_takes_a_held_or_pending_identifier() {
    with_runtime(128, |runtime, _| {
        runtime.listeners[0].scope.allow_zero_length_clientid = Some(true);
        // A detached session holds the first draw.
        let (holder, mut client) = peer(runtime);
        runtime
            .connect(holder, connect_packet(assigned(0).as_bytes()))
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        drop(client);
        until(runtime, |runtime| !runtime.peers.contains_key(&holder));
        assert!(runtime.owner.holds_client(assigned(0).as_bytes()));
        // A pending session request holds the second.
        let (pending, _pending_client) = peer(runtime);
        // Recorded under the next sequence, as a CONNECT records it.
        runtime.next_session_request += 1;
        runtime.session_requests.insert(
            runtime.next_session_request,
            PendingSession {
                client_id: SharedBytes::copy_from(assigned(1).as_bytes(), 64).unwrap(),
                connection: pending,
                operation: None,
                close_intent: None,
                takes_back_before: None,
            },
        );
        draw(&[0, 1, 2]);
        let (newcomer, mut client) = peer(runtime);
        runtime.connect(newcomer, empty_connect()).unwrap();
        runtime.session_requests.remove_of(pending);
        let (kind, body) = served_frame(runtime, &mut client);
        assert_eq!((kind, body[1]), (0x20, 0), "{body:02x?}");
        let given = assigned_of(&body);
        assert!(
            given == Some(assigned(2)),
            "conformance-assert: assigned-id-of-no-session (a stored session holds {}, a CONNECT under way {}: {given:?})",
            assigned(0),
            assigned(1)
        );

        // Five draws that all collide: refused, Server unavailable.
        draw(&[0]);
        let (refused, mut client) = peer(runtime);
        runtime.connect(refused, empty_connect()).unwrap();
        let (kind, body) = served_frame(runtime, &mut client);
        assert_eq!((kind, body[1]), (0x20, 0x88), "{body:02x?}");
        super::ASSIGNED_ID_BITS.with(|seam| seam.borrow_mut().take());
    });
}
