//! MQTT-3.14.0-1: no DISCONNECT goes to a client before its CONNACK, even when
//! the CONNACK waits for a place among the frames of the broker while the
//! output of its own connection has room.
use super::*;

/// What makes the broker end the connection while its CONNACK waits.
#[derive(Clone, Copy, Debug)]
enum Cause {
    /// Its DISCONNECT gives an expiry to a session that had none (0x82).
    ExpiryRaised,
    /// A header that no packet has (0x81).
    Header,
    /// Another connection takes its session over (0x8e).
    TakenOver,
    /// The same, a packet that does not decode waiting behind the CONNACK
    /// (0x82).
    TakenOverBehindRefused,
}

/// Opens a session whose CONNACK finds no place, ends its connection for
/// `cause`, gives the places back: the frames that the client then receives.
fn frames_of(cause: Cause) -> Vec<u8> {
    let mut kinds = Vec::new();
    with_runtime(128, |runtime, _| {
        let connect = || codec::Connect {
            expiry: match cause {
                Cause::ExpiryRaised => SessionExpiry::OnDisconnect,
                _ => SessionExpiry::Never,
            },
            ..connect_packet(b"connack-first")
        };
        let (generation, mut client) = peer(runtime);
        let places = runtime.limits.frames;
        runtime.limits.frames = 0;
        runtime.connect(generation, connect()).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let peer_now = &runtime.peers[&generation];
        assert!(
            peer_now.connected && peer_now.pending,
            "the CONNACK found a place"
        );
        match cause {
            Cause::ExpiryRaised => client
                .write_all(&[0xe0, 7, 0, 5, 0x11, 0, 0, 0, 1])
                .unwrap(),
            Cause::Header => client.write_all(&[0, 0]).unwrap(),
            Cause::TakenOver => {}
            // A SUBSCRIBE without a filter.
            Cause::TakenOverBehindRefused => client.write_all(&[0x82, 3, 0, 9, 0]).unwrap(),
        }
        let mut other = None;
        if matches!(cause, Cause::TakenOver | Cause::TakenOverBehindRefused) {
            for _ in 0..20 {
                super::business_room::round(runtime, Instant::now());
                thread::sleep(Duration::from_millis(1));
            }
            let (second, socket) = peer(runtime);
            runtime.connect(second, connect()).unwrap();
            other = Some(socket);
        }
        until(runtime, |r| {
            r.peers
                .get(&generation)
                .is_none_or(|peer| peer.closing().is_some() || peer.retire_code().is_some())
        });
        runtime.limits.frames = places;
        until(runtime, |r| !r.peers.contains_key(&generation));
        kinds.extend(
            super::page_admission::received(&mut client)
                .iter()
                .map(|(kind, _)| *kind),
        );
        drop(other);
    });
    kinds
}

#[test]
fn no_disconnect_goes_before_a_connack_that_waits_for_a_place() {
    let early: Vec<_> = [
        Cause::ExpiryRaised,
        Cause::Header,
        Cause::TakenOver,
        Cause::TakenOverBehindRefused,
    ]
    .into_iter()
    .map(|cause| (cause, frames_of(cause)))
    .filter(|(_, kinds)| kinds.first().is_some_and(|kind| *kind != 0x20))
    .collect();
    assert!(
        early.is_empty(),
        "a DISCONNECT before the CONNACK: {early:02x?}"
    );
}
