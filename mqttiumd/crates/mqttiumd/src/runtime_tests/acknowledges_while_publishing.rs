//! A client that publishes and is sent messages, on one connection: its
//! acknowledgements do not wait behind a publication of its own.
use super::*;

const WINDOW: u16 = crate::capacities::DEFAULT_INFLIGHT;
/// More than the client is sent before it acknowledges some.
const MORE: u16 = 5;

/// The window of the client is full of QoS 2 messages, and one more waits, with
/// `behind` other packets. It acknowledges what it is sent, and asks for a
/// PINGRESP: it gets the rest, and the answer. Its PUBREL, sent last, then makes
/// room for the message that waits.
fn acknowledges(behind: usize) {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        let connect = codec::Connect {
            version: codec::Version::V311,
            keep_alive: 0,
            ..connect_packet(b"both-ways")
        };
        runtime.connect(generation, connect).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x20, vec![0, 0]));
        client.write_all(&[0x82, 6, 0, 1, 0, 1, b'd', 1]).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x90, vec![0, 1, 1]));

        for id in 1..=WINDOW + 1 {
            let [high, low] = id.to_be_bytes();
            let publish = [0x34, 6, 0, 1, b't', high, low, b'v'];
            client.write_all(&publish).unwrap();
        }
        for id in 1..=WINDOW {
            let pubrec = (0x50, id.to_be_bytes().to_vec());
            assert_eq!(served_frame(runtime, &mut client), pubrec);
        }
        client
            .write_all(&[0x30, 3, 0, 1, b'n'].repeat(behind))
            .unwrap();
        until(runtime, |r| {
            let peer = &r.peers[&generation];
            let kept = peer.cold.as_deref().map(|cold| cold.behind.iter().len());
            peer.deferred_publish().is_some() && kept == Some(behind)
        });

        let (other, mut sender) = peer(runtime);
        runtime.connect(other, connect_packet(b"sender")).unwrap();
        for id in 1..=WINDOW + MORE {
            let [high, low] = id.to_be_bytes();
            let publish = [0x32, 6, 0, 1, b'd', high, low, 0];
            sender.write_all(&publish).unwrap();
        }
        let mut sent = Vec::new();
        for _ in 0..WINDOW {
            let (kind, body) = served_frame(runtime, &mut client);
            assert_eq!((kind, &body[..3]), (0x32, &[0, 1, b'd'][..]));
            sent.extend_from_slice(&[0x40, 2, body[3], body[4]]);
        }
        sent.extend_from_slice(&[0xc0, 0]);
        client.write_all(&sent).unwrap();
        let mut kinds: Vec<u8> = (0..=MORE)
            .map(|_| served_frame(runtime, &mut client).0)
            .collect();
        kinds.sort_unstable();
        assert_eq!(kinds, [vec![0x32; MORE.into()], vec![0xd0]].concat());
        assert!(runtime.peers[&generation].deferred_publish().is_some());

        client.write_all(&[0x62, 2, 0, 1]).unwrap();
        assert_eq!(served_frame(runtime, &mut client), (0x70, vec![0, 1]));
        let last = (WINDOW + 1).to_be_bytes().to_vec();
        assert_eq!(served_frame(runtime, &mut client), (0x50, last));
    });
}

#[test]
fn a_client_that_publishes_acknowledges_what_it_is_sent() {
    acknowledges(0);
}

/// All that is read behind the message that waits: before, the connection was
/// closed on its first acknowledgement, with its PUBREL behind.
#[test]
fn a_client_with_all_that_is_read_behind_its_message_acknowledges() {
    acknowledges(BEHIND_PACKETS);
}
