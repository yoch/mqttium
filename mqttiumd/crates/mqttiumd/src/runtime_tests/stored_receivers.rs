//! What a commit tells the delivery shards of its receivers.
use super::qos0_order::{client, publish, settle, subscribe};
use super::*;
use crate::delivery_shard::{COORD_CHANNEL_CAP, ShardTest};

const TOPIC: u8 = b't';
/// QoS 1 with RETAIN: no receiver is claimed with it, each reads the store.
const RETAINED: u8 = 0x33;

/// The core stops while the line in front of a shard is full. A commit takes
/// one place of it for all its receivers there, and each gets its copy.
#[test]
fn a_commit_tells_each_shard_once() {
    let shards = NonZeroUsize::new(2).unwrap();
    let writer = TestWriter::ShardedLog(shards);
    with_runtime_layout(128, writer, Hooks::default(), |runtime, _| {
        let mut readers: Vec<_> = (b'a'..b'g')
            .map(|name| {
                let mut reader = client(runtime, &[name], 20);
                subscribe(runtime, reader.0, TOPIC, 1);
                assert_eq!(served_frame(runtime, &mut reader.1).0, 0x90);
                reader
            })
            .collect();
        let mut publisher = client(runtime, b"publisher", 20);
        settle(runtime);
        // The shards read nothing more until `held` goes.
        let held = [0, 1].map(|shard| {
            let (open, gate) = std::sync::mpsc::channel::<()>();
            let shards = runtime.shards.as_mut().unwrap();
            shards.send_for_test(shard, ShardTest::Pause(gate));
            open
        });
        let waiting = |runtime: &Runtime<'_>| {
            let shards = runtime.shards.as_ref().unwrap();
            [0, 1].map(|shard| COORD_CHANNEL_CAP - shards.coordinator_lane_room(shard))
        };
        until(runtime, |r| waiting(r) == [0, 0]);

        publish(runtime, publisher.0, RETAINED, TOPIC, b'm');
        assert_eq!(served_frame(runtime, &mut publisher.1).0, 0x40);
        assert_eq!(waiting(runtime), [1, 1]);
        drop(held);
        for (_, socket) in &mut readers {
            let (header, body) = served_frame(runtime, socket);
            assert_eq!((header, body.last()), (0x32, Some(&b'm')));
        }
    });
}
