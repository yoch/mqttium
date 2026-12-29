// Only the data shapes reached by the PUBLISH branch.
use core::num::NonZeroU16;
use mqttiumd_contract::{ids::InboundPacketId, packet::Qos, topic::MAX_SEPARATORS};
use mqttiumd_wire::codec::{Bounds, ErrorKind, Version};
struct Arc<T>(T);
include!(concat!(env!("OUT_DIR"), "/received.rs"));

struct PublishProperties;
#[derive(Clone)]
struct SharedBytes {
    data: [u8; 4],
    len: usize,
}
impl SharedBytes {
    fn copy_from(b: &[u8], max: usize) -> Result<Self, ()> {
        if b.len() > max {
            return Err(());
        }
        assert!(b.len() <= 3);
        let data = match *b {
            [] => [0; 4],
            [a] => [a, 0, 0, 0],
            [a, b] => [a, b, 0, 0],
            [a, b, c] => [a, b, c, 0],
            [a, b, c, d] => [a, b, c, d],
            _ => unreachable!(),
        };
        Ok(Self { data, len: b.len() })
    }
    fn as_slice(&self) -> &[u8] {
        &self.data[..self.len]
    }
}
enum InboundPacket {
    Publish {
        topic: SharedBytes,
        qos: Qos,
        retain: bool,
        dup: bool,
        packet_id: Option<InboundPacketId>,
        expiry: Option<u32>,
        properties: Option<Arc<PublishProperties>>,
        payload: SharedBytes,
    },
}
enum Packet {
    Core(InboundPacket),
    TimedPublish {
        packet: InboundPacket,
        interval: u32,
    },
}
struct TopicCache;
impl TopicCache {
    fn intern(&mut self, _: &[u8], _: usize) -> Result<SharedBytes, Error> {
        panic!("cache disabled")
    }
}
trait Aliases {
    fn table(&mut self) -> Option<&mut TopicAliases>;
}
struct TopicAliases;
impl TopicAliases {
    fn maximum(&self) -> u16 {
        0
    }
    fn topic(&self, _: NonZeroU16) -> Option<&SharedBytes> {
        None
    }
    fn give(&mut self, _: NonZeroU16, _: SharedBytes) {
        panic!("no aliases")
    }
}
enum Context {
    Publish,
}
#[derive(Default)]
struct Properties {
    topic_alias: Option<NonZeroU16>,
    unsupported: bool,
    message_expiry: Option<u32>,
}
impl Properties {
    fn format_is_broken(&self, _: &[u8]) -> bool {
        false
    }
    fn of_message(&self) -> Result<Option<Arc<PublishProperties>>, Error> {
        Ok(None)
    }
}
const FORMAT_INVALID: Error = malformed("PayloadFormatInvalid");
fn versioned_properties(
    v: Version,
    input: &mut Cursor<'_>,
    _: Context,
) -> Result<Properties, Error> {
    assert!(v == Version::V5);
    match input.byte()? {
        0 => (),

        _ => return Err(protocol("OutsideShortProfile")),
    }
    Ok(Properties::default())
}
fn utf8(b: &[u8]) -> Result<(), Error> {
    assert!(b.len() <= 3);
    if valid_mqtt_utf8_3(b) {
        Ok(())
    } else {
        Err(malformed("InvalidUtf8"))
    }
}
fn read(
    v: Version,
    f: u8,
    b: &[u8],
    limits: Bounds,
    table: Option<&mut dyn Aliases>,
) -> Result<Packet, Error> {
    frame_admitted(f, b.len(), limits)?;
    if f >> 4 != 3 {
        return Err(malformed("NotPublish"));
    }
    publish(v, f, b, limits, None, table)
}

fn has_wildcard(b: &[u8]) -> bool {
    let wild = |i: usize| i < b.len() && (b[i] == 35 || b[i] == 43);
    wild(0) || wild(1) || wild(2) || wild(3)
}
fn topic(b: &[u8]) -> Result<usize, Error> {
    assert!(b.len() <= 3 && MAX_SEPARATORS >= 4);
    if b.is_empty() || has_wildcard(b) {
        Err(protocol("InvalidTopicName"))
    } else {
        Ok(0)
    }
}
