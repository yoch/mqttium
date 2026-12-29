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
// Observe one lookup key and every write without allocating a u16-sized table.
struct TopicAliases {
    maximum: u16,
    key: u16,
    existing: Option<SharedBytes>,
    given: Option<(u16, SharedBytes)>,
}
impl Aliases for TopicAliases {
    fn table(&mut self) -> Option<&mut Self> {
        Some(self)
    }
}
impl TopicAliases {
    fn maximum(&self) -> u16 {
        self.maximum
    }
    fn topic(&self, id: NonZeroU16) -> Option<&SharedBytes> {
        assert!(id.get() == self.key && id.get() <= self.maximum && self.given.is_none());
        self.existing.as_ref()
    }
    fn give(&mut self, id: NonZeroU16, name: SharedBytes) {
        assert!(self.given.is_none());
        self.given = Some((id.get(), name));
    }
}
enum Context {
    Publish,
}
#[derive(Default)]
struct Properties {
    topic_alias: Option<NonZeroU16>,
    unsupported: bool,
    text: bool,
    refuse_copy: bool,
    message_expiry: Option<u32>,
}
impl Properties {
    fn format_is_broken(&self, payload: &[u8]) -> bool {
        if !self.text {
            return false;
        }
        assert!(payload.len() == 1);
        payload[0] >= 128
    }
    fn of_message(&self) -> Result<Option<Arc<PublishProperties>>, Error> {
        if self.refuse_copy {
            Err(protocol("Materialization"))
        } else {
            Ok(None)
        }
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

// Three symbolic bytes stand for the property parser's relevant results.
// Zero in the two-byte field denotes absence, never a wire alias of zero.
fn projection(v: Version, input: &mut Cursor<'_>, _: Context) -> Result<Properties, Error> {
    assert!(v == Version::V5);
    let tag = input.byte()?;
    assert!(tag & 1 == 1);
    let topic_alias = NonZeroU16::new(input.u16()?);
    Ok(Properties {
        topic_alias,
        unsupported: tag & 2 != 0,
        text: tag & 4 != 0,
        refuse_copy: tag & 8 != 0,
        ..Properties::default()
    })
}
