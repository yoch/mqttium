//! The packets a client sends and the ones it reads, MQTT 5 and 3.1.1.

/// The first bytes of every payload the tool sends: which run, which
/// message of it, and when it was due.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stamp {
    pub run: u64,
    pub seq: u64,
    pub due: u64,
}

impl Stamp {
    pub const BYTES: usize = 24;

    /// The stamp of a payload; a shorter payload is none of the tool's.
    fn read(payload: &[u8]) -> Self {
        let word = |at: usize| {
            payload
                .get(at..at + 8)
                .map_or(0, |b| u64::from_be_bytes(b.try_into().unwrap()))
        };
        Self {
            run: word(0),
            seq: word(8),
            due: word(16),
        }
    }
}

fn varint(out: &mut Vec<u8>, mut n: usize) {
    while n > 127 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn string(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn packet(out: &mut Vec<u8>, first: u8, body: &[u8]) {
    out.push(first);
    varint(out, body.len());
    out.extend_from_slice(body);
}

/// `expiry`: the seconds a session outlives its connection; `None`: a clean
/// session.
pub fn connect(out: &mut Vec<u8>, v5: bool, id: &str, keep_alive: u16, expiry: Option<u32>) {
    let mut body = Vec::with_capacity(32 + id.len());
    string(&mut body, "MQTT");
    body.push(if v5 { 5 } else { 4 });
    body.push(if expiry.is_none() { 2 } else { 0 });
    body.extend_from_slice(&keep_alive.to_be_bytes());
    if v5 {
        match expiry {
            Some(seconds) => {
                body.extend_from_slice(&[5, 0x11]);
                body.extend_from_slice(&seconds.to_be_bytes());
            }
            None => body.push(0),
        }
    }
    string(&mut body, id);
    packet(out, 0x10, &body);
}

pub fn subscribe(out: &mut Vec<u8>, v5: bool, filters: impl Iterator<Item = String>, qos: u8) {
    let mut body = vec![0, 1];
    if v5 {
        body.push(0);
    }
    for filter in filters {
        string(&mut body, &filter);
        body.push(qos);
    }
    packet(out, 0x82, &body);
}

pub struct Publish<'a> {
    pub topic: &'a str,
    pub qos: u8,
    pub retain: bool,
    pub pid: u16,
    /// Message Expiry Interval, MQTT 5 only.
    pub expiry: Option<u32>,
    pub stamp: Stamp,
    /// Bytes of payload, [`Stamp::BYTES`] at least.
    pub size: usize,
}

pub fn publish(out: &mut Vec<u8>, v5: bool, message: &Publish) {
    let properties = match (v5, message.expiry) {
        (false, _) => 0,
        (true, None) => 1,
        (true, Some(_)) => 6,
    };
    let pid = if message.qos > 0 { 2 } else { 0 };
    out.push(0x30 | message.qos << 1 | u8::from(message.retain));
    varint(
        out,
        2 + message.topic.len() + pid + properties + message.size,
    );
    string(out, message.topic);
    if message.qos > 0 {
        out.extend_from_slice(&message.pid.to_be_bytes());
    }
    if v5 {
        out.push(properties as u8 - 1);
        if let Some(seconds) = message.expiry {
            out.push(2);
            out.extend_from_slice(&seconds.to_be_bytes());
        }
    }
    let end = out.len() + message.size;
    for word in [message.stamp.run, message.stamp.seq, message.stamp.due] {
        out.extend_from_slice(&word.to_be_bytes());
    }
    out.resize(end, b'.');
}

pub const PUBACK: u8 = 0x40;
pub const PUBREC: u8 = 0x50;
pub const PUBREL: u8 = 0x62;
pub const PUBCOMP: u8 = 0x70;
pub const PINGREQ: [u8; 2] = [0xc0, 0];
pub const DISCONNECT: [u8; 2] = [0xe0, 0];
/// The reason of a PUBACK or a PUBREC: no matching subscribers.
pub const NO_SUBSCRIBERS: u8 = 0x10;

pub fn answer(out: &mut Vec<u8>, first: u8, pid: u16) {
    out.extend_from_slice(&[first, 2]);
    out.extend_from_slice(&pid.to_be_bytes());
}

/// A packet of the broker.
#[derive(Debug, PartialEq, Eq)]
pub enum Packet<'a> {
    Connack {
        present: bool,
        code: u8,
        keep_alive: Option<u16>,
        receive_maximum: Option<u16>,
    },
    Suback {
        codes: &'a [u8],
    },
    Publish {
        qos: u8,
        pid: u16,
        stamp: Stamp,
    },
    /// PUBACK, PUBREC, PUBREL or PUBCOMP, by its first byte.
    Answer {
        first: u8,
        pid: u16,
        code: u8,
    },
    Pingresp,
    Disconnect {
        code: u8,
    },
}

/// The bytes are not MQTT.
#[derive(Debug, PartialEq, Eq)]
pub struct Malformed;

/// The value of a variable byte integer and its length; `None`: not all there.
fn read_varint(bytes: &[u8]) -> Result<Option<(usize, usize)>, Malformed> {
    let mut value = 0;
    for (i, byte) in bytes.iter().take(4).enumerate() {
        value |= usize::from(byte & 127) << (7 * i);
        if byte & 128 == 0 {
            return Ok(Some((value, i + 1)));
        }
    }
    if bytes.len() < 4 {
        Ok(None)
    } else {
        Err(Malformed)
    }
}

/// The first byte of a packet, its body and its whole length.
type Framed<'a> = (u8, &'a [u8], usize);

/// The first whole packet of `bytes`; `None`: not all there.
pub fn split(bytes: &[u8]) -> Result<Option<Framed<'_>>, Malformed> {
    let Some(&first) = bytes.first() else {
        return Ok(None);
    };
    let Some((length, header)) = read_varint(&bytes[1..])? else {
        return Ok(None);
    };
    let start = 1 + header;
    Ok(bytes
        .get(start..start + length)
        .map(|body| (first, body, start + length)))
}

fn u16_at(bytes: &[u8], at: usize) -> Result<u16, Malformed> {
    let pair = bytes.get(at..at + 2).ok_or(Malformed)?;
    Ok(u16::from_be_bytes([pair[0], pair[1]]))
}

pub fn parse(first: u8, body: &[u8], v5: bool) -> Result<Packet<'_>, Malformed> {
    Ok(match first >> 4 {
        2 => {
            let (mut keep_alive, mut receive_maximum) = (None, None);
            if v5 && body.len() > 2 {
                let (length, header) = read_varint(&body[2..])?.ok_or(Malformed)?;
                let mut rest = body.get(2 + header..2 + header + length).ok_or(Malformed)?;
                while let Some(&property) = rest.first() {
                    let value = &rest[1..];
                    let bytes = match property {
                        0x24 | 0x25 | 0x28 | 0x29 | 0x2a => 1,
                        0x13 | 0x21 | 0x22 => 2,
                        0x11 | 0x27 => 4,
                        0x12 | 0x15 | 0x16 | 0x1a | 0x1c | 0x1f => {
                            2 + usize::from(u16_at(value, 0)?)
                        }
                        0x26 => {
                            let name = 2 + usize::from(u16_at(value, 0)?);
                            name + 2 + usize::from(u16_at(value, name)?)
                        }
                        _ => return Err(Malformed),
                    };
                    match property {
                        0x13 => keep_alive = Some(u16_at(value, 0)?),
                        0x21 => receive_maximum = Some(u16_at(value, 0)?),
                        _ => {}
                    }
                    rest = value.get(bytes..).ok_or(Malformed)?;
                }
            }
            Packet::Connack {
                present: body.first().ok_or(Malformed)? & 1 == 1,
                code: *body.get(1).ok_or(Malformed)?,
                keep_alive,
                receive_maximum,
            }
        }
        3 => {
            let qos = first >> 1 & 3;
            let mut at = 2 + usize::from(u16_at(body, 0)?);
            let mut pid = 0;
            if qos > 0 {
                pid = u16_at(body, at)?;
                at += 2;
            }
            if v5 {
                let (length, header) =
                    read_varint(body.get(at..).ok_or(Malformed)?)?.ok_or(Malformed)?;
                at += header + length;
            }
            Packet::Publish {
                qos,
                pid,
                stamp: Stamp::read(body.get(at..).ok_or(Malformed)?),
            }
        }
        4..=7 => Packet::Answer {
            first,
            pid: u16_at(body, 0)?,
            code: body.get(2).copied().unwrap_or(0),
        },
        9 => {
            let mut at = 2;
            if v5 {
                let (length, header) =
                    read_varint(body.get(2..).ok_or(Malformed)?)?.ok_or(Malformed)?;
                at += header + length;
            }
            Packet::Suback {
                codes: body.get(at..).ok_or(Malformed)?,
            }
        }
        13 => Packet::Pingresp,
        14 => Packet::Disconnect {
            code: body.first().copied().unwrap_or(0),
        },
        _ => return Err(Malformed),
    })
}

/// Whether `filter` selects `topic`, for the retained messages a filter
/// must bring.
pub fn matches(filter: &str, topic: &str) -> bool {
    let mut topic = topic.split('/');
    for level in filter.split('/') {
        match (level, topic.next()) {
            ("#", _) => return true,
            ("+", Some(_)) => {}
            (level, Some(name)) if level == name => {}
            _ => return false,
        }
    }
    topic.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_publish_reads_back_whatever_its_form() {
        let stamp = Stamp {
            run: 7,
            seq: 1 << 40,
            due: 9,
        };
        for v5 in [false, true] {
            for qos in 0..3 {
                for expiry in [None, Some(60)] {
                    let mut out = Vec::new();
                    let message = Publish {
                        topic: "a/b",
                        qos,
                        retain: true,
                        pid: 300,
                        expiry,
                        stamp,
                        size: 200,
                    };
                    publish(&mut out, v5, &message);
                    for cut in 0..out.len() {
                        assert_eq!(split(&out[..cut]), Ok(None));
                    }
                    let (first, body, length) = split(&out).unwrap().unwrap();
                    assert_eq!((length, first & 1), (out.len(), 1));
                    let pid = if qos > 0 { 300 } else { 0 };
                    let read = parse(first, body, v5).unwrap();
                    assert_eq!(read, Packet::Publish { qos, pid, stamp });
                }
            }
        }
    }

    #[test]
    fn a_connack_gives_the_limits_the_broker_sets() {
        let properties = [
            0x26, 0, 1, b'k', 0, 2, b'v', b'w', 0x21, 0, 20, 0x24, 1, 0x12, 0, 1, b'x', 0x13, 0, 9,
        ];
        let mut body = vec![1, 0, properties.len() as u8];
        body.extend_from_slice(&properties);
        let read = parse(0x20, &body, true).unwrap();
        assert_eq!(
            read,
            Packet::Connack {
                present: true,
                code: 0,
                keep_alive: Some(9),
                receive_maximum: Some(20)
            }
        );
        assert_eq!(parse(0x20, &body[..6], true), Err(Malformed));
    }

    #[test]
    fn answers_carry_their_reason() {
        assert_eq!(
            parse(PUBACK, &[1, 2, 0x97, 0], true),
            Ok(Packet::Answer {
                first: PUBACK,
                pid: 258,
                code: 0x97
            })
        );
        let suback = parse(0x90, &[0, 1, 0, 1, 0x97], true);
        assert_eq!(suback, Ok(Packet::Suback { codes: &[1, 0x97] }));
        assert_eq!(split(&[0x30, 0xff, 0xff, 0xff, 0xff]), Err(Malformed));
    }

    #[test]
    fn filters_select_as_the_standard_says() {
        for (filter, topic, selected) in [
            ("a/b", "a/b", true),
            ("a/+", "a/b", true),
            ("a/+", "a/b/c", false),
            ("a/#", "a", true),
            ("#", "a/b", true),
            ("a/b/c", "a/b", false),
        ] {
            assert_eq!(matches(filter, topic), selected, "{filter} {topic}");
        }
    }
}
