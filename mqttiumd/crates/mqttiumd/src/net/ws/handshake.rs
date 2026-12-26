//! The HTTP request that opens a WebSocket connection, and its answer
//! (RFC 6455, section 4.2).

/// What the server adds to the key of the client (RFC 6455, section 1.3).
const GUID: &[u8] = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// A request that has not arrived whole. It holds what has come of it: a
/// header that announces a length takes no memory.
#[derive(Default)]
pub(crate) struct Request {
    head: Vec<u8>,
}

/// A request that opens the connection.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Granted {
    /// How many of the bytes given last belong to the request. A client waits
    /// for the answer before it sends more (RFC 6455, section 4.1). One that
    /// does not is not refused, for that would depend on how its bytes were
    /// cut on the way: the ones that follow are frames.
    pub taken: usize,
    /// What goes out before any frame.
    pub answer: String,
}

/// Why a request does not open the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Not an HTTP request, or one with a body.
    Malformed,
    /// An HTTP request that does not ask for a WebSocket connection as
    /// RFC 6455, section 4.2.1, requires.
    NotWebSocket,
    /// It does not offer `mqtt`. One that offers `mqttv3.1` alone speaks MQTT
    /// 3.1, which the broker does not.
    Subprotocol,
    /// It does not come from an origin that the listener allows.
    Origin,
    Method,
    /// A version of the WebSocket protocol other than 13.
    Version,
    TooLong,
    HttpVersion,
}

impl Refusal {
    /// The reason that the end of the connection is given.
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Malformed => "ws_malformed_request",
            Self::NotWebSocket => "ws_not_requested",
            Self::Subprotocol => "ws_subprotocol",
            Self::Origin => "ws_origin_not_allowed",
            Self::Method => "ws_method",
            Self::Version => "ws_version",
            Self::TooLong => "ws_request_too_long",
            Self::HttpVersion => "ws_http_version",
        }
    }

    /// The whole answer, after which the connection closes.
    pub(crate) fn answer(self) -> &'static str {
        match self {
            Self::Malformed | Self::NotWebSocket => {
                "HTTP/1.1 400 Bad Request\r\n\
                 Connection: close\r\n\
                 Content-Length: 0\r\n\r\n"
            }
            Self::Subprotocol => {
                "HTTP/1.1 400 Bad Request\r\n\
                 Connection: close\r\n\
                 Content-Type: text/plain\r\n\
                 Content-Length: 78\r\n\r\n\
                 This broker speaks MQTT 3.1.1 and 5.0: offer the WebSocket subprotocol mqtt.\r\n"
            }
            Self::Origin => {
                "HTTP/1.1 403 Forbidden\r\n\
                 Connection: close\r\n\
                 Content-Length: 0\r\n\r\n"
            }
            Self::Method => {
                "HTTP/1.1 405 Method Not Allowed\r\n\
                 Allow: GET\r\n\
                 Connection: close\r\n\
                 Content-Length: 0\r\n\r\n"
            }
            Self::Version => {
                "HTTP/1.1 426 Upgrade Required\r\n\
                 Upgrade: websocket\r\n\
                 Connection: Upgrade, close\r\n\
                 Sec-WebSocket-Version: 13\r\n\
                 Content-Length: 0\r\n\r\n"
            }
            Self::TooLong => {
                "HTTP/1.1 431 Request Header Fields Too Large\r\n\
                 Connection: close\r\n\
                 Content-Length: 0\r\n\r\n"
            }
            Self::HttpVersion => {
                "HTTP/1.1 505 HTTP Version Not Supported\r\n\
                 Connection: close\r\n\
                 Content-Length: 0\r\n\r\n"
            }
        }
    }
}

impl Request {
    /// The memory of what has come of it.
    pub(crate) fn holds(&self) -> usize {
        self.head.capacity()
    }

    /// Takes the bytes that have come, up to the end of the request; `None`:
    /// all of them, and it goes on. It holds `limit` bytes at most. `origins`
    /// are those that the listener allows; without any, all are.
    ///
    /// A byte that no request holds ends it at once: a client that speaks
    /// MQTT or TLS to this listener does not wait for an answer to the rest.
    pub(crate) fn read(
        &mut self,
        bytes: &[u8],
        limit: usize,
        origins: &[String],
    ) -> Result<Option<Granted>, Refusal> {
        for (at, &byte) in bytes.iter().enumerate() {
            if self.head.len() == limit {
                return Err(Refusal::TooLong);
            }
            let line_ends = self.head.last() == Some(&b'\r');
            if line_ends != (byte == b'\n')
                || byte.is_ascii_control() && !matches!(byte, b'\t' | b'\r' | b'\n')
            {
                return Err(Refusal::Malformed);
            }
            self.head.push(byte);
            if let Some(lines) = self.head.strip_suffix(b"\r\n\r\n") {
                let answer = grant(lines, origins)?;
                return Ok(Some(Granted {
                    taken: at + 1,
                    answer,
                }));
            }
        }
        Ok(None)
    }
}

/// The answer to the request of these `lines`, if it opens the connection.
fn grant(lines: &[u8], origins: &[String]) -> Result<String, Refusal> {
    let mut lines = lines
        .split(|byte| *byte == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line));
    request_line(lines.next().unwrap_or_default())?;

    let (mut host, mut key, mut version, mut origin) = (None, None, None, None);
    let (mut upgrade, mut connection) = (false, false);
    let mut mqtt = false;
    for line in lines {
        let colon = line.iter().position(|byte| *byte == b':');
        let (name, value) = line.split_at(colon.ok_or(Refusal::Malformed)?);
        let value = value[1..].trim_ascii();
        if !is_token(name) {
            return Err(Refusal::Malformed);
        }
        let named = |other: &str| name.eq_ignore_ascii_case(other.as_bytes());
        if named("Host") {
            once(&mut host, value)?;
        } else if named("Upgrade") {
            upgrade |= list(value).any(|item| item.eq_ignore_ascii_case(b"websocket"));
        } else if named("Connection") {
            connection |= list(value).any(|item| item.eq_ignore_ascii_case(b"upgrade"));
        } else if named("Sec-WebSocket-Key") {
            once(&mut key, value)?;
        } else if named("Sec-WebSocket-Version") {
            once(&mut version, value)?;
        } else if named("Sec-WebSocket-Protocol") {
            mqtt |= list(value).any(|item| item == b"mqtt");
        } else if named("Origin") {
            once(&mut origin, value)?;
        } else if named("Transfer-Encoding") || named("Content-Length") && value != b"0" {
            // The bytes of a body would be read as frames.
            return Err(Refusal::Malformed);
        }
    }

    if host.is_none_or(<[u8]>::is_empty) || !upgrade || !connection {
        return Err(Refusal::NotWebSocket);
    }
    if version.is_some_and(|version| version != b"13") {
        return Err(Refusal::Version);
    }
    let (Some(_), Some(key)) = (version, key.filter(|key| is_key(key))) else {
        return Err(Refusal::NotWebSocket);
    };
    let allowed = |origin| origins.iter().any(|one| one.as_bytes() == origin);
    if !origins.is_empty() && !origin.is_some_and(allowed) {
        return Err(Refusal::Origin);
    }
    if !mqtt {
        return Err(Refusal::Subprotocol);
    }
    let accept = base64(&sha1(&[key, GUID].concat()));
    let answer = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\
         Sec-WebSocket-Protocol: mqtt\r\n\r\n"
    );
    #[cfg(feature = "mutants")]
    let answer = crate::mutant::websocket_answer(answer);
    Ok(answer)
}

/// `GET <target> HTTP/1.1`, or a later 1.x. The target says nothing to MQTT.
fn request_line(line: &[u8]) -> Result<(), Refusal> {
    let mut parts = line.split(|byte| *byte == b' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(Refusal::Malformed);
    };
    let Some([major @ b'0'..=b'9', b'.', minor @ b'0'..=b'9']) = version.strip_prefix(b"HTTP/")
    else {
        return Err(Refusal::Malformed);
    };
    if !is_token(method) || target.is_empty() {
        Err(Refusal::Malformed)
    } else if *major != b'1' {
        Err(Refusal::HttpVersion)
    } else if method != b"GET" {
        Err(Refusal::Method)
    } else if *minor == b'0' {
        // HTTP/1.0 has no upgrade.
        Err(Refusal::NotWebSocket)
    } else {
        Ok(())
    }
}

/// A header field that a request has once.
fn once<'a>(field: &mut Option<&'a [u8]>, value: &'a [u8]) -> Result<(), Refusal> {
    match field.replace(value) {
        None => Ok(()),
        Some(_) => Err(Refusal::Malformed),
    }
}

/// The items of a value separated by commas.
fn list(value: &[u8]) -> impl Iterator<Item = &[u8]> {
    value.split(|byte| *byte == b',').map(<[u8]>::trim_ascii)
}

fn is_token(name: &[u8]) -> bool {
    !name.is_empty()
        && name
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(byte))
}

/// Whether `key` is the base64 of 16 bytes. They are not decoded: nothing
/// reads them (RFC 6455, section 4.2.2).
fn is_key(key: &[u8]) -> bool {
    key.strip_suffix(b"==").is_some_and(|digits| {
        digits.len() == 22 && digits.iter().all(|digit| BASE64.contains(digit))
    })
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// The base64 of `bytes`, with padding (RFC 4648, section 4).
fn base64(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for group in bytes.chunks(3) {
        let mut bits = [0; 4];
        bits[1..=group.len()].copy_from_slice(group);
        let bits = u32::from_be_bytes(bits);
        for digit in 0..4 {
            text.push(if digit <= group.len() {
                char::from(BASE64[(bits >> (18 - 6 * digit)) as usize & 63])
            } else {
                '='
            });
        }
    }
    text
}

/// The SHA-1 of `message` (RFC 3174). WebSocket asks for it to show that the
/// server has read the request; it protects nothing.
fn sha1(message: &[u8]) -> [u8; 20] {
    let mut state = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let (blocks, rest) = message.as_chunks::<64>();
    let mut last = [0; 128];
    last[..rest.len()].copy_from_slice(rest);
    last[rest.len()] = 0x80;
    let end = if rest.len() < 56 { 64 } else { 128 };
    last[end - 8..end].copy_from_slice(&(message.len() as u64 * 8).to_be_bytes());
    for block in blocks.iter().chain(last[..end].as_chunks::<64>().0) {
        sha1_block(&mut state, block);
    }
    let mut digest = [0; 20];
    for (bytes, word) in digest.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        *bytes = word.to_be_bytes();
    }
    digest
}

fn sha1_block(state: &mut [u32; 5], block: &[u8; 64]) {
    let mut words = [0; 80];
    for (word, bytes) in words.iter_mut().zip(block.as_chunks::<4>().0) {
        *word = u32::from_be_bytes(*bytes);
    }
    for t in 16..80 {
        words[t] = (words[t - 3] ^ words[t - 8] ^ words[t - 14] ^ words[t - 16]).rotate_left(1);
    }
    let [mut a, mut b, mut c, mut d, mut e] = *state;
    for (t, word) in words.into_iter().enumerate() {
        let (f, k): (u32, u32) = match t {
            0..20 => ((b & c) | (!b & d), 0x5A82_7999),
            20..40 => (b ^ c ^ d, 0x6ED9_EBA1),
            40..60 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
            _ => (b ^ c ^ d, 0xCA62_C1D6),
        };
        let next = a
            .rotate_left(5)
            .wrapping_add(f)
            .wrapping_add(e)
            .wrapping_add(word)
            .wrapping_add(k);
        (a, b, c, d, e) = (next, a, b.rotate_left(30), c, d);
    }
    for (sum, word) in state.iter_mut().zip([a, b, c, d, e]) {
        *sum = sum.wrapping_add(word);
    }
}

#[cfg(test)]
pub(super) mod tests;
