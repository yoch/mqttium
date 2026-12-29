//! What the standard says of topics, for the harnesses. Nothing here is
//! taken from the code that is proved.

/// What the filter of a shared subscription begins with ([MQTT-4.8.2-1]).
pub const SHARE: &[u8] = b"$share/";

/// A text of `length` bytes, the first of `all`.
pub struct Text<const MOST: usize> {
    pub all: [u8; MOST],
    pub length: usize,
}

impl<const MOST: usize> Text<MOST> {
    pub fn bytes(&self) -> &[u8] {
        &self.all[..self.length]
    }
}

#[cfg(kani)]
fn any_text<const MOST: usize>() -> Text<MOST> {
    let text = Text {
        all: kani::any(),
        length: kani::any(),
    };
    kani::assume(1 <= text.length && text.length <= MOST);
    text
}

/// Any filter of one byte to `MOST`, its wildcards where they may be.
#[cfg(kani)]
pub fn any_filter<const MOST: usize>() -> Text<MOST> {
    let filter = any_text();
    kani::assume(levels(filter.bytes()));
    filter
}

/// Any topic of one byte to `MOST`, without a wildcard.
#[cfg(kani)]
pub fn any_name<const MOST: usize>() -> Text<MOST> {
    let name = any_text();
    kani::assume(plain(name.bytes()));
    name
}

/// Well-formed UTF-8, as the grammar of RFC 3629, 4 ([MQTT-1.5.4-1]).
pub fn utf8(bytes: &[u8]) -> bool {
    // How many bytes the character still wants, and between which two the
    // next one is.
    let (mut wanted, mut low, mut high) = (0u8, 0x80, 0xbf);
    for &byte in bytes {
        if wanted > 0 {
            if byte < low || byte > high {
                return false;
            }
            (wanted, low, high) = (wanted - 1, 0x80, 0xbf);
            continue;
        }
        (wanted, low, high) = match byte {
            0x00..=0x7f => (0, 0x80, 0xbf),
            0xc2..=0xdf => (1, 0x80, 0xbf),
            0xe0 => (2, 0xa0, 0xbf),
            0xe1..=0xec | 0xee | 0xef => (2, 0x80, 0xbf),
            // No surrogate.
            0xed => (2, 0x80, 0x9f),
            0xf0 => (3, 0x90, 0xbf),
            0xf1..=0xf3 => (3, 0x80, 0xbf),
            0xf4 => (3, 0x80, 0x8f),
            _ => return false,
        };
    }
    wanted == 0
}

/// No U+0000 ([MQTT-4.7.3-2]) and no wildcard ([MQTT-4.7.0-1]).
pub fn plain(bytes: &[u8]) -> bool {
    let mut plain = true;
    for &byte in bytes {
        plain &= byte != 0 && byte != b'+' && byte != b'#';
    }
    plain
}

/// A Topic Name: a string of MQTT of one character at least ([MQTT-4.7.3-1]).
pub fn name(bytes: &[u8]) -> bool {
    !bytes.is_empty() && plain(bytes) && utf8(bytes)
}

/// Where a filter is, after its bytes so far.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    LevelBegins,
    InText,
    AfterPlus,
    AfterHash,
    Refused,
}

/// Each level is `+` alone, `#` alone and last, or a text without either
/// ([MQTT-4.7.1-1], [MQTT-4.7.1-2]).
fn step(place: Place, byte: u8) -> Place {
    match (place, byte) {
        (Place::Refused | Place::AfterHash, _) => Place::Refused,
        (_, b'/') => Place::LevelBegins,
        (Place::LevelBegins, b'+') => Place::AfterPlus,
        (Place::LevelBegins, b'#') => Place::AfterHash,
        (Place::AfterPlus, _) | (_, b'+' | b'#') => Place::Refused,
        _ => Place::InText,
    }
}

/// Whether the wildcards of a filter are where they may be.
pub fn levels(bytes: &[u8]) -> bool {
    let mut place = Place::LevelBegins;
    for &byte in bytes {
        place = step(place, byte);
    }
    place != Place::Refused
}

fn begins_as_shared(bytes: &[u8]) -> bool {
    bytes.len() >= SHARE.len()
        && bytes[0] == b'$'
        && bytes[1] == b's'
        && bytes[2] == b'h'
        && bytes[3] == b'a'
        && bytes[4] == b'r'
        && bytes[5] == b'e'
        && bytes[6] == b'/'
}

/// Where the filter of a shared subscription begins in its text:
/// `$share/{ShareName}/{filter}`, a ShareName of one character at least
/// without `/`, `+` nor `#`, and something after its `/` ([MQTT-4.8.2-1],
/// [MQTT-4.8.2-2]).
pub fn within_share(bytes: &[u8]) -> Option<usize> {
    if !begins_as_shared(bytes) {
        return None;
    }
    let mut ends = None;
    let mut wildcard = false;
    for (at, &byte) in bytes.iter().enumerate() {
        if at >= SHARE.len() && ends.is_none() {
            wildcard |= byte == b'+' || byte == b'#';
            if byte == b'/' {
                ends = Some(at);
            }
        }
    }
    let ends = ends?;
    (!wildcard && ends > SHARE.len() && ends + 1 < bytes.len()).then_some(ends + 1)
}

/// A Topic Filter, of a shared subscription when it begins as one.
pub fn filter(bytes: &[u8]) -> bool {
    let start = match within_share(bytes) {
        Some(start) => start,
        None if begins_as_shared(bytes) => return false,
        None => 0,
    };
    let mut place = Place::LevelBegins;
    let mut nul = false;
    for (at, &byte) in bytes.iter().enumerate() {
        nul |= byte == 0;
        if at >= start {
            place = step(place, byte);
        }
    }
    !bytes.is_empty() && !nul && place != Place::Refused && utf8(bytes)
}

/// Whether a valid filter matches a valid topic, of one byte at least each.
///
/// `held[j]` says, of a place in the filter, whether what follows it matches
/// what follows the place `j` in the topic. It is known at the end of the
/// filter, then found for each place before it:
/// - `#` takes all that is left, and `/#` also nothing: the parent level;
/// - `+` takes the bytes up to the next `/` or to the end, or none;
/// - another byte takes itself, and nothing is normalized ([MQTT-4.7.3-4]).
pub fn matches<const F: usize, const T: usize>(filter: &Text<F>, topic: &Text<T>) -> bool {
    let (f, t) = (&filter.all, &topic.all);
    // [MQTT-4.7.2-1]
    if t[0] == b'$' && (f[0] == b'+' || f[0] == b'#') {
        return false;
    }
    let mut held = [false; 16];
    held[topic.length] = true;
    let mut i = F;
    while i > 0 {
        i -= 1;
        if i >= filter.length {
            continue;
        }
        let parent = f[i] == b'/' && i + 2 == filter.length && f[i + 1] == b'#';
        let after = held;
        let mut j = T + 1;
        while j > 0 {
            j -= 1;
            held[j] = if j > topic.length {
                false
            } else if f[i] == b'#' {
                true
            } else if j == topic.length {
                parent || (f[i] == b'+' && after[j])
            } else if f[i] != b'+' {
                f[i] == t[j] && after[j + 1]
            } else if t[j] == b'/' {
                after[j]
            } else {
                held[j + 1]
            };
        }
    }
    held[0]
}
