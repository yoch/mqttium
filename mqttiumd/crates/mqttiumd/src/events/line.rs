//! One journal line written straight into a reusable buffer.
//!
//! The bytes are those `serde_json` writes for the same record built as a
//! `Value`: a `serde_json` object is a sorted map (the `preserve_order`
//! feature is off), so every object's members are written in increasing
//! key order, the record's own members (`format`, `kind`, `pid`,
//! `schema_version`, `seq`, and `time` when the record carries the wall
//! clock) merged among the caller's. A caller writes its
//! members in increasing key order at every depth (checked in debug
//! builds); the record's members are inserted where they sort.
use serde_json::{Map, Value};
use std::io::Write as _;

const FORMAT: &str = "mqttiumd.product-event";
const SCHEMA_VERSION: u32 = 1;
/// The record's own members, sorted; `time`, the last, only in a record
/// that carries the wall clock.
pub(super) const HEADER: [&str; 6] = ["format", "kind", "pid", "schema_version", "seq", "time"];
/// Nesting checked for key order; deeper objects are not checked.
#[cfg(debug_assertions)]
const CHECKED_DEPTH: usize = 8;

/// The members of one record being written.
pub(crate) struct Line<'b> {
    out: &'b mut Vec<u8>,
    kind: &'b str,
    seq: u64,
    pid: u32,
    /// The wall clock, in microseconds since the epoch, when the record
    /// carries it.
    time: Option<u64>,
    /// The record's own members already written or replaced (`HEADER`).
    header: usize,
    /// The record's own members it carries: all of `HEADER`, or all but
    /// `time`.
    header_len: usize,
    depth: usize,
    /// No member was written yet in the innermost open object.
    first: bool,
    #[cfg(debug_assertions)]
    last: [Option<&'static str>; CHECKED_DEPTH],
}

impl<'b> Line<'b> {
    /// Clears `out` and opens the record; `time`, microseconds since the
    /// epoch, is written as its `time` member (`wall_time`).
    pub(crate) fn start(
        out: &'b mut Vec<u8>,
        seq: u64,
        time: Option<u64>,
        kind: &'b str,
        pid: u32,
    ) -> Self {
        out.clear();
        out.push(b'{');
        Self {
            out,
            kind,
            seq,
            pid,
            time,
            header: 0,
            header_len: if time.is_some() {
                HEADER.len()
            } else {
                HEADER.len() - 1
            },
            depth: 0,
            first: true,
            #[cfg(debug_assertions)]
            last: [None; CHECKED_DEPTH],
        }
    }

    /// Writes the record's remaining own members and closes it, with its
    /// newline.
    pub(crate) fn finish(mut self) {
        debug_assert_eq!(self.depth, 0, "an object left open");
        while self.header < self.header_len {
            self.write_header();
        }
        self.out.extend_from_slice(b"}\n");
    }

    pub fn str(&mut self, key: &'static str, value: &str) {
        self.key(key);
        escape(self.out, value);
    }

    /// An unsigned integer, written as a JSON number.
    pub fn u64(&mut self, key: &'static str, value: u64) {
        self.key(key);
        number(self.out, value);
    }

    /// An unsigned integer written as a JSON string of its decimal digits,
    /// as `value.to_string()` is.
    pub fn u64_text(&mut self, key: &'static str, value: u64) {
        self.key(key);
        self.out.push(b'"');
        number(self.out, value);
        self.out.push(b'"');
    }

    /// Integers joined by `/` in one JSON string, as `format!("{}/{}")`
    /// writes them.
    pub fn u64_path(&mut self, key: &'static str, parts: &[u64]) {
        self.key(key);
        self.out.push(b'"');
        for (index, part) in parts.iter().enumerate() {
            if index != 0 {
                self.out.push(b'/');
            }
            number(self.out, *part);
        }
        self.out.push(b'"');
    }

    pub fn bool(&mut self, key: &'static str, value: bool) {
        self.key(key);
        self.out
            .extend_from_slice(if value { b"true" } else { b"false" });
    }

    pub fn null(&mut self, key: &'static str) {
        self.key(key);
        self.out.extend_from_slice(b"null");
    }

    /// A nested object whose members `members` writes, in key order.
    pub fn object(&mut self, key: &'static str, members: impl FnOnce(&mut Self)) {
        self.key(key);
        self.out.push(b'{');
        self.depth += 1;
        self.first = true;
        #[cfg(debug_assertions)]
        if let Some(last) = self.last.get_mut(self.depth) {
            *last = None;
        }
        members(self);
        self.depth -= 1;
        self.first = false;
        self.out.push(b'}');
    }

    /// The members of a free-form `serde_json` object, at this depth.
    pub(crate) fn members(&mut self, map: &Map<String, Value>) -> serde_json::Result<()> {
        for (key, value) in map {
            self.dynamic_key(key);
            serde_json::to_writer(&mut *self.out, value)?;
        }
        Ok(())
    }

    fn key(&mut self, key: &'static str) {
        #[cfg(debug_assertions)]
        if let Some(last) = self.last.get_mut(self.depth) {
            debug_assert!(
                last.is_none_or(|last| last < key),
                "journal key {key:?} out of order"
            );
            *last = Some(key);
        }
        self.dynamic_key(key);
    }

    fn dynamic_key(&mut self, key: &str) {
        if self.depth == 0 {
            while self.header < self.header_len && HEADER[self.header] < key {
                self.write_header();
            }
            // A caller's member of a record's own name replaces it, in its
            // place, as an assignment into the `Value` record does.
            if self.header < self.header_len && HEADER[self.header] == key {
                self.header += 1;
            }
        }
        self.separator();
        escape(self.out, key);
        self.out.push(b':');
    }

    fn separator(&mut self) {
        if self.first {
            self.first = false;
        } else {
            self.out.push(b',');
        }
    }

    fn write_header(&mut self) {
        let name = HEADER[self.header];
        self.header += 1;
        self.separator();
        escape(self.out, name);
        self.out.push(b':');
        match name {
            "format" => escape(self.out, FORMAT),
            "kind" => escape(self.out, self.kind),
            "pid" => number(self.out, u64::from(self.pid)),
            "schema_version" => number(self.out, u64::from(SCHEMA_VERSION)),
            "time" => super::wall_time::write_rfc3339(self.out, self.time.unwrap_or(0)),
            _ => {
                self.out.push(b'"');
                number(self.out, self.seq);
                self.out.push(b'"');
            }
        }
    }
}

fn number(out: &mut Vec<u8>, value: u64) {
    // Writing into a `Vec` cannot fail.
    let _ = write!(out, "{value}");
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// `value` as a JSON string, escaped as `serde_json` escapes it: `"` and
/// `\`, the five short control escapes, every other control character as
/// `\u00xx` in lower case, and everything else (DEL and non-ASCII
/// included) as it is.
pub(crate) fn escape(out: &mut Vec<u8>, value: &str) {
    out.push(b'"');
    let bytes = value.as_bytes();
    let mut start = 0;
    for (index, &byte) in bytes.iter().enumerate() {
        let short: &[u8] = match byte {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            0x08 => b"\\b",
            0x0c => b"\\f",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x00..=0x1f => b"",
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..index]);
        if short.is_empty() {
            out.extend_from_slice(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[usize::from(byte >> 4)],
                HEX[usize::from(byte & 0xf)],
            ]);
        } else {
            out.extend_from_slice(short);
        }
        start = index + 1;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

/// The bytes [`escape`] writes for `character`.
pub(super) const fn escaped_width(character: char) -> usize {
    match character {
        '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
        '\0'..='\u{1f}' => 6,
        _ => character.len_utf8(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn escaped(value: &str) -> Vec<u8> {
        let mut out = Vec::new();
        escape(&mut out, value);
        out
    }

    /// Every Unicode scalar value, alone and in runs, escapes as
    /// `serde_json` escapes it.
    #[test]
    fn the_escaper_writes_every_scalar_value_as_serde_json_does() {
        let scalars: Vec<char> = (0..=0x10_ffff_u32).filter_map(char::from_u32).collect();
        for c in scalars.iter().take(0x800) {
            let text = c.to_string();
            assert_eq!(escaped(&text), serde_json::to_vec(&text).unwrap(), "{c:?}");
        }
        for chunk in scalars.chunks(4096) {
            let text: String = chunk.iter().collect();
            assert_eq!(escaped(&text), serde_json::to_vec(&text).unwrap());
        }
    }

    #[test]
    fn the_escaper_matches_serde_json_on_adversarial_strings() {
        let long = "\"\\\u{0}\u{1f}\u{7f}é€😀".repeat(400);
        for text in [
            "",
            "plain",
            "\"",
            "\\",
            "\\\"",
            "a\"b\\c\nd\re\tf\u{8}g\u{c}h\u{0}i\u{1}j\u{1f}k\u{7f}l",
            "\u{2028}\u{2029}\u{feff}\u{fffd}",
            "é€😀 \u{10ffff}",
            "\\u0000",
            &long,
        ] {
            assert_eq!(
                escaped(text),
                serde_json::to_vec(&text).unwrap(),
                "{text:?}"
            );
        }
    }

    /// The record's own members are merged where they sort, whatever the
    /// caller's keys, and a caller's member of the same name replaces them.
    #[test]
    fn the_record_members_merge_as_a_sorted_value_merges_them() {
        let mut out = Vec::new();
        let mut line = Line::start(&mut out, 12, None, "k\"ind", 4242);
        line.str("a", "x");
        line.object("details", |details| {
            details.u64("n", 18_446_744_073_709_551_615);
            details.bool("t", true);
        });
        line.u64("kinda", 3);
        line.null("p");
        line.u64_path("schema_version", &[1, 0, 7]);
        line.str("z", "last");
        line.finish();
        let mut value = json!({
            "format": FORMAT, "schema_version": 1, "seq": "12", "kind": "k\"ind", "pid": 4242,
        });
        for (key, member) in json!({
            "a": "x",
            "details": {"n": 18_446_744_073_709_551_615_u64, "t": true},
            "kinda": 3,
            "p": null,
            "schema_version": "1/0/7",
            "z": "last",
        })
        .as_object()
        .unwrap()
        {
            value[key] = member.clone();
        }
        let mut expected = serde_json::to_vec(&value).unwrap();
        expected.push(b'\n');
        assert_eq!(
            String::from_utf8(out).unwrap(),
            String::from_utf8(expected).unwrap()
        );
    }

    /// A record that carries the wall clock has `time` where it sorts,
    /// after `seq` and among the caller's members, as a sorted `Value`
    /// would place it; without it, the same record has no such member.
    #[test]
    fn the_time_member_sorts_among_the_caller_members() {
        let write = |time| {
            let mut out = Vec::new();
            let mut line = Line::start(&mut out, 7, time, "ready", 9);
            line.str("seqz", "a");
            line.str("target", "b");
            line.str("tls", "c");
            line.finish();
            String::from_utf8(out).unwrap()
        };
        let mut value = json!({
            "format": FORMAT, "schema_version": 1, "seq": "7", "kind": "ready", "pid": 9,
            "seqz": "a", "target": "b", "tls": "c",
        });
        let mut expected = serde_json::to_string(&value).unwrap();
        expected.push('\n');
        assert_eq!(write(None), expected);
        value["time"] = json!("2026-12-19T21:57:45.161840Z");
        let mut expected = serde_json::to_string(&value).unwrap();
        expected.push('\n');
        assert_eq!(write(Some(1_797_717_465_161_840)), expected);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "out of order")]
    fn a_member_out_of_key_order_is_refused_in_debug_builds() {
        let mut out = Vec::new();
        let mut line = Line::start(&mut out, 1, None, "k", 1);
        line.str("b", "");
        line.str("a", "");
    }
}
