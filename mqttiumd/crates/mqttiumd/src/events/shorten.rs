//! What a record does with text that does not fit: it is cut, and the
//! record says so. No text a client, a file or a configuration line
//! contains makes a record that cannot be written.
//!
//! `details.shortened` names the members that were cut, separated by
//! commas: what is left of each is a prefix of its text. `*` stands for
//! every member: only the record's own are left. No other record has the
//! member.
use super::line::{HEADER, escaped_width};
use serde_json::{Map, Value, json};

/// The member of `details` that names what was cut.
pub(super) const MARK: &str = "shortened";
/// The mark of a record of which only its own members are left.
pub(super) const EVERY_MEMBER: &str = "*";

/// Writes `text` as the member `name` of `details`, cut to its first
/// `most` characters: the bound of a member that has one of its own,
/// whatever room its record has.
pub(crate) fn insert_text(details: &mut Value, name: &str, text: &str, most: usize) {
    match text.char_indices().nth(most) {
        Some((end, _)) => {
            details[name] = json!(text[..end]);
            details[MARK] = json!(name);
        }
        None => details[name] = json!(text),
    }
}

/// The record of `line`, over `budget`, with its texts cut so that its
/// line fits: every text longer than one common length is cut to it. The
/// length is searched by halves, against the whole line each time, its
/// escapes and its mark included. `None` when the record is over the
/// budget without any text.
pub(super) fn shortened(line: &[u8], budget: usize) -> Option<Vec<u8>> {
    let record: Map<String, Value> = serde_json::from_slice(line).ok()?;
    let mut fits = None;
    // Every width tried below `low` fits; none from `high` on does.
    let (mut low, mut high) = (0, budget);
    while low < high {
        let width = low + (high - low) / 2;
        let cut = cut_to(&record, width);
        if cut.len() <= budget {
            fits = Some(cut);
            low = width + 1;
        } else {
            high = width;
        }
    }
    fits
}

/// The line of `record` with every text wider than `width` cut to it, and
/// its mark.
fn cut_to(record: &Map<String, Value>, width: usize) -> Vec<u8> {
    let mut record = record.clone();
    let mut names = Vec::new();
    for (name, value) in &mut record {
        if !HEADER.contains(&name.as_str()) {
            cut(value, name, width, &mut names);
        }
    }
    let details = record.entry("details").or_insert_with(|| json!({}));
    if !details.is_object() {
        *details = json!({});
    }
    // A member already cut to its own bound (`insert_text`) stays named.
    if let Some(name) = details.get(MARK).and_then(Value::as_str)
        && !names.iter().any(|known| known == name)
    {
        names.push(name.to_owned());
    }
    details[MARK] = json!(names.join(","));
    let mut line = Value::Object(record).to_string().into_bytes();
    line.push(b'\n');
    line
}

/// Cuts every text of `value`, the member `name`, to `width`.
fn cut(value: &mut Value, name: &str, width: usize, names: &mut Vec<String>) {
    match value {
        Value::String(text) => {
            let end = prefix(text, width);
            if end < text.len() {
                text.truncate(end);
                if !names.iter().any(|known| known == name) {
                    names.push(name.to_owned());
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                cut(item, name, width, names);
            }
        }
        Value::Object(members) => {
            for (name, member) in members {
                if name != MARK {
                    cut(member, name, width, names);
                }
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

/// The length of the longest prefix of `text`, in whole characters, whose
/// escaped form is at most `width` bytes.
fn prefix(text: &str, width: usize) -> usize {
    let mut left = width;
    for (index, character) in text.char_indices() {
        match left.checked_sub(escaped_width(character)) {
            Some(rest) => left = rest,
            None => return index,
        }
    }
    text.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The whole characters that fit, by their escaped width: one byte,
    /// two for a quote, six for a control character, a character of four
    /// bytes whole or not at all.
    #[test]
    fn a_prefix_is_whole_characters_within_their_escaped_width() {
        for (text, width, kept) in [
            ("abc", 3, "abc"),
            ("abc", 2, "ab"),
            ("\"\"\"", 5, "\"\""),
            ("\u{1}\u{1}", 11, "\u{1}"),
            ("\u{1}\u{1}", 12, "\u{1}\u{1}"),
            ("a\u{1D11E}b", 4, "a"),
            ("a\u{1D11E}b", 5, "a\u{1D11E}"),
            ("\u{1D11E}", 0, ""),
            ("", 0, ""),
        ] {
            assert_eq!(&text[..prefix(text, width)], kept, "{text:?} in {width}");
        }
    }

    /// `escaped_width` is what the line's escaper writes, for every
    /// character.
    #[test]
    fn the_escaped_width_is_the_escaper_s() {
        for character in (0..=0x10_ffff_u32).filter_map(char::from_u32) {
            let mut out = Vec::new();
            super::super::line::escape(&mut out, character.encode_utf8(&mut [0; 4]));
            assert_eq!(escaped_width(character), out.len() - 2, "{character:?}");
        }
    }

    #[test]
    fn a_text_over_its_own_bound_is_cut_and_named() {
        let mut details = json!({"qos": 1});
        insert_text(&mut details, "topic", "a\u{1D11E}b", 3);
        assert_eq!(details, json!({"qos": 1, "topic": "a\u{1D11E}b"}));
        insert_text(&mut details, "topic", "a\u{1D11E}b", 2);
        assert_eq!(
            details,
            json!({"qos": 1, "topic": "a\u{1D11E}", "shortened": "topic"})
        );
    }
}
