//! What a record does with text that does not fit: it is cut, and the
//! record says so. No text a client, a file or a configuration line
//! contains makes a record that cannot be written.
//!
//! `details.shortened` names the members that were cut, separated by
//! commas: what is left of each is the start of its text. `*` stands for
//! every member: only the record's own are left. No other record has the
//! member.
use serde_json::{Map, Value, json};

/// The member of `details` that names what was cut.
pub(super) const MARK: &str = "shortened";
/// The mark of a record of which only its own members are left.
pub(super) const EVERY_MEMBER: &str = "*";
/// The characters a cut text keeps: the length the event schema gives a
/// text of `details`.
const KEPT: usize = 256;

/// Writes `text` as the member `name` of `details`, cut when it is longer
/// than [`KEPT`], whatever room its record has.
pub(crate) fn insert_text(details: &mut Value, name: &str, text: &str) {
    let kept = kept(text);
    details[name] = json!(kept);
    if kept.len() < text.len() {
        details[MARK] = json!(name);
    }
}

/// What a record keeps of `text`.
pub(super) fn kept(text: &str) -> &str {
    end(text).map_or(text, |end| &text[..end])
}

/// The record of `line`, over its `budget`, with each of its texts and of
/// those of its `details` cut to [`KEPT`]. `None` when it is still over it.
pub(super) fn shortened(line: &[u8], budget: usize) -> Option<Vec<u8>> {
    let mut record: Map<String, Value> = serde_json::from_slice(line).ok()?;
    let mut names = cut(&mut record);
    let details = record.entry("details").or_insert_with(|| json!({}));
    let details = details.as_object_mut()?;
    names.append(&mut cut(details));
    // A text already cut (`insert_text`) stays named.
    names.extend(details.get(MARK).and_then(Value::as_str).map(str::to_owned));
    details.insert(MARK.to_owned(), json!(names.join(",")));
    let mut line = Value::Object(record).to_string().into_bytes();
    line.push(b'\n');
    (line.len() <= budget).then_some(line)
}

/// Cuts the texts of `members`: the names of those cut.
fn cut(members: &mut Map<String, Value>) -> Vec<String> {
    let mut names = Vec::new();
    for (name, value) in members {
        if let Value::String(text) = value
            && let Some(end) = end(text)
        {
            text.truncate(end);
            names.push(name.clone());
        }
    }
    names
}

/// Where a text longer than [`KEPT`] is cut, between two characters.
fn end(text: &str) -> Option<usize> {
    text.char_indices().nth(KEPT).map(|(end, _)| end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_over_its_bound_is_cut_between_characters_and_named() {
        let whole = "\u{1D11E}".repeat(KEPT);
        let mut details = json!({"qos": 1});
        insert_text(&mut details, "topic", &whole);
        assert_eq!(details, json!({"qos": 1, "topic": whole}));
        insert_text(&mut details, "topic", &format!("{whole}b"));
        assert_eq!(
            details,
            json!({"qos": 1, "topic": whole, "shortened": "topic"})
        );
    }
}
