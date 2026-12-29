//! MQTT 5 topic filters, byte-exact UTF-8 levels, no normalization (ADR 0031).

/// The most bytes of a topic name and of a filter: the length of a string of
/// MQTT.
pub const MAX_TOPIC_BYTES: usize = u16::MAX as usize;

/// The most `/` of a topic name and of a filter, as in Mosquitto. The core
/// walks the tree of the filters with a wildcard by recursion, no deeper than
/// their levels; a retained replay visits each level of the topics it meets.
pub const MAX_SEPARATORS: usize = 200;

/// What a shared subscription begins with.
const SHARED: &[u8] = b"$share/";

/// The filter that the topics of a shared subscription are matched with: that
/// of `$share/{ShareName}/{filter}`, whose whole text names a group of sessions
/// (MQTT 5.0, 4.8.2). None for an ordinary filter, and for one that begins so
/// but lacks a ShareName ([MQTT-4.8.2-1]), or the filter ([MQTT-4.8.2-2]).
#[must_use]
pub fn shared(filter: &[u8]) -> Option<&[u8]> {
    let named = filter.strip_prefix(SHARED)?;
    let end = named.iter().position(|b| *b == b'/')?;
    let (name, filter) = (&named[..end], &named[end + 1..]);
    let is_name = !name.is_empty() && !name.contains(&b'+') && !name.contains(&b'#');
    (is_name && !filter.is_empty()).then_some(filter)
}

/// The filter that topics are matched with, which the access rules judge too:
/// that of [`shared`], or `filter` itself.
#[must_use]
pub fn matched(filter: &[u8]) -> &[u8] {
    shared(filter).unwrap_or(filter)
}

/// A filter that a session may subscribe to, of a shared subscription or not.
#[must_use]
pub fn valid_filter(filter: &[u8]) -> bool {
    let whole = filter;
    let filter = matched(whole);
    if filter.is_empty()
        || whole.len() > MAX_TOPIC_BYTES
        || (filter.len() == whole.len() && filter.starts_with(SHARED))
        || whole.contains(&0)
        || core::str::from_utf8(whole).is_err()
    {
        return false;
    }
    let mut separators = 0;
    for (i, b) in filter.iter().enumerate() {
        let start = i == 0 || filter[i - 1] == b'/';
        separators += usize::from(*b == b'/');
        if (*b == b'#' && (!start || i + 1 != filter.len()))
            || (*b == b'+' && (!start || (i + 1 != filter.len() && filter[i + 1] != b'/')))
        {
            return false;
        }
    }
    separators <= MAX_SEPARATORS
}

/// A topic name a PUBLISH may carry: not empty, at most 65,535 bytes and
/// [`MAX_SEPARATORS`], UTF-8 without NUL, and no wildcard. A store checks a
/// name it reads back with it, once per row, so the encoder of an outgoing
/// PUBLISH need not check it again for every target.
#[must_use]
pub fn valid_name(name: &[u8]) -> bool {
    let mut separators = 0;
    for b in name {
        match *b {
            0 | b'+' | b'#' => return false,
            b'/' => separators += 1,
            _ => {}
        }
    }
    !name.is_empty()
        && name.len() <= MAX_TOPIC_BYTES
        && separators <= MAX_SEPARATORS
        && core::str::from_utf8(name).is_ok()
}

/// Linear level comparison without allocation, recursion or backtracking.
/// Callers validate stored filters before they become routes.
#[must_use]
pub fn matches(filter: &[u8], topic: &[u8]) -> bool {
    if topic.first() == Some(&b'$') && matches!(filter.first(), Some(b'+' | b'#')) {
        return false;
    }
    let mut filters = filter.split(|b| *b == b'/');
    let mut topics = topic.split(|b| *b == b'/');
    loop {
        match (filters.next(), topics.next()) {
            (Some(b"#"), _) => return true,
            (Some(f), Some(t)) if f == b"+" || f == t => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_mqtt_table_and_empty_levels() {
        for (f, t, yes) in [
            ("a/#", "a", true),
            ("a/#", "a/", true),
            ("a/+", "a", false),
            ("a/+", "a/", true),
            ("+/+", "/x", true),
            ("#", "$SYS/x", false),
            ("$SYS/#", "$SYS/x", true),
            ("a/+/#", "a/b", true),
            ("é/+/温度", "é//温度", true),
            ("é/#", "e/x", false),
            ("a/+", "a/x/y", false),
            ("a/+/", "a//", true),
            ("a", "A", false),
            ("/", "/", true),
            ("+/+", "/", true),
        ] {
            assert_eq!(matches(f.as_bytes(), t.as_bytes()), yes, "{f} -> {t}");
        }
    }
    #[test]
    fn independent_filter_grammar() {
        for f in ["", "a#", "a/+x", "a/#/b", "a/++", "a\0b"] {
            assert!(!valid_filter(f.as_bytes()), "{f}");
        }
        for f in ["#", "+", "a/+/#", "/", "a//+", "$SYS/#", "温度/+"] {
            assert!(valid_filter(f.as_bytes()), "{f}");
        }
    }

    /// The grammar of MQTT 5.0, 4.8.2: a ShareName of one character at least,
    /// without `/`, `+` nor `#`, then a `/` and a filter.
    #[test]
    fn a_shared_subscription_has_a_name_and_a_filter() {
        for (filter, topics) in [
            ("$share/g/a", "a"),
            ("$share/g//", "/"),
            ("$share/g//a", "/a"),
            ("$share/g/#", "#"),
            ("$share/g/+/b", "+/b"),
            ("$share/é/温度/+", "温度/+"),
            ("$share/$share/$SYS/#", "$SYS/#"),
        ] {
            assert_eq!(shared(filter.as_bytes()), Some(topics.as_bytes()));
            assert_eq!(matched(filter.as_bytes()), topics.as_bytes());
            assert!(valid_filter(filter.as_bytes()), "{filter}");
        }
        for filter in [
            "$share/",
            "$share//",
            "$share//a",
            "$share/g",
            "$share/g/",
            "$share/g+/a",
            "$share/+/a",
            "$share/#",
            "$share/g#/a",
        ] {
            assert_eq!(shared(filter.as_bytes()), None, "{filter}");
            assert!(!valid_filter(filter.as_bytes()), "{filter}");
        }
        // The filter within has the grammar of any other.
        for filter in [
            "$share/g/a#",
            "$share/g/a/#/b",
            "$share/g/a\0",
            "$share/\0/a",
        ] {
            assert!(!valid_filter(filter.as_bytes()), "{filter}");
        }
        // Ordinary filters, though they look like one.
        for filter in ["$share", "$shared/g/a", "a/$share/g/a", "+/g/a"] {
            assert_eq!(shared(filter.as_bytes()), None, "{filter}");
            assert_eq!(matched(filter.as_bytes()), filter.as_bytes());
            assert!(valid_filter(filter.as_bytes()), "{filter}");
        }
    }

    /// The levels of the name are not those of the filter, and the whole text
    /// is a string of MQTT.
    #[test]
    fn a_shared_filter_has_as_many_levels_as_another() {
        let most = alloc::vec!["+"; MAX_SEPARATORS + 1].join("/");
        let shared = alloc::format!("$share/g/{most}");
        assert!(valid_filter(shared.as_bytes()));
        assert!(!valid_filter(alloc::format!("{shared}/+").as_bytes()));
        let longest = "a".repeat(MAX_TOPIC_BYTES - "$share/g/".len());
        assert!(valid_filter(
            alloc::format!("$share/g/{longest}").as_bytes()
        ));
        assert!(!valid_filter(
            alloc::format!("$share/gg/{longest}").as_bytes()
        ));
    }

    #[test]
    fn a_name_and_a_filter_have_a_most_of_levels() {
        for level in ["", "a", "+"] {
            let most = alloc::vec![level; MAX_SEPARATORS + 1].join("/");
            let more = alloc::vec![level; MAX_SEPARATORS + 2].join("/");
            assert!(valid_filter(most.as_bytes()));
            assert!(!valid_filter(more.as_bytes()));
            assert_eq!(valid_name(most.as_bytes()), level != "+");
            assert!(!valid_name(more.as_bytes()));
        }
    }
}
