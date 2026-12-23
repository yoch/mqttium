//! MQTT 5 topic filters, byte-exact UTF-8 levels, no normalization (ADR 0031).

/// The most bytes of a topic name and of a filter: the length of a string of
/// MQTT.
pub const MAX_TOPIC_BYTES: usize = u16::MAX as usize;

/// The most `/` of a topic name and of a filter, as in Mosquitto. The filters
/// with a wildcard are a tree of one node for each level, that the core walks
/// by recursion; a retained replay visits each level of the topics it meets.
pub const MAX_SEPARATORS: usize = 200;

/// Shared subscriptions belong to a separate unsupported profile.
#[must_use]
pub fn valid_filter(filter: &[u8]) -> bool {
    if filter.is_empty()
        || filter.len() > MAX_TOPIC_BYTES
        || filter.starts_with(b"$share/")
        || filter.contains(&0)
        || core::str::from_utf8(filter).is_err()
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
        for f in ["", "a#", "a/+x", "a/#/b", "a/++", "$share/g/a", "a\0b"] {
            assert!(!valid_filter(f.as_bytes()), "{f}");
        }
        for f in ["#", "+", "a/+/#", "/", "a//+", "$SYS/#", "温度/+"] {
            assert!(valid_filter(f.as_bytes()), "{f}");
        }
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
