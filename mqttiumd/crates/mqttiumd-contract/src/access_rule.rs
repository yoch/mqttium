//! One rule of an `acl_file` against one topic, or against one filter.
//!
//! A rule matches a topic that starts with `$` only when its own text starts
//! with `$`, judged before any substitution. In a pattern, a level that is
//! exactly `%u` or `%c` matches the one topic level equal to the user name or
//! ClientID; elsewhere `%` is literal. A value that is empty or contains `/`
//! matches no level. Nothing here allocates.

/// The values `%u` and `%c` stand for, when a pattern is matched.
#[derive(Clone, Copy)]
pub struct Subst<'a> {
    pub user: Option<&'a [u8]>,
    pub client: &'a [u8],
}

/// One level of a rule against one level of a topic or filter. In a pattern,
/// a level that is exactly `%u` or `%c` stands for its value, which must be
/// one non-empty level.
fn level_eq(rule: &[u8], other: &[u8], subst: Option<Subst<'_>>) -> bool {
    let value = match (subst, rule) {
        (Some(s), b"%u") => s.user,
        (Some(s), b"%c") => Some(s.client),
        _ => return rule == other,
    };
    value.is_some_and(|v| !v.is_empty() && !v.contains(&b'/') && v == other)
}

/// Whether a rule text, a topic or a filter starts with `$`. A rule and a
/// topic match only when both do or neither does, judged on the rule's text
/// before substitution (Mosquitto's `topic_matches_sub`). A filter's topics
/// all start with `$` when its text does, and none does otherwise.
fn dollar(text: &[u8]) -> bool {
    text.first() == Some(&b'$')
}

fn is_wild(level: &[u8]) -> bool {
    level == b"+" || level == b"#"
}

/// Whether `topic` matches the rule `filter`, allocation-free.
#[must_use]
pub fn filter_matches(filter: &[u8], topic: &[u8], subst: Option<Subst<'_>>) -> bool {
    if dollar(filter) != dollar(topic) {
        return false;
    }
    let mut rule = filter.split(|&b| b == b'/');
    let mut levels = topic.split(|&b| b == b'/');
    loop {
        match (rule.next(), levels.next()) {
            (Some(b"#"), _) => return true,
            (Some(b"+"), Some(_)) => {}
            (Some(r), Some(t)) => {
                if !level_eq(r, t, subst) {
                    return false;
                }
            }
            (None, None) => return true,
            _ => return false,
        }
    }
}

/// Whether every topic `filter` matches is matched by `rule`. Conservative:
/// false when unsure. With no values (`subst` `None`), `filter` may itself be
/// a rule text: a level holding a token is then a literal of its own, and
/// the `$` test, made on the texts, holds for every identity.
#[must_use]
pub fn covers(rule: &[u8], filter: &[u8], subst: Option<Subst<'_>>) -> bool {
    if dollar(rule) != dollar(filter) {
        return false;
    }
    let mut r_levels = rule.split(|&b| b == b'/');
    let mut f_levels = filter.split(|&b| b == b'/');
    loop {
        match (r_levels.next(), f_levels.next()) {
            // `#` takes the rest; the filter ended: its topics end here, and
            // `x/#` matches `x`.
            (Some(b"#"), _) => return true,
            (Some(_), Some(b"#")) => return false,
            (Some(b"+"), Some(_)) => {}
            (Some(_), Some(b"+")) => return false,
            (Some(r), Some(f)) => {
                if !level_eq(r, f, subst) {
                    return false;
                }
            }
            (None, None) => return true,
            _ => return false,
        }
    }
}

/// Whether no topic matches both `rule` and `filter`. Conservative: false
/// when unsure.
#[must_use]
pub fn disjoint(rule: &[u8], filter: &[u8], subst: Option<Subst<'_>>) -> bool {
    if dollar(rule) != dollar(filter) {
        return true;
    }
    let mut r_levels = rule.split(|&b| b == b'/');
    let mut f_levels = filter.split(|&b| b == b'/');
    loop {
        match (r_levels.next(), f_levels.next()) {
            (Some(r), Some(f)) if is_wild(r) || is_wild(f) => {
                if r == b"#" || f == b"#" {
                    return false;
                }
            }
            (Some(r), Some(f)) => {
                if !level_eq(r, f, subst) {
                    return true;
                }
            }
            (Some(b"#"), None) | (None, Some(b"#")) | (None, None) => return false,
            _ => return true,
        }
    }
}
