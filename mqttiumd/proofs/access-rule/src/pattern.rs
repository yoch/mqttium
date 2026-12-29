//! What a line of an `acl_file` matches, for the harnesses, from the
//! description of the file. Nothing here is taken from the code that is
//! proved.

use mqttiumd_contract::access_rule::Subst;
use mqttiumd_proof_topics::standard::Text;

/// The longest user name and the longest ClientID.
const LONGEST: usize = 2;

/// A user name, or none, and a ClientID: any bytes, or no byte.
pub struct Identity {
    has_name: bool,
    user: Text<LONGEST>,
    client: Text<LONGEST>,
}

fn any_value() -> Text<LONGEST> {
    let value = Text {
        all: kani::any(),
        length: kani::any(),
    };
    kani::assume(value.length <= LONGEST);
    value
}

pub fn any_identity() -> Identity {
    Identity {
        has_name: kani::any(),
        user: any_value(),
        client: any_value(),
    }
}

impl Identity {
    pub fn subst(&self) -> Subst<'_> {
        Subst {
            user: self.has_name.then_some(self.user.bytes()),
            client: self.client.bytes(),
        }
    }

    /// Where the topic holds the values.
    pub fn places<const T: usize>(&self, topic: &Text<T>) -> Places {
        Places {
            user: held_at(&self.user, self.has_name, topic),
            client: held_at(&self.client, true, topic),
        }
    }
}

/// Whether the value of `%u`, and that of `%c`, is found at each place of a
/// topic: as one byte, as two bytes.
pub struct Places {
    user: [[bool; 2]; 8],
    client: [[bool; 2]; 8],
}

/// A value that is not known, is empty or holds a `/` is found nowhere.
fn held_at<const T: usize>(value: &Text<LONGEST>, known: bool, topic: &Text<T>) -> [[bool; 2]; 8] {
    let mut held = [[false; 2]; 8];
    let (v, t) = (&value.all, &topic.all);
    let mut j = 0;
    while j < T {
        let first = known && j < topic.length && v[0] != b'/' && v[0] == t[j];
        held[j][0] = first && value.length == 1;
        held[j][1] =
            first && value.length == 2 && j + 1 < topic.length && v[1] != b'/' && v[1] == t[j + 1];
        j += 1;
    }
    held
}

/// Stands for the search of a byte that `contains` makes in a value, which
/// the library makes a word at a time in a long text.
pub fn memchr_model(byte: u8, value: &[u8]) -> Option<usize> {
    assert!(value.len() <= LONGEST, "only a value is searched");
    if !value.is_empty() && value[0] == byte {
        Some(0)
    } else if value.len() > 1 && value[1] == byte {
        Some(1)
    } else {
        None
    }
}

/// Whether a line matches a topic: for an identity whose values are at these
/// places when it is a `pattern` line, as a filter when it has none. In a
/// pattern, a level that is `%u` or `%c` is the value and nothing else. A line
/// that begins with `$` matches only topics that do, one that does not matches
/// none that does, whatever the values are.
///
/// `held[j]` is as in `standard::matches`.
pub fn matches<const F: usize, const T: usize>(
    rule: &Text<F>,
    topic: &Text<T>,
    values: Option<&Places>,
) -> bool {
    let (f, t) = (&rule.all, &topic.all);
    if (t[0] == b'$') != (f[0] == b'$') {
        return false;
    }
    let mut held = [false; 16];
    held[topic.length] = true;
    // One place, and two, after the one that is looked at.
    let mut after_two = [false; 16];
    let mut i = F;
    while i > 0 {
        i -= 1;
        if i >= rule.length {
            continue;
        }
        let begins = i == 0 || f[i - 1] == b'/';
        let ends = i + 2 == rule.length || (i + 2 < rule.length && f[i + 2] == b'/');
        let letter = if i + 1 < F { f[i + 1] } else { 0 };
        let value = values.is_some()
            && begins
            && ends
            && f[i] == b'%'
            && (letter == b'u' || letter == b'c');
        let parent = f[i] == b'/' && i + 2 == rule.length && f[i + 1] == b'#';
        let after = held;
        let mut j = T + 1;
        while j > 0 {
            j -= 1;
            let found = match values {
                Some(values) if letter == b'u' => values.user[j],
                Some(values) => values.client[j],
                None => [false; 2],
            };
            held[j] = if j > topic.length {
                false
            } else if f[i] == b'#' {
                true
            } else if j == topic.length {
                parent || (f[i] == b'+' && after[j])
            } else if value {
                (found[0] && after_two[j + 1]) || (found[1] && after_two[j + 2])
            } else if f[i] != b'+' {
                f[i] == t[j] && after[j + 1]
            } else if t[j] == b'/' {
                after[j]
            } else {
                held[j + 1]
            };
        }
        after_two = after;
    }
    held[0]
}
