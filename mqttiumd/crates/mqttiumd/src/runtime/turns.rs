//! Sessions that wait for a turn, each once, the oldest first. One that
//! ends while it waits leaves at the cost of its own place, however many
//! wait with it.

use super::SessionId;
use mqttiumd_contract::flat_map::SegmentedMap;
use std::collections::BTreeMap;

pub(crate) struct Turns {
    /// The sessions that wait, by the place each took.
    order: BTreeMap<u64, SessionId>,
    /// The place of each session that waits.
    places: SegmentedMap<SessionId, u64>,
    next: u64,
}

impl Default for Turns {
    fn default() -> Self {
        Self {
            order: BTreeMap::new(),
            places: SegmentedMap::with_limit(crate::writer::SESSIONS),
            next: 0,
        }
    }
}

impl Turns {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.order.len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// Whether `session` waits. Tests.
    #[cfg(test)]
    pub(crate) fn contains(&self, session: &SessionId) -> bool {
        self.places.contains_key(session)
    }

    /// `session` waits behind the others, unless it waits already.
    pub(crate) fn push_back(&mut self, session: SessionId) {
        if self.places.contains_key(&session) {
            return;
        }
        self.next += 1;
        self.places.insert(session, self.next);
        self.order.insert(self.next, session);
    }

    /// The session that has waited longest, which waits no more.
    pub(crate) fn pop_front(&mut self) -> Option<SessionId> {
        let (_, session) = self.order.pop_first()?;
        self.places.remove(&session);
        Some(session)
    }

    /// `session`, if it waits, waits no more.
    pub(crate) fn remove(&mut self, session: &SessionId) {
        if let Some(place) = self.places.remove(session) {
            self.order.remove(&place);
        }
    }
}

impl std::fmt::Debug for Turns {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.order.values()).finish()
    }
}

#[cfg(test)]
impl<const N: usize> PartialEq<[SessionId; N]> for Turns {
    fn eq(&self, other: &[SessionId; N]) -> bool {
        self.order.values().eq(other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Against a plain list searched from end to end: the same sessions
    /// wait, in the same order, whatever joins, takes its turn, leaves or
    /// comes back.
    #[test]
    fn the_turns_are_those_of_a_plain_list() {
        let mut turns = Turns::default();
        let mut list: Vec<SessionId> = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..20_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let session = SessionId::new(state >> 32 & 31);
            match state % 5 {
                0 | 1 => {
                    turns.push_back(session);
                    if !list.contains(&session) {
                        list.push(session);
                    }
                }
                2 => {
                    let first = (!list.is_empty()).then(|| list.remove(0));
                    assert_eq!(turns.pop_front(), first);
                }
                _ => {
                    list.retain(|s| *s != session);
                    turns.remove(&session);
                }
            }
            assert!(turns.order.values().eq(&list), "{turns:?} for {list:?}");
            assert_eq!((turns.len(), turns.places.len()), (list.len(), list.len()));
            assert_eq!(turns.is_empty(), list.is_empty());
            assert_eq!(turns.contains(&session), list.contains(&session));
        }
    }
}
