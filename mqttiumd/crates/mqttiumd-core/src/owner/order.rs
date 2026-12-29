//! PUBLISH answer order within one session (ADR 0050).
use crate::contract::ids::ConnectionGeneration;

pub type Origin = Option<(ConnectionGeneration, u64)>;
/// Slot index, whether unanswered, and the first reception on its connection.
pub type Row = (usize, bool, Origin);

#[inline]
#[must_use]
pub fn place(current: ConnectionGeneration, origin: Origin) -> Option<u64> {
    origin
        .filter(|(connection, _)| *connection == current)
        .map(|(_, order)| order)
}

/// Without a planned override the candidate itself is in this session's
/// rows, at its own order or already answered (a repeated PUBREC).
/// Lazy lookups keep the empty and singleton paths free of extra work.
#[inline]
pub fn preceded<I: Iterator<Item = Row>>(
    unanswered: usize,
    order: u64,
    seen: Option<(usize, Option<u64>)>,
    rows: impl FnOnce() -> Option<(usize, I)>,
    current: impl FnOnce() -> Option<ConnectionGeneration>,
) -> bool {
    if seen.is_none() && unanswered == 0 {
        return false;
    }
    let Some((len, mut rows)) = rows() else {
        return false;
    };
    if seen.is_none() && len <= 1 {
        return false;
    }
    let Some(current) = current() else {
        return false;
    };
    rows.any(|(index, waiting, origin)| {
        let position = match seen {
            Some((changed, position)) if changed == index => position,
            _ if waiting => place(current, origin),
            _ => None,
        };
        position.is_some_and(|earlier| earlier < order)
    })
}

/// A held or pending candidate contributes to the global count itself.
#[inline]
pub fn must_wait<I: Iterator<Item = Row>>(
    unanswered: usize,
    waiting: bool,
    origin: Origin,
    rows: impl FnOnce() -> Option<(usize, I)>,
    current: impl FnOnce() -> Option<ConnectionGeneration>,
) -> bool {
    if unanswered <= usize::from(waiting) {
        return false;
    }
    let Some(current) = current() else {
        return false;
    };
    place(current, origin)
        .is_some_and(|order| preceded(unanswered, order, None, rows, || Some(current)))
}
