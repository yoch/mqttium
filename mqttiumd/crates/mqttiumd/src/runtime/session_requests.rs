//! The outstanding session requests, one per CONNECT accepted and not yet
//! resolved, in the order their CONNECTs arrived (their sequence), with an
//! index of the earliest outstanding request of each Client Identifier.
//!
//! The order of contenders of one Client Identifier is the order of their
//! CONNECTs: a CONNECT waits for every earlier one whose open is
//! outstanding (`Runtime::takeover_blocked_by`), whatever the order in
//! which their sockets were accepted. The index answers that in one
//! look-up, so a reconnect burst of distinct Client Identifiers costs no
//! scan of every request for every pending CONNECT.

use super::PendingSession;
use mqttiumd_contract::packet::SharedBytes;
use std::collections::BTreeMap;

pub(super) struct SessionRequests {
    by_sequence: BTreeMap<u64, PendingSession>,
    /// For each Client Identifier with a request outstanding: the sequence
    /// of its earliest one, and how many it has.
    earliest: BTreeMap<SharedBytes, (u64, u32)>,
    /// Requests visited to answer `earliest_of` and to keep the index
    /// (tests count the work of a pass).
    #[cfg(test)]
    pub(super) visits: std::cell::Cell<u64>,
}

impl SessionRequests {
    pub(super) fn new() -> Self {
        Self {
            by_sequence: BTreeMap::new(),
            earliest: BTreeMap::new(),
            #[cfg(test)]
            visits: std::cell::Cell::new(0),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.by_sequence.len()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.by_sequence.is_empty()
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &PendingSession> {
        self.by_sequence.values()
    }

    /// The requests, to learn their operation or close intent: their
    /// Client Identifier and connection never change once inserted.
    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut PendingSession> {
        self.by_sequence.values_mut()
    }

    /// The request recorded at `sequence`, to learn what was done for it:
    /// its Client Identifier and connection never change once inserted.
    pub(super) fn get_mut(&mut self, sequence: u64) -> Option<&mut PendingSession> {
        self.by_sequence.get_mut(&sequence)
    }

    /// Records a request; `sequence` is above every earlier one.
    pub(super) fn insert(&mut self, sequence: u64, request: PendingSession) {
        debug_assert!(
            self.by_sequence
                .last_key_value()
                .is_none_or(|(last, _)| *last < sequence),
            "session requests are recorded in their CONNECTs' order"
        );
        if let Some((_, count)) = self.earliest.get_mut(request.client_id.as_slice()) {
            *count += 1;
        } else {
            self.earliest
                .insert(request.client_id.clone(), (sequence, 1));
        }
        self.by_sequence.insert(sequence, request);
    }

    /// The earliest outstanding request of `client_id`, if any.
    #[inline]
    pub(super) fn earliest_of(&self, client_id: &[u8]) -> Option<&PendingSession> {
        #[cfg(test)]
        self.visits.set(self.visits.get() + 1);
        let (sequence, _) = self.earliest.get(client_id)?;
        self.by_sequence.get(sequence)
    }

    /// The sequence of the earliest outstanding request of `client_id`.
    #[inline]
    pub(super) fn earliest_sequence_of(&self, client_id: &[u8]) -> Option<u64> {
        self.earliest.get(client_id).map(|(sequence, _)| *sequence)
    }

    /// The sequence of the request of `connection`, which is the earliest
    /// of its Client Identifier when its open is queued (a later CONNECT
    /// waits for every earlier one); otherwise looked for among them.
    pub(super) fn sequence_of(
        &self,
        client_id: &[u8],
        connection: mqttiumd_contract::ids::ConnectionGeneration,
    ) -> Option<u64> {
        let (first, _) = self.earliest.get(client_id)?;
        if self
            .by_sequence
            .get(first)
            .is_some_and(|request| request.connection == connection)
        {
            return Some(*first);
        }
        self.by_sequence
            .range(first..)
            .find(|(_, request)| request.connection == connection)
            .map(|(sequence, _)| *sequence)
    }

    /// Keeps the requests `keep` keeps; the index follows. A Client
    /// Identifier whose earliest request went and which has others left
    /// finds its next one (contenders only).
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&PendingSession) -> bool) {
        let mut moved: Vec<SharedBytes> = Vec::new();
        let earliest = &mut self.earliest;
        self.by_sequence.retain(|sequence, request| {
            if keep(request) {
                return true;
            }
            let client = request.client_id.as_slice();
            if let Some((first, count)) = earliest.get_mut(client) {
                *count -= 1;
                if *count == 0 {
                    earliest.remove(client);
                } else if *first == *sequence {
                    moved.push(request.client_id.clone());
                }
            }
            false
        });
        for client in moved {
            let next = self
                .by_sequence
                .iter()
                .inspect(|_| {
                    #[cfg(test)]
                    self.visits.set(self.visits.get() + 1);
                })
                .find(|(_, request)| request.client_id == client)
                .map(|(sequence, _)| *sequence);
            if let (Some(next), Some((first, _))) = (next, self.earliest.get_mut(client.as_slice()))
            {
                *first = next;
            }
        }
        debug_assert!(self.consistent());
    }

    /// The index agrees with the requests (debug builds).
    fn consistent(&self) -> bool {
        let mut expected: BTreeMap<&[u8], (u64, u32)> = BTreeMap::new();
        for (sequence, request) in &self.by_sequence {
            expected
                .entry(request.client_id.as_slice())
                .and_modify(|(_, count)| *count += 1)
                .or_insert((*sequence, 1));
        }
        expected.len() == self.earliest.len()
            && self
                .earliest
                .iter()
                .all(|(client, entry)| expected.get(client.as_slice()) == Some(entry))
    }
}
