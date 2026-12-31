//! The outstanding session requests, one per CONNECT accepted and not yet
//! resolved, in the order their CONNECTs arrived (their sequence), with
//! what finds one without a scan: the requests of each Client Identifier,
//! the one of each connection and the one of each lifecycle operation.
//!
//! The order of contenders of one Client Identifier is the order of their
//! CONNECTs: a CONNECT waits for every earlier one whose open is
//! outstanding (`Runtime::takeover_blocked_by`), whatever the order in
//! which their sockets were accepted. The index answers that in one
//! look-up, so a reconnect burst of distinct Client Identifiers costs no
//! scan of every request for every pending CONNECT, and the answer or the
//! close of one CONNECT visits none of the others that wait.

use super::PendingSession;
use mqttiumd_contract::ids::{ConnectionGeneration, OperationId};
use mqttiumd_contract::packet::SharedBytes;
use std::collections::{BTreeMap, BTreeSet};

/// The sequences of the requests of one Client Identifier, in order.
struct Contenders {
    first: u64,
    /// Those behind the first: none, but for contenders.
    later: Vec<u64>,
}

pub(super) struct SessionRequests {
    by_sequence: BTreeMap<u64, PendingSession>,
    by_client: BTreeMap<SharedBytes, Contenders>,
    by_connection: BTreeSet<(ConnectionGeneration, u64)>,
    by_operation: BTreeMap<OperationId, u64>,
    /// The connections that left while their open was submitted
    /// (`connection_left`), until its result.
    departed: BTreeSet<ConnectionGeneration>,
    /// Requests visited to answer `earliest_of` (tests count the work of a
    /// pass).
    #[cfg(test)]
    pub(super) visits: std::cell::Cell<u64>,
}

impl SessionRequests {
    pub(super) fn new() -> Self {
        Self {
            by_sequence: BTreeMap::new(),
            by_client: BTreeMap::new(),
            by_connection: BTreeSet::new(),
            by_operation: BTreeMap::new(),
            departed: BTreeSet::new(),
            #[cfg(test)]
            visits: std::cell::Cell::new(0),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.by_sequence.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.by_sequence.is_empty()
    }

    #[cfg(test)]
    pub(super) fn values(&self) -> impl Iterator<Item = &PendingSession> {
        self.by_sequence.values()
    }

    /// Records a request; `sequence` is above every earlier one.
    pub(super) fn insert(&mut self, sequence: u64, request: PendingSession) {
        debug_assert!(
            self.by_sequence
                .last_key_value()
                .is_none_or(|(last, _)| *last < sequence),
            "session requests are recorded in their CONNECTs' order"
        );
        if let Some(contenders) = self.by_client.get_mut(request.client_id.as_slice()) {
            contenders.later.push(sequence);
        } else {
            self.by_client.insert(
                request.client_id.clone(),
                Contenders {
                    first: sequence,
                    later: Vec::new(),
                },
            );
        }
        self.by_connection.insert((request.connection, sequence));
        if let Some(operation) = request.operation {
            self.by_operation.insert(operation, sequence);
        }
        self.by_sequence.insert(sequence, request);
    }

    /// The earliest outstanding request of `client_id`, if any.
    #[inline]
    pub(super) fn earliest_of(&self, client_id: &[u8]) -> Option<&PendingSession> {
        #[cfg(test)]
        self.visits.set(self.visits.get() + 1);
        let contenders = self.by_client.get(client_id)?;
        self.by_sequence.get(&contenders.first)
    }

    /// The connections of the outstanding requests of `client_id`, in order.
    pub(super) fn connections_of(
        &self,
        client_id: &SharedBytes,
    ) -> impl Iterator<Item = ConnectionGeneration> {
        let contenders = self.by_client.get(client_id);
        contenders
            .into_iter()
            .flat_map(|of| std::iter::once(&of.first).chain(&of.later))
            .map(|sequence| self.by_sequence[sequence].connection)
    }

    /// The sequence of the earliest outstanding request of `client_id`.
    #[inline]
    pub(super) fn earliest_sequence_of(&self, client_id: &[u8]) -> Option<u64> {
        self.by_client
            .get(client_id)
            .map(|contenders| contenders.first)
    }

    /// The sequences of the requests of `connection`: one CONNECT, one
    /// request.
    fn sequences_of(&self, connection: ConnectionGeneration) -> impl Iterator<Item = u64> + '_ {
        self.by_connection
            .range((connection, 0)..=(connection, u64::MAX))
            .map(|(_, sequence)| *sequence)
    }

    /// The sequence of the request of `connection`.
    pub(super) fn sequence_of(&self, connection: ConnectionGeneration) -> Option<u64> {
        self.sequences_of(connection).next()
    }

    /// The request of `connection`.
    pub(super) fn of(&self, connection: ConnectionGeneration) -> Option<&PendingSession> {
        self.by_sequence.get(&self.sequence_of(connection)?)
    }

    /// The request of `connection` was submitted as `operation`.
    pub(super) fn submitted(&mut self, connection: ConnectionGeneration, operation: OperationId) {
        if let Some(sequence) = self.sequence_of(connection)
            && let Some(request) = self.by_sequence.get_mut(&sequence)
        {
            if let Some(earlier) = request.operation.replace(operation) {
                self.by_operation.remove(&earlier);
            }
            self.by_operation.insert(operation, sequence);
        }
    }

    /// The request of `connection`, to set its close intent: the rest of
    /// it is indexed and changes only here (`submitted`).
    pub(super) fn of_mut(
        &mut self,
        connection: ConnectionGeneration,
    ) -> Option<&mut PendingSession> {
        let sequence = self.sequence_of(connection)?;
        self.by_sequence.get_mut(&sequence)
    }

    /// Forgets the request `sequence` and every place that names it.
    fn forget(&mut self, sequence: u64) {
        let Some(request) = self.by_sequence.remove(&sequence) else {
            return;
        };
        super::note_end_visited(1);
        self.by_connection.remove(&(request.connection, sequence));
        self.departed.remove(&request.connection);
        if let Some(operation) = request.operation {
            self.by_operation.remove(&operation);
        }
        let client = request.client_id.as_slice();
        if let Some(contenders) = self.by_client.get_mut(client) {
            if contenders.first != sequence {
                contenders.later.retain(|later| *later != sequence);
            } else if contenders.later.is_empty() {
                self.by_client.remove(client);
            } else {
                contenders.first = contenders.later.remove(0);
            }
        }
    }

    /// The request of `connection` goes, submitted or not.
    pub(super) fn remove_of(&mut self, connection: ConnectionGeneration) {
        while let Some(sequence) = self.sequence_of(connection) {
            self.forget(sequence);
        }
    }

    /// The request of `connection` goes unless its open was submitted: its
    /// result is still to come. Whether one went.
    pub(super) fn remove_unsubmitted_of(&mut self, connection: ConnectionGeneration) -> bool {
        let unsubmitted: Vec<u64> = self
            .sequences_of(connection)
            .filter(|sequence| self.by_sequence[sequence].operation.is_none())
            .collect();
        for &sequence in &unsubmitted {
            self.forget(sequence);
        }
        !unsubmitted.is_empty()
    }

    /// The request submitted as `operation` goes, its result applied: its
    /// connection.
    pub(super) fn remove_submitted(
        &mut self,
        operation: OperationId,
    ) -> Option<ConnectionGeneration> {
        let sequence = *self.by_operation.get(&operation)?;
        let connection = self.by_sequence.get(&sequence)?.connection;
        self.forget(sequence);
        Some(connection)
    }

    /// `connection` left the table of connections: its request, if one
    /// stays, waits for the result of its open.
    pub(super) fn connection_left(&mut self, connection: ConnectionGeneration) {
        if self.sequence_of(connection).is_some() {
            self.departed.insert(connection);
        }
    }

    /// The requests whose connection left (`connection_left`).
    #[inline]
    pub(super) fn departed(&self) -> usize {
        self.departed.len()
    }

    /// Every index names exactly the requests outstanding.
    #[cfg(test)]
    pub(super) fn check_consistent(&self) {
        let mut clients: BTreeMap<&[u8], Vec<u64>> = BTreeMap::new();
        for (sequence, request) in &self.by_sequence {
            clients
                .entry(request.client_id.as_slice())
                .or_default()
                .push(*sequence);
            assert!(
                self.by_connection
                    .contains(&(request.connection, *sequence))
            );
            if let Some(operation) = request.operation {
                assert_eq!(self.by_operation.get(&operation), Some(sequence));
            }
        }
        assert_eq!(self.by_connection.len(), self.by_sequence.len());
        assert_eq!(
            self.by_operation.len(),
            self.values()
                .filter(|request| request.operation.is_some())
                .count()
        );
        assert_eq!(clients.len(), self.by_client.len());
        for (client, sequences) in clients {
            let contenders = &self.by_client[client];
            assert_eq!(contenders.first, sequences[0]);
            assert_eq!(contenders.later, sequences[1..]);
        }
        for connection in &self.departed {
            assert!(self.sequence_of(*connection).is_some());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqttiumd_contract::ids::{LogicalOwnerId, OperationSeq, RunEpoch, StoreIncarnation};

    fn operation(sequence: u64) -> OperationId {
        OperationId::new(
            StoreIncarnation::new(1),
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            OperationSeq::new(sequence),
        )
    }

    /// Three contenders of one Client Identifier among another's request:
    /// after each change every index names exactly what is outstanding,
    /// and the earliest contender is the earliest left.
    #[test]
    fn every_index_follows_each_change() {
        let connection = ConnectionGeneration::new;
        let mut requests = SessionRequests::new();
        for (sequence, client) in [(1, "a"), (2, "b"), (3, "a"), (4, "a")] {
            requests.insert(
                sequence,
                PendingSession {
                    client_id: SharedBytes::copy_from(client.as_bytes(), 8).unwrap(),
                    connection: connection(10 + sequence),
                    operation: None,
                    close_intent: None,
                    takes_back_before: None,
                },
            );
            requests.check_consistent();
        }
        requests.submitted(connection(11), operation(1));
        requests.submitted(connection(11), operation(2));
        requests.check_consistent();
        assert!(!requests.remove_unsubmitted_of(connection(11)));
        requests.connection_left(connection(11));
        requests.connection_left(connection(99));
        assert_eq!(requests.departed(), 1);
        assert_eq!(requests.remove_submitted(operation(1)), None);
        assert!(requests.remove_unsubmitted_of(connection(13)));
        requests.check_consistent();
        assert_eq!(requests.earliest_sequence_of(b"a"), Some(1));
        assert_eq!(
            requests.remove_submitted(operation(2)),
            Some(connection(11))
        );
        requests.check_consistent();
        assert_eq!(requests.departed(), 0);
        assert_eq!(requests.earliest_sequence_of(b"a"), Some(4));
        requests.remove_of(connection(14));
        requests.check_consistent();
        assert_eq!(requests.earliest_sequence_of(b"a"), None);
        assert_eq!(requests.sequence_of(connection(12)), Some(2));
        assert_eq!(requests.len(), 1);
    }
}
