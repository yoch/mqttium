//! The sessions the store holds, by Client Identifier, as the coordinator
//! last learned them, with the connection of each and the number of those a
//! stop still waits for.
//!
//! A stop ends once every session is settled: detached with its deadline,
//! or with nothing the next start could not find by itself. It asks at
//! every turn, so the number of the others is kept where a session enters,
//! leaves or detaches, and no turn visits the sessions.
use super::note_end_visited;
use crate::writer::Session;
use mqttiumd_contract::flat_map::SegmentedMap;
use mqttiumd_contract::ids::{ConnectionGeneration, ConnectionKey, SessionId};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::session::{SessionDetachment, SessionExpiry, SessionGuard};
use mqttiumd_core::owner::Owner;
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Sessions {
    by_client: BTreeMap<SharedBytes, Session>,
    ids: BTreeSet<SessionId>,
    /// Those not `settled`.
    unsettled: usize,
    /// The connection of each session held that the core has attached, as of
    /// the last `refresh_bindings`.
    bindings: SegmentedMap<SessionId, ConnectionGeneration>,
    /// Whether a binding may have moved since.
    bindings_moved: bool,
    /// The sessions whose binding may differ from the one held here: those
    /// that entered or left since. The core tells those that it bound or
    /// unbound (`Owner::take_rebound`).
    rebound: Vec<SessionId>,
    /// The buffer of `refresh_bindings`, empty between two calls.
    scratch: Vec<ConnectionKey>,
}

/// Whether nothing of `session` is left for a stop to write: a session that
/// never expires stays, and the next start erases one of zero expiry. What
/// its close still has to commit (`Runtime::left_to_the_next_start`) is a
/// command, waited for as such.
fn settled(session: &Session) -> bool {
    match session.expiry {
        SessionExpiry::Never | SessionExpiry::OnDisconnect => true,
        SessionExpiry::After(_) => session.detached.is_some(),
    }
}

/// Reads only: every change goes through the methods below.
impl std::ops::Deref for Sessions {
    type Target = BTreeMap<SharedBytes, Session>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.by_client
    }
}

impl Sessions {
    /// Those the store held at the start, `most` at any time.
    pub(super) fn new(by_client: BTreeMap<SharedBytes, Session>, most: usize) -> Self {
        Self {
            ids: by_client.values().map(|held| held.id).collect(),
            unsettled: by_client.values().filter(|held| !settled(held)).count(),
            by_client,
            bindings: SegmentedMap::with_limit(most),
            bindings_moved: true,
            rebound: Vec::new(),
            scratch: Vec::new(),
        }
    }

    /// `session` of `client` was opened, in the place of the one held.
    pub(super) fn insert(&mut self, client: SharedBytes, session: Session) {
        let id = session.id;
        self.unsettled += usize::from(!settled(&session));
        if let Some(replaced) = self.by_client.insert(client, session) {
            self.unsettled -= usize::from(!settled(&replaced));
            self.ids.remove(&replaced.id);
            self.rebound.push(replaced.id);
        }
        self.ids.insert(id);
        self.rebound.push(id);
        self.bindings_moved = true;
    }

    /// `session` of `client` has ended. Another may be held for this client.
    pub(super) fn remove(&mut self, client: &[u8], session: SessionId) {
        if (self.by_client.get(client)).is_some_and(|held| held.id == session)
            && let Some(removed) = self.by_client.remove(client)
        {
            self.unsettled -= usize::from(!settled(&removed));
        }
        #[cfg(test)]
        assert!(
            self.by_client.values().all(|held| held.id != session),
            "the session ended is cached under another ClientID than its change's"
        );
        self.ids.remove(&session);
        self.rebound.push(session);
        self.bindings_moved = true;
    }

    #[inline]
    pub(super) fn holds(&self, session: SessionId) -> bool {
        self.ids.contains(&session)
    }

    /// Whether `guard` names the session as it is held now: the same
    /// session, opened by the same operation. Read only on a definitive
    /// refusal of a session end.
    #[cold]
    pub(super) fn is_current(&self, guard: SessionGuard) -> bool {
        self.holds(guard.session)
            && (self.by_client.values())
                .any(|held| held.id == guard.session && held.opened_by == guard.opened_by)
    }

    /// The core may have bound or unbound a session: `bindings` is to be
    /// refreshed before the next effects leave.
    #[inline]
    pub(super) fn bindings_may_move(&mut self) {
        self.bindings_moved = true;
    }

    #[inline]
    pub(super) fn bindings_moved(&self) -> bool {
        self.bindings_moved
    }

    /// The connection of each session held, once `bindings_moved` is false.
    #[inline]
    pub(super) fn bindings(&self) -> &SegmentedMap<SessionId, ConnectionGeneration> {
        &self.bindings
    }

    /// Brings `bindings` up to now: only those of the sessions bound,
    /// unbound, opened or ended since the last call are read again.
    pub(super) fn refresh_bindings(&mut self, owner: &mut Owner) {
        owner.take_rebound(&mut self.scratch);
        (self.rebound).extend(self.scratch.drain(..).map(|connection| connection.session));
        for session in self.rebound.drain(..) {
            note_end_visited(1);
            match owner.connection_of(session) {
                Some(generation) if self.ids.contains(&session) => {
                    self.bindings.insert(session, generation);
                }
                _ => {
                    self.bindings.remove(&session);
                }
            }
        }
        self.bindings_moved = false;
        #[cfg(test)]
        self.check_bindings(owner);
    }

    /// The bindings are those read from the core for every session (tests,
    /// at each refresh).
    #[cfg(test)]
    fn check_bindings(&self, owner: &Owner) {
        let mut attached = 0;
        for (session, generation) in owner.connections() {
            let held = self.ids.contains(&session);
            attached += usize::from(held);
            assert_eq!(
                self.bindings.get(&session),
                held.then_some(&generation),
                "the binding cached for session {}",
                session.get()
            );
        }
        assert_eq!(
            self.bindings.len(),
            attached,
            "a binding is cached for a session the owner has not attached"
        );
    }

    /// The session `session` of `client` detached, with the expiry its
    /// connection left it. `None` if it is not the one held.
    pub(super) fn detach(
        &mut self,
        client: &[u8],
        session: SessionId,
        expiry: SessionExpiry,
        detached: SessionDetachment,
    ) -> Option<&Session> {
        let held = self
            .by_client
            .get_mut(client)
            .filter(|held| held.id == session)?;
        self.unsettled -= usize::from(!settled(held));
        held.expiry = expiry;
        held.detached = Some(Box::new(detached));
        self.unsettled += usize::from(!settled(held));
        Some(held)
    }

    /// Whether every session is settled.
    #[inline]
    pub(super) fn all_settled(&self) -> bool {
        self.unsettled() == 0
    }

    /// The sessions not settled yet.
    pub(super) fn unsettled(&self) -> usize {
        #[cfg(test)]
        assert_eq!(
            self.unsettled,
            self.by_client
                .values()
                .filter(|held| !settled(held))
                .count(),
            "the unsettled sessions are counted where they change"
        );
        self.unsettled
    }
}
