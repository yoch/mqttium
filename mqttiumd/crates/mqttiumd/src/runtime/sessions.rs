//! The sessions the store holds, by Client Identifier, as the coordinator
//! last learned them, with the number of those a stop still waits for.
//!
//! A stop ends once every session is settled: detached with its deadline,
//! or with nothing the next start could not find by itself. It asks at
//! every turn, so the number of the others is kept where a session enters,
//! leaves or detaches, and no turn visits the sessions.
use crate::writer::Session;
use mqttiumd_contract::ids::SessionId;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::session::{SessionDetachment, SessionExpiry};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Sessions {
    by_client: BTreeMap<SharedBytes, Session>,
    /// Those not `settled`.
    unsettled: usize,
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

impl From<BTreeMap<SharedBytes, Session>> for Sessions {
    fn from(by_client: BTreeMap<SharedBytes, Session>) -> Self {
        let unsettled = by_client.values().filter(|held| !settled(held)).count();
        Self {
            by_client,
            unsettled,
        }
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
    pub(super) fn insert(&mut self, client: SharedBytes, session: Session) -> Option<Session> {
        self.unsettled += usize::from(!settled(&session));
        let replaced = self.by_client.insert(client, session);
        self.unsettled -= usize::from(replaced.as_ref().is_some_and(|held| !settled(held)));
        replaced
    }

    pub(super) fn remove(&mut self, client: &[u8]) -> Option<Session> {
        let removed = self.by_client.remove(client);
        self.unsettled -= usize::from(removed.as_ref().is_some_and(|held| !settled(held)));
        removed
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
