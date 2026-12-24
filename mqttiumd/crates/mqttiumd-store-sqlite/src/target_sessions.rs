//! The sessions of a message, checked in the order of its targets.
//!
//! One statement for each session is most of the time of a message to many
//! when their revisions are not in the cache, which any session that opens
//! or ends empties. Here a statement reads up to [`ROWS`] sessions, and only
//! vouches for those that may receive the message: every other answer stays
//! that of [`active_session_cached`].

use mqttiumd_contract::admission::Targets;
use mqttiumd_contract::command::Target;

use super::*;

/// Reads the sessions between two, after the columns of [`SESSION`] their
/// own number.
pub(crate) const SESSIONS: &str = "SELECT revision, state, expiry, opened_by, detached_by, deadline, id \
     FROM sessions WHERE id BETWEEN ?1 AND ?2 ORDER BY id";

/// The sessions one statement reads at most.
const ROWS: usize = 256;
/// Fewer targets than this are read one by one.
const FEW: usize = 16;
/// A row of [`SESSIONS`] costs less than a quarter of a statement: a reading
/// is worth its time while at least one session of this many is a target.
const SPARSE: usize = 4;

/// The sessions read ahead of the targets of one admission.
pub(crate) struct TargetSessions {
    /// The active ones of the last reading, by ascending number.
    read: Vec<(SessionId, Revision)>,
    /// How many of them the targets have passed.
    passed: usize,
    /// How many of them were targets, for how many rows read.
    met: usize,
    rows: usize,
    /// The targets still to read one by one, after a reading that met few.
    alone: usize,
}

impl TargetSessions {
    pub(crate) fn new() -> Self {
        Self {
            read: Vec::new(),
            passed: 0,
            met: 0,
            rows: 0,
            alone: 0,
        }
    }

    /// [`active_session_cached`] for `target`, the one at `index` of
    /// `targets`.
    pub(crate) fn check(
        &mut self,
        conn: &Connection,
        caches: &mut StoreCaches,
        delta: &TxDelta,
        targets: Targets<'_>,
        (index, target): (usize, &Target),
    ) -> Guard<()> {
        let (session, revision) = (target.session, target.session_revision);
        if targets.len() < FEW {
            return active_session_cached(conn, caches, delta, session, revision);
        }
        let cached = match caches.active_sessions.get(&session) {
            Some(&(cached, _)) if !delta.sessions_invalidated => Some(cached),
            _ => None,
        };
        if cached == Some(revision) {
            return Ok(());
        }
        if cached.is_none() && self.revision(conn, targets, (index, target))? == Some(revision) {
            if !delta.sessions_invalidated {
                caches.active_sessions.insert(session, (revision, None));
            }
            return Ok(());
        }
        active_session_cached(conn, caches, delta, session, revision)
    }

    /// The revision of the session of `target`, if a reading found it
    /// active.
    fn revision(
        &mut self,
        conn: &Connection,
        targets: Targets<'_>,
        (index, target): (usize, &Target),
    ) -> Result<Option<Revision>, Fault> {
        let found = self.pass(target.session);
        if found.is_some() || self.passed < self.read.len() {
            return Ok(found);
        }
        if self.alone > 0 {
            self.alone -= 1;
            return Ok(None);
        }
        if self.met * SPARSE < self.rows {
            (self.rows, self.alone) = (0, ROWS - 1);
            return Ok(None);
        }
        let left = (targets.len() - index).min(ROWS);
        if left < FEW {
            return Ok(None);
        }
        let publication = target.delivery.publication;
        let Some((last, _)) = targets.get(publication, index + left - 1) else {
            return Ok(None);
        };
        self.read(conn, target.session, last.session, ROWS.min(left * SPARSE))?;
        Ok(self.pass(target.session))
    }

    /// Goes past the sessions before `session`, then it.
    fn pass(&mut self, session: SessionId) -> Option<Revision> {
        while let Some(&(read, revision)) = self.read.get(self.passed) {
            if read > session {
                break;
            }
            self.passed += 1;
            if read == session {
                self.met += 1;
                return Some(revision);
            }
        }
        None
    }

    /// Reads up to `most` sessions from `first` to `last`. One that is not
    /// active, or that is damaged, is left out: if it is a target, its own
    /// reading says what is wrong. A page of the file that cannot be read
    /// stops the message, even with no target in it: a store that has one
    /// must not go on as if nothing had happened.
    fn read(
        &mut self,
        conn: &Connection,
        first: SessionId,
        last: SessionId,
        most: usize,
    ) -> Result<(), Fault> {
        self.read.clear();
        (self.passed, self.met, self.rows) = (0, 0, 0);
        let mut statement = conn.prepare_cached(SESSIONS)?;
        let mut rows = statement.query([first.to_be_bytes(), last.to_be_bytes()])?;
        while self.rows < most
            && let Some(row) = rows.next()?
        {
            self.rows += 1;
            if let Ok((revision, SessionState::Active)) = stored_session(row)
                && let Ok(id) = reader::borrow_blob(row, 6, 8)
                && let Ok(session) = SessionId::from_be_slice(id)
            {
                self.read.push((session, revision));
            }
        }
        // A reading that found nothing met few too.
        self.rows = self.rows.max(1);
        Ok(())
    }
}
