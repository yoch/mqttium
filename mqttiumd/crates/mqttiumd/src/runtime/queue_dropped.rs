//! The messages that clients were not sent, written in the journal by count
//! and not one by one: those that the bound of a session's queue skipped, and
//! those in memory that a client lost though its connection goes on.
use super::{event_failure, wait_bound};
use crate::events::Events;
use crate::writer::Failure;
use mqttiumd_contract::flat_map::SegmentedMap;
use mqttiumd_contract::ids::SessionId;
use mqttiumd_core::owner::Owner;
use serde_json::json;
use std::time::{Duration, Instant};

/// The shortest time between two `session_queue_dropped` records of one
/// session.
pub(super) const QUEUE_DROPPED_INTERVAL: Duration = Duration::from_secs(10);

pub(super) struct QueueDroppedJournal {
    taken: Vec<(SessionId, u64)>,
    /// Per session: when its last record was written, and the skips since.
    pub(super) pending: SegmentedMap<SessionId, (Option<Instant>, u64)>,
    /// When the earliest pending count is due (`Self::due_recomputed`),
    /// written with `pending`: a bound of the coordinator's wait.
    pub(super) due: wait_bound::OwedInstant<{ wait_bound::DeadlineSource::QueueDropped as u8 }>,
}

impl QueueDroppedJournal {
    pub(super) fn new(sessions: usize) -> Self {
        Self {
            taken: Vec::new(),
            pending: SegmentedMap::with_limit(sessions),
            due: wait_bound::OwedInstant::NONE,
        }
    }

    /// The earliest instant a pending count may be written: the end of
    /// the interval of its session's last record.
    pub(super) fn due_recomputed(&self) -> Option<Instant> {
        self.pending
            .iter()
            .filter(|(_, (_, count))| *count > 0)
            .filter_map(|(_, (last, _))| last.and_then(|at| at.checked_add(QUEUE_DROPPED_INTERVAL)))
            .min()
    }

    /// Writes what is there to write, before the inputs of a turn.
    #[inline]
    pub(super) fn write_due(
        &mut self,
        owner: &mut Owner,
        events: &Events,
        max_queued_messages: u32,
    ) -> Result<(), Failure> {
        if owner.has_lines_lost() {
            write_lines_lost(owner, events)?;
        }
        if owner.has_queue_dropped() || !self.pending.is_empty() {
            self.write_skips(owner, events, max_queued_messages, false)?;
        }
        Ok(())
    }

    /// At an orderly stop: writes every count still pending, inside its
    /// interval too, so that no skip nor loss goes unreported.
    pub(super) fn flush(
        &mut self,
        owner: &mut Owner,
        events: &Events,
        max_queued_messages: u32,
    ) -> Result<(), Failure> {
        write_lines_lost(owner, events)?;
        self.write_skips(owner, events, max_queued_messages, true)
    }

    /// Writes the receivers the queue bound skipped: one
    /// `session_queue_dropped` record per session, at most one per
    /// `QUEUE_DROPPED_INTERVAL`, counting every skip since the last one.
    /// A count left pending is due at the end of its interval, a bound of
    /// the coordinator's wait (`due`). `all`: every pending count, due or not.
    fn write_skips(
        &mut self,
        owner: &mut Owner,
        events: &Events,
        max_queued_messages: u32,
        all: bool,
    ) -> Result<(), Failure> {
        owner.take_queue_dropped(&mut self.taken);
        for (session, count) in self.taken.drain(..) {
            let held = self.pending.get_or_insert_default(session);
            held.1 = held.1.saturating_add(count);
            events.count_dropped(count);
        }
        if self.pending.is_empty() {
            return Ok(());
        }
        let now = crate::mono::now();
        let mut due = Vec::new();
        for (session, (last, count)) in self.pending.iter_mut() {
            if *count > 0
                && (all || last.is_none_or(|at| now.duration_since(at) >= QUEUE_DROPPED_INTERVAL))
            {
                due.push((*session, *count));
                *last = Some(now);
                *count = 0;
            }
        }
        // A session quiet for an interval leaves the table.
        self.pending.retain(|_, (last, count)| {
            *count > 0 || last.is_some_and(|at| now.duration_since(at) < QUEUE_DROPPED_INTERVAL)
        });
        self.due.set(self.due_recomputed());
        // In the order of the sessions, whatever that of the table.
        due.sort_unstable();
        for (session, count) in due {
            events
                .emit_with("session_queue_dropped", || {
                    json!({
                        "session": session.get().to_string(),
                        "client_id": owner
                            .session_client(session)
                            .map(|c| String::from_utf8_lossy(c.as_slice()).into_owned())
                            .unwrap_or_default(),
                        "details": {
                            "dropped": count,
                            "max_queued_messages": max_queued_messages,
                        },
                    })
                })
                .map_err(event_failure)?;
        }
        Ok(())
    }
}

/// The messages in memory that a client was not sent, though its connection
/// goes on: one record for all those that it lost for a reason.
fn write_lines_lost(owner: &mut Owner, events: &Events) -> Result<(), Failure> {
    const KIND: &str = "delivery_discarded";
    for ((target, reason), messages) in owner.take_lines_lost() {
        if !events.records(KIND) {
            (0..messages).for_each(|_| events.tally(KIND));
            continue;
        }
        let fields = json!({
            "details": {
                "target": target.get().to_string(),
                "reason": reason.code(),
                "messages": messages.to_string(),
            },
        });
        events.emit(KIND, fields).map_err(event_failure)?;
    }
    Ok(())
}
