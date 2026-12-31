//! The anchor of the session clock: what the store holds of it, from which the
//! next start tells how long the broker was away, and when it is written again.
use super::{MAINTENANCE_DEFERRED, Runtime, event_failure, hex_domain, peer_deadlines, wait_bound};
use crate::session_time::same_civil;
use crate::writer::{ControlRequest, Failure};
use mqttiumd_store_api::{SessionClockAnchor, SessionClockReading};
use serde_json::json;
use std::sync::mpsc::TrySendError;
use std::time::{Duration, Instant};

/// The age of the last anchor written at which the next is asked, while it is
/// used (`Runtime::anchor_is_used`, `>=`).
const PERIOD: Duration = Duration::from_secs(30);
/// The age past which one not yet written is reported late (`>`, strict).
const LATE: Duration = Duration::from_secs(31);

type DeferredUntil = wait_bound::OwedInstant<{ wait_bound::DeadlineSource::SessionExpiry as u8 }>;

/// Where the next write of the anchor is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Write {
    None,
    /// With the writer.
    Asked(SessionClockReading),
    /// The store deferred it: asked again from this instant.
    Deferred(DeferredUntil),
}

pub(super) struct ClockAnchor {
    /// What the store holds.
    pub(super) stored: SessionClockAnchor,
    pub(super) write: Write,
    /// The writer's control lane refused the write that the last pass offered:
    /// it waits for a place, which the lane signals, not for an instant.
    pub(super) refused: bool,
    /// When the last was written.
    pub(super) written: Instant,
    /// Whether it was used at the last pass.
    pub(super) used: bool,
    /// Whether the next was reported late.
    pub(super) late: bool,
}

impl ClockAnchor {
    pub(super) fn new(stored: SessionClockAnchor, now: Instant) -> Self {
        Self {
            stored,
            write: Write::None,
            refused: false,
            written: now,
            used: false,
            late: false,
        }
    }

    pub(super) fn asked(&self) -> bool {
        matches!(self.write, Write::Asked(_))
    }

    /// Until when the store deferred the write.
    pub(super) fn deferred(&self) -> Option<Instant> {
        match self.write {
            Write::Deferred(until) => until.get(),
            Write::None | Write::Asked(_) => None,
        }
    }

    pub(super) fn forget_deferral(&mut self) {
        if let Write::Deferred(_) = self.write {
            self.write = Write::None;
        }
    }

    /// While the anchor is used: when its next write is owed, unless it is asked
    /// or waits for room, or when it is late, one nanosecond after `LATE`, until
    /// that is recorded.
    fn due(&self) -> Option<Instant> {
        let write = match self.write {
            Write::Asked(_) => None,
            _ if self.refused => None,
            _ => peer_deadlines::fire_instant(self.written, PERIOD, false)
                .map(|at| self.deferred().map_or(at, |until| at.max(until))),
        };
        let late = (!self.late)
            .then(|| peer_deadlines::fire_instant(self.written, LATE, true))
            .flatten();
        write.into_iter().chain(late).min()
    }

    /// The writer answers this write, and no other.
    fn answered(
        &mut self,
        expected: SessionClockAnchor,
        reading: SessionClockReading,
    ) -> Result<(), Failure> {
        if self.write != Write::Asked(reading) || expected != self.stored {
            return Err(Failure::plain("clock_checkpoint_correlation"));
        }
        self.write = Write::None;
        Ok(())
    }
}

impl Runtime<'_> {
    pub(super) fn emit_session_clock_anchor(&self) -> Result<(), Failure> {
        let SessionClockAnchor { reading, logical } = self.anchor.stored;
        self.events
            .emit(
                "session_clock_anchor",
                json!({"details":{
                    "domain":hex_domain(reading.domain),"tick":reading.tick.to_string(),
                    "civil":reading.civil.to_string(),
                    "logical":logical.to_string(),
                    "origin_status":self.clock.host().origin_status()
                }}),
            )
            .map_err(event_failure)
    }

    /// Whether the store holds an instant that a later run judges: the
    /// deadline of a detached session, a Will that waits, or a message that can
    /// expire. The anchor is then written every 30 s.
    pub(super) fn anchor_is_used(&self) -> bool {
        !self.session_deadlines.timers().is_empty()
            || self.owner.next_will().is_some()
            || !self.writer.skip_empty_message_expiry_sweep()
    }

    /// When `keep_anchor` has work.
    pub(super) fn anchor_due(&self) -> Option<Instant> {
        self.anchor_is_used().then(|| self.anchor.due()).flatten()
    }

    /// Writes the anchor again while it is used and once it is old enough, and
    /// reports the write that is late.
    pub(super) fn keep_anchor(&mut self) -> Result<(), Failure> {
        self.anchor.refused = false;
        let used = self.anchor_is_used();
        if used
            && !self.anchor.used
            && let Some(due) = self.clock_now().checked_sub(PERIOD)
        {
            // One that nothing used is not late: it is due now.
            self.anchor.written = self.anchor.written.max(due);
        }
        self.anchor.used = used;
        if !used || self.anchor_age() < PERIOD {
            return Ok(());
        }
        let deferred = self.anchor.deferred();
        if !self.anchor.asked() && deferred.is_none_or(|until| self.clock_now() >= until) {
            let reading = self.read_clocks()?;
            self.write_anchor(reading)?;
        }
        if self.anchor_age() > LATE && !self.anchor.late {
            self.anchor.late = true;
            self.events
                .emit(
                    "session_clock_degraded",
                    json!({
                        "details": {
                            "code": "checkpoint_late",
                            "age_ms": crate::mono::since(self.anchor.written).as_millis().to_string(),
                        },
                    }),
                )
                .map_err(event_failure)?;
        }
        Ok(())
    }

    fn anchor_age(&self) -> Duration {
        self.clock_now()
            .saturating_duration_since(self.anchor.written)
    }

    /// The clocks of the host now, as the next anchor records them.
    fn read_clocks(&mut self) -> Result<SessionClockReading, Failure> {
        self.civil
            .record(self.clock.host())
            .map_err(|e| Failure::plain(e.code()))
    }

    /// Asks the store for an anchor at `reading`, or waits for room in the lane.
    fn write_anchor(&mut self, reading: SessionClockReading) -> Result<(), Failure> {
        match self
            .writer
            .try_send_control(ControlRequest::ClockCheckpoint {
                expected: self.anchor.stored,
                reading,
            }) {
            Ok(()) => {
                self.progress = self.progress.wrapping_add(1);
                self.anchor.write = Write::Asked(reading);
            }
            Err(TrySendError::Full(_)) => self.anchor.refused = true,
            Err(TrySendError::Disconnected(_)) => {
                return Err(Failure::plain("writer_control_disconnected"));
            }
        }
        Ok(())
    }

    /// The last anchor of a stop whose sessions have all ended, if the civil
    /// clock no longer says what the one before it does: set since then, it
    /// would else not count this stop, or count its own correction. `false`:
    /// there is none to write, or the store deferred it, which is not tried
    /// again.
    pub(super) fn anchor_the_stop(&mut self) -> Result<bool, Failure> {
        if self.anchor.deferred().is_some() {
            return Ok(false);
        }
        let reading = self.read_clocks()?;
        let moved = !same_civil(self.anchor.stored.reading, reading);
        if moved {
            self.write_anchor(reading)?;
        }
        Ok(moved)
    }

    /// Nothing was written: asked again after a pause.
    pub(super) fn anchor_deferred(
        &mut self,
        expected: SessionClockAnchor,
        reading: SessionClockReading,
    ) -> Result<(), Failure> {
        self.anchor.answered(expected, reading)?;
        let judged = self.clock_now();
        self.anchor.write = Write::Deferred(DeferredUntil::deferred(
            judged,
            judged + MAINTENANCE_DEFERRED,
        ));
        self.scalars_moved();
        Ok(())
    }

    pub(super) fn anchor_written(
        &mut self,
        expected: SessionClockAnchor,
        reading: SessionClockReading,
        result: Result<SessionClockAnchor, Failure>,
    ) -> Result<(), Failure> {
        self.anchor.answered(expected, reading)?;
        let stored = result?;
        self.anchor.stored = stored;
        // A command may have moved the anchor past this reading, with the civil
        // time of the anchor before: asked again then.
        if stored.reading.ticks_since(reading).is_some() && same_civil(stored.reading, reading) {
            self.anchor.written = self.clock_now();
            self.anchor.late = false;
        }
        self.events
            .emit(
                "session_clock_checkpoint",
                json!({
                    "details": {
                        "logical": stored.logical.to_string(),
                        "tick": stored.reading.tick.to_string(),
                    },
                }),
            )
            .map_err(event_failure)
    }
}
