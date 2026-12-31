//! The sweep that removes from the store the messages whose expiry has
//! passed: one page at a time, asked of the writer until its answer is known.
//! Its state holds the page, so that no other can be asked meanwhile; the
//! coordinator reads the clocks, sends and writes in the journal.
use super::{Input, Runtime, event_failure, wait_bound};
use crate::writer::{ControlRequest, Failure, message_expiry_details};
use mqttiumd_contract::capacity::BoundedVec;
use mqttiumd_contract::message_expiry::{ExpiredDelivery, MessageTime};
use mqttiumd_store_api::{ExpiryCursor, MessageExpirySweep};
use serde_json::json;
use std::sync::{Arc, mpsc::TrySendError};
use std::time::{Duration, Instant};

/// How long after the last sweep the next is asked.
pub(super) const INTERVAL: Duration = Duration::from_millis(100);
pub(super) const PAGE_SIZE: u32 = 4;
/// How often a page whose answer is not known is asked again.
pub(super) const RETRIES: u8 = 3;

type DeferredUntil = wait_bound::OwedInstant<{ wait_bound::DeadlineSource::MessageExpiry as u8 }>;

/// A page: of the messages expired at this time, those after this cursor.
pub(super) type Header = (MessageTime, Option<ExpiryCursor>);

/// Where the sweep is. `unknown` counts the answers to a page that did not
/// say what the store did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Page {
    /// None before the next sweep, `INTERVAL` after the last.
    Rest,
    /// The next of the sweep, owed at once.
    Next(Header),
    /// With the writer.
    Asked { page: Header, unknown: u8 },
    /// To be asked again: at once if its answer is not known, from this
    /// instant if the store deferred it, with nothing written.
    Again {
        page: Header,
        unknown: u8,
        from: DeferredUntil,
    },
}

/// What the sweep has to do now.
enum Owed {
    Nothing,
    Page(Header),
    /// A new sweep.
    Sweep,
    /// Nothing more: this page was asked again too often.
    Exhausted(Header),
}

/// What a page removed, for the core; no page is asked before it has it.
pub(super) struct Removed {
    pub(super) deliveries: BoundedVec<ExpiredDelivery>,
    /// The core handed it back since the last productive pass.
    refused: bool,
}

impl Removed {
    pub(super) fn new(deliveries: BoundedVec<ExpiredDelivery>) -> Self {
        Self {
            deliveries,
            refused: false,
        }
    }
}

pub(super) struct MessageSweep {
    pub(super) page: Page,
    pub(super) removed: Option<Removed>,
    /// The writer's control lane refused the last page: the sweep waits for a
    /// place, which the lane signals, and bounds no wait meanwhile.
    pub(super) blocked: bool,
    /// The time of the last sweep, asked or skipped.
    pub(super) seen: Option<MessageTime>,
    /// When the last page was answered, or the last sweep skipped.
    pub(super) last: Instant,
}

impl MessageSweep {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            page: Page::Rest,
            removed: None,
            blocked: false,
            seen: None,
            last: now,
        }
    }

    fn owed(&self, now: Instant) -> Owed {
        if self.removed.is_some() {
            return Owed::Nothing;
        }
        match self.page {
            Page::Asked { .. } => Owed::Nothing,
            Page::Next(page) => Owed::Page(page),
            Page::Again {
                page,
                unknown,
                from,
            } => match from.get() {
                Some(at) if now < at => Owed::Nothing,
                None if unknown > RETRIES => Owed::Exhausted(page),
                _ => Owed::Page(page),
            },
            Page::Rest if now.saturating_duration_since(self.last) < INTERVAL => Owed::Nothing,
            Page::Rest => Owed::Sweep,
        }
    }

    /// Whether the sweep can go on at once, which no producer announces: the
    /// pass that finds it so is followed by another.
    #[inline]
    pub(super) fn goes_on(&self) -> bool {
        !self.blocked
            && self.removed.is_none()
            && match self.page {
                Page::Next(_) => true,
                Page::Again { from, .. } => from.get().is_none(),
                Page::Rest | Page::Asked { .. } => false,
            }
    }

    /// The instant it owes, and that of a new sweep, not owed if there is
    /// nothing to sweep (`Runtime::empty_sweep_skipped`).
    pub(super) fn due(&self, now: Instant) -> (Option<Instant>, Option<Instant>) {
        if self.blocked || self.removed.is_some() {
            return (None, None);
        }
        match self.page {
            Page::Asked { .. } => (None, None),
            Page::Next(_) => (Some(now), None),
            Page::Again { from, .. } => (Some(from.get().map_or(now, |at| at.max(now))), None),
            Page::Rest => (None, self.last.checked_add(INTERVAL)),
        }
    }

    /// The writer has `page`. If its answer was not known, how often so far.
    fn asked(&mut self, page: Header) -> Option<u8> {
        let (unknown, repeated) = match self.page {
            Page::Again { unknown, from, .. } => (unknown, from.get().is_none()),
            Page::Rest | Page::Next(_) | Page::Asked { .. } => (0, false),
        };
        self.seen = Some(page.0);
        self.page = Page::Asked { page, unknown };
        repeated.then_some(unknown)
    }

    /// The answers not known of `answered`, if the writer has it: it answers a
    /// page once, and any other answer is late or repeated, and says nothing.
    fn unknown_of(&self, answered: Header) -> Option<u8> {
        match self.page {
            Page::Asked { page, unknown } if page == answered => Some(unknown),
            _ => None,
        }
    }

    /// The page the writer has or had, not answered (tests).
    #[cfg(test)]
    pub(super) fn request(&self) -> Option<Header> {
        match self.page {
            Page::Asked { page, .. } | Page::Again { page, .. } => Some(page),
            Page::Rest | Page::Next(_) => None,
        }
    }

    /// Whether that page is to be asked again (tests).
    #[cfg(test)]
    pub(super) fn asks_again(&self) -> bool {
        matches!(self.page, Page::Again { .. })
    }

    /// The cursor of the next page, not asked yet (tests).
    #[cfg(test)]
    pub(super) fn cursor(&self) -> Option<ExpiryCursor> {
        match self.page {
            Page::Next((_, after)) => after,
            _ => None,
        }
    }

    /// Until when the store deferred the page (tests).
    #[cfg(test)]
    pub(super) fn deferred(&self) -> Option<Instant> {
        match self.page {
            Page::Again { from, .. } => from.get(),
            _ => None,
        }
    }

    pub(super) fn take_removed(&mut self) -> Option<Input> {
        let Removed { deliveries, .. } = self.removed.take()?;
        Some(Input::MessagesExpired { deliveries })
    }

    /// The core has no room for it now.
    pub(super) fn refused(&mut self, deliveries: BoundedVec<ExpiredDelivery>) {
        self.removed = Some(Removed {
            deliveries,
            refused: true,
        });
    }

    pub(super) fn forget_refusal(&mut self) {
        if let Some(removed) = &mut self.removed {
            removed.refused = false;
        }
    }

    pub(super) fn untried(&self) -> bool {
        self.removed
            .as_ref()
            .is_some_and(|removed| !removed.refused)
    }
}

impl Runtime<'_> {
    #[cfg(test)]
    pub(super) fn expire_messages(&mut self) -> Result<(), Failure> {
        self.expire_messages_at(crate::mono::now())
    }

    /// Asks the page that the sweep owes, if any. One that the lane refuses is
    /// owed still, and offered again by the next pass.
    pub(super) fn expire_messages_at(&mut self, now: Instant) -> Result<(), Failure> {
        if std::mem::take(&mut self.message_sweep.blocked) {
            self.scalars_moved();
        }
        let page = match self.message_sweep.owed(now) {
            Owed::Nothing => return Ok(()),
            Owed::Page(page) => page,
            Owed::Sweep => match self.new_sweep(now)? {
                Some(at) => (at, None),
                None => return Ok(()),
            },
            Owed::Exhausted((at, after)) => {
                self.events
                    .emit(
                        "message_expiry_retry_exhausted",
                        json!({"details":message_expiry_details(at, after)}),
                    )
                    .map_err(event_failure)?;
                return Err(Failure::plain("message_expiry_retry_exhausted"));
            }
        };
        let (at, after) = page;
        match self.writer.try_send_control(ControlRequest::MessageExpiry {
            now: at,
            after,
            limit: PAGE_SIZE,
        }) {
            Ok(()) => {
                // An accepted request is progress: the direct store's
                // answer waits in its local queue, unsignalled.
                self.progress = self.progress.wrapping_add(1);
                let attempt = self.message_sweep.asked(page);
                self.scalars_moved();
                if let Some(attempt) = attempt {
                    let mut details = message_expiry_details(at, after);
                    details["attempt"] = json!(attempt);
                    self.events
                        .emit("message_expiry_retry", json!({"details":details}))
                        .map_err(event_failure)?;
                }
            }
            Err(TrySendError::Full(_)) => {
                self.message_sweep.blocked = true;
                self.scalars_moved();
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err(Failure::plain("writer_control_disconnected"));
            }
        }
        Ok(())
    }

    /// The time of a new sweep; none if it is that of the last one, whose late
    /// answers would pass for answers to this one, or if nothing can expire.
    fn new_sweep(&mut self, now: Instant) -> Result<Option<MessageTime>, Failure> {
        let at = self.message_now()?;
        let repeated = self.message_sweep.seen == Some(at);
        if repeated
            || (super::skips_empty_message_expiry_sweeps()
                && !self.owner.has_expiring_messages()
                && self.writer.skip_empty_message_expiry_sweep())
        {
            self.message_sweep.last = now;
            self.message_sweep.seen = Some(at);
            self.scalars_moved();
            return Ok(None);
        }
        Ok(Some(at))
    }

    /// The writer does not know what the store did of this page.
    pub(super) fn sweep_unknown(&mut self, page: Header) -> Result<(), Failure> {
        let Some(unknown) = self.message_sweep.unknown_of(page) else {
            return self.sweep_answer_ignored(page, "stale_unknown");
        };
        // The page may have committed: sent again, it finds nothing, and
        // under a queue bound the copies it removed would stay counted. The
        // run stops; the next start's recovery counts what is queued.
        if self.owner.queue_bounded() {
            return Err(Failure::plain("message_expiry_result_unknown"));
        }
        self.message_sweep.page = Page::Again {
            page,
            unknown: unknown + 1,
            from: DeferredUntil::NONE,
        };
        self.scalars_moved();
        Ok(())
    }

    /// The store wrote nothing of this page: it is asked again after a pause,
    /// as often as the store defers it.
    pub(super) fn sweep_deferred(&mut self, page: Header) -> Result<(), Failure> {
        let Some(unknown) = self.message_sweep.unknown_of(page) else {
            return self.sweep_answer_ignored(page, "stale_deferred");
        };
        let judged = self.clock_now();
        self.message_sweep.page = Page::Again {
            page,
            unknown,
            from: DeferredUntil::deferred(judged, judged + super::MAINTENANCE_DEFERRED),
        };
        self.scalars_moved();
        Ok(())
    }

    pub(super) fn sweep_answered(
        &mut self,
        page: Header,
        result: Result<Arc<MessageExpirySweep>, Failure>,
    ) -> Result<(), Failure> {
        let Some(unknown) = self.message_sweep.unknown_of(page) else {
            return self.sweep_answer_ignored(page, "stale_known");
        };
        let sweep = result?;
        // The worker's cloneable reply may share its immutable result with
        // a duplicate. Copy only its bounded absolute removal knowledge.
        if sweep.removed.len() > mqttiumd_store_api::MESSAGE_EXPIRY_SWEEP_DELIVERIES {
            return Err(Failure::plain("message_expiry_reply_budget"));
        }
        let deliveries = BoundedVec::from_slice(sweep.removed.as_slice(), sweep.removed.len())
            .ok_or_else(|| Failure::plain("message_expiry_reply_budget"))?;
        let (at, after) = page;
        if unknown != 0 {
            let mut details = message_expiry_details(at, after);
            details["attempt"] = json!(unknown);
            details["removed"] = json!(deliveries.len());
            self.events
                .emit("message_expiry_retry_applied", json!({"details":details}))
                .map_err(event_failure)?;
        }
        let last = self.clock_now();
        self.message_sweep.last = last;
        self.message_sweep.page = match sweep.next {
            Some(next) => Page::Next((at, Some(next))),
            None => Page::Rest,
        };
        if !deliveries.is_empty() {
            self.message_sweep.removed = Some(Removed::new(deliveries));
        }
        self.scalars_moved();
        Ok(())
    }

    fn sweep_answer_ignored(&self, page: Header, code: &'static str) -> Result<(), Failure> {
        let mut details = message_expiry_details(page.0, page.1);
        details["code"] = json!(code);
        self.events
            .emit("message_expiry_result_ignored", json!({"details":details}))
            .map_err(event_failure)
    }
}
