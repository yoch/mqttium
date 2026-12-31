//! The clocks that the coordinator reads, each once in a turn.
use super::*;

impl Runtime<'_> {
    #[inline]
    pub(super) fn elapsed_ns(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.started).as_nanos()).unwrap_or(u64::MAX)
    }

    pub(super) fn message_now(&mut self) -> Result<MessageTime, Failure> {
        let now = self
            .clock
            .now()
            .map_err(|error| Failure::plain(error.code()))?;
        if self.message_last_time.is_some_and(|last| now < last) {
            return Err(Failure::plain("message_clock_regressed"));
        }
        self.message_last_time = Some(now);
        Ok(now)
    }

    pub(super) fn session_now(&self) -> Result<u64, Failure> {
        self.clock
            .now()
            .map(|now| now.logical)
            .map_err(|e| Failure::plain(e.code()))
    }

    /// The clock reading of the pass in progress, or a fresh one outside a
    /// pass. A check that uses it is at most one pass late.
    #[inline]
    pub(super) fn clock_now(&self) -> Instant {
        self.pass_now.unwrap_or_else(crate::mono::now)
    }

    /// Reads the message clock into the owner before the first selection
    /// of a drain that has work, when anything can depend on it.
    pub(super) fn refresh_message_clock(&mut self) -> Result<(), Failure> {
        let needs_clock = cfg!(any(test, feature = "test-hooks"))
            || self.message_clock_needed
            || self.message_last_time.is_none()
            || self.owner.has_expiring_messages();
        if needs_clock || self.owner.will_discovery_owed() {
            let now = self.message_now()?;
            self.message_clock_needed = false;
            self.last_message_clock_sync = self.clock_now();
            let releases = self.owner.page_room_releases();
            // The message clock's step emits no effect (`Owner::plan`):
            // no reply room is set for it.
            if !matches!(
                self.owner.step(
                    Input::MessageClock { now },
                    TurnGrant {
                        work_limit: self.limits.turn_work,
                    }
                ),
                StepOutcome::Applied { .. }
            ) {
                return Err(Failure::plain("message_clock_not_applied"));
            }
            // An eviction frees rows or bytes of the payload cache,
            // whether or not it names a session it left work to: what
            // an input parked for them waits for.
            if self.owner.page_room_releases() != releases
                || (self.owner.last_step_may_unblock_work()
                    && self.owner.last_inline_ready_target().is_some())
            {
                self.releases.resource("clock eviction")?;
                self.offer_first_reader();
            }
            // An eviction names the sessions it left work to, read
            // before the next step replaces them.
            if self.owner.last_step_may_unblock_work()
                && let Some(first) = self.owner.last_inline_ready_target()
            {
                let extra = self.owner.last_inline_ready_extra().to_vec();
                self.rearm_ready_work(first, false);
                for target in extra {
                    self.rearm_ready_work(target, false);
                }
            }
        }
        Ok(())
    }
}
