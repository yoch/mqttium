//! The Wills due: their reads, one page after the other.
use super::*;

impl Runtime<'_> {
    /// The discovery of the Wills is one correlated read: while the owner
    /// awaits the page of a read, exactly that read is outstanding, queued
    /// in the box (`LoadWills`), in flight at the writer (`will_reads`) or
    /// returned (its `WillPage` in a lane or held by a test), until its page
    /// steps; while it awaits none, no read is queued or in flight (a page
    /// of no read the owner awaits is discarded at its step). Tests.
    #[cfg(test)]
    pub(super) fn check_will_discovery(&self, at: &str) {
        let read = self.owner.will_read();
        let reads: Vec<EffectId> = self
            .owner
            .outbox()
            .pending()
            .filter(|effect| matches!(effect.effect(), Effect::LoadWills { .. }))
            .map(mqttiumd_core::contract::effects::OwnedEffect::id)
            .chain(self.will_reads)
            .collect();
        let pages = self
            .inputs
            .all()
            .chain(self.control_inputs.iter())
            .chain(self.deferred_inputs.iter())
            .chain(self.test_controls.held_results.iter())
            .filter(
                |input| matches!(input, Input::WillPage { effect, .. } if Some(*effect) == read),
            )
            .count();
        match read {
            Some(read) => assert!(
                reads.iter().all(|id| *id == read) && reads.len() + pages == 1,
                "{at}: Will discovery of {read:?}: reads {reads:?} queued or in flight, {pages} pages returned"
            ),
            None => assert!(
                reads.is_empty(),
                "{at}: Will reads {reads:?} queued or in flight, none awaited"
            ),
        }
    }

    /// Whether the head of the line waits for an exchange. A client may keep one
    /// as long as it likes, and a Will takes none. The room of a content comes
    /// back with the answer of the store.
    pub(super) fn head_waits_for_a_client(&self) -> bool {
        (self.deferred_inputs.refusal())
            .is_some_and(|park| park.need.resource == Resource::ExchangeSlots)
    }

    /// The read of the Wills leaves the line, whose head waits for a client.
    #[cold]
    pub(super) fn will_read_goes_past(&mut self) {
        (self.deferred_inputs).drop_read_of_wills();
        self.control_inputs.push_back(Input::DiscoverWills);
    }

    /// The page of Wills that waits for the subscription changes, for a
    /// lifecycle operation which may move the routes, or for room, waits as
    /// a PUBLISH does, at the head: the next page is read only once this one
    /// is answered, so at most one passes each packet.
    pub(super) fn defer_will_page(&mut self, page: Input) {
        self.deferred_inputs.rest();
        self.deferred_inputs.refused(None);
        self.push_deferred_front(page);
    }

    /// A Will of `page` is planned, and more are behind it: they go on now,
    /// ahead of the line. One put off is told here, since the next one takes
    /// its place in the owner.
    #[cold]
    #[inline(never)]
    pub(super) fn will_page_goes_on(&mut self, page: Input) -> Result<(), Failure> {
        self.defer_will_page(page);
        self.deferred_inputs.retry();
        self.tell_will_deferred()
    }

    pub(super) fn tell_will_deferred(&mut self) -> Result<(), Failure> {
        let deferred = self.owner.will_status().deferred;
        if deferred != self.last_will_deferred {
            self.will_deferred_changed(deferred)?;
        }
        Ok(())
    }

    /// Asks for the read of the Wills: it stands in the line behind what
    /// waits already, but behind one subscription change at most: a client that
    /// returns would wait for as many commits as the changes before its Will
    /// have groups. It closes no group itself, only its page does. With nobody
    /// there, or if the first one waits for a client, it is the next control
    /// input.
    pub(super) fn ask_for_wills(&mut self) {
        let read = Input::DiscoverWills;
        if self.deferred_inputs.is_empty() || self.head_waits_for_a_client() {
            self.control_inputs.push_back(read);
            return;
        }
        let second = (self.deferred_inputs.iter().enumerate())
            .filter(|(_, input)| Self::is_subscription_change(input))
            .nth(1);
        let place = second.map_or(self.deferred_inputs.len(), |(place, _)| place);
        self.deferred_inputs.insert(place, read);
    }

    /// Whether the read of the Wills is asked for and has not gone.
    pub(super) fn will_read_asked(&self) -> bool {
        self.deferred_inputs.holds_read_of_wills()
            || (self.control_inputs.iter())
                .chain(self.inputs.all())
                .any(|input| matches!(input, Input::DiscoverWills))
    }

    /// Tells the owner the time once a Will that waits is due.
    pub(super) fn wills_come_due(&mut self) -> Result<(), Failure> {
        if let Some(at) = self.owner.next_will()
            && self.session_now()? >= at
        {
            self.message_clock_needed = true;
            self.refresh_message_clock()?;
        }
        Ok(())
    }
}
