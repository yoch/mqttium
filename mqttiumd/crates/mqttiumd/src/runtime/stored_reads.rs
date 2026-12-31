//! The reads of stored work, from the session that asks to the page that comes: a
//! permit for each, one after the other for want of room.
use super::*;
use mqttiumd_store_api::{ReadError, WorkPage};

pub(super) struct StoredReads {
    /// The session of each read that the writer has.
    pub(super) in_flight: ScopedSeqMap<EffectId, SessionId>,
    /// The page permit of each read (K = 0), by the effect of its `LoadWork`:
    /// taken before the core emitted the read, held while the read waits in the
    /// outbox, at the writer, and while its page is queued, returned at the
    /// page's disposition (`Runtime::dispose_page`).
    pub(super) permits: ScopedSeqMap<EffectId, crate::writer::ReplyPermit>,
    /// The sessions whose read the core selected while others waited, or without
    /// a page permit or room for the page: the first is offered its work again
    /// once it may read (`Runtime::offer_first_reader`).
    pub(super) line: ReadLine,
}

impl StoredReads {
    pub(super) fn new(scope: (RunEpoch, LogicalOwnerId), sessions: usize) -> Self {
        Self {
            in_flight: ScopedSeqMap::with_scope(scope, WRITER_INPUTS),
            permits: ScopedSeqMap::with_scope(scope, WRITER_INPUTS),
            line: ReadLine::new(sessions),
        }
    }
}

impl Runtime<'_> {
    /// The page permit of the read of stored work that the next step of
    /// `Input::WorkAvailable` may emit (K = 0): taken before the step, so
    /// that the read is charged from its planning on; none while
    /// `page_quota` permits are held.
    pub(super) fn take_page_permit(&self) -> Option<crate::writer::ReplyPermit> {
        use crate::writer::permits::Pool;
        let held = Pool::Page.total() - self.reply_pools.free(Pool::Page);
        if held >= page_quota(self.limits.in_flight) {
            return None;
        }
        self.reply_pools.take(Pool::Page, None)
    }

    /// A read of stored work is admitted before the core may emit it: the step
    /// takes the page permit first, or the core hands the notification back
    /// before any effect (`Owner::set_page_reads_admitted`).
    pub(super) fn page_read_admitted(
        &mut self,
        session: SessionId,
    ) -> Option<crate::writer::ReplyPermit> {
        let grant = if self
            .stored_reads
            .line
            .may_read(session, || self.owner.connection_of(session))
        {
            self.take_page_permit()
        } else {
            None
        };
        self.owner.set_page_reads_admitted(grant.is_some());
        grant
    }

    /// The read that the step emitted holds the permit taken for it.
    pub(super) fn page_read_began(
        &mut self,
        session: SessionId,
        grant: Option<crate::writer::ReplyPermit>,
    ) {
        if let Some(grant) = grant
            && let Some(read) = self.owner.last_page_read()
        {
            self.stored_reads.permits.insert(read, grant);
            self.stored_reads
                .line
                .begin(session, self.owner.connection_of(session), read);
            self.owner.set_page_reads_wait(false);
        }
        #[cfg(test)]
        self.check_page_permits("page planning");
    }

    /// A read that must wait: its session waits in the line, the notification
    /// handed back whole (nothing was published).
    pub(super) fn page_read_refused(
        &mut self,
        session: SessionId,
        need: mqttiumd_contract::capacity::CapacityNeed,
    ) -> Result<(), Failure> {
        let connection = self.owner.connection_of(session);
        self.stored_reads.line.wait(session, connection);
        if need.resource == Resource::PayloadBytes {
            // The bytes of messages that cannot be sent now, durable in
            // the store, give way, for this read and for every input
            // that waits for them.
            if self.owner.evict_unsendable_payloads(need.amount) > 0 {
                self.releases.resource("payload eviction")?;
                self.queue_work_front(session);
            } else {
                self.stored_reads.line.refused(connection, need.amount);
                self.room.read_refused();
            }
            self.owner
                .set_page_reads_wait(self.stored_reads.line.waits_for_room());
        }
        Ok(())
    }

    /// The answer of a read: its page goes to the core, but for a session that
    /// ended meanwhile.
    pub(super) fn work_page(
        &mut self,
        effect: EffectId,
        session: SessionId,
        result: Result<WorkPage, ReadError>,
    ) -> Result<(), Failure> {
        let removed = self.stored_reads.in_flight.remove(&effect);
        if removed != Some(session) {
            return Err(Failure::plain("uncorrelated_work_page"));
        }
        // The page holds the permit its read took.
        if let Some(permit) = self.stored_reads.permits.get_mut(&effect) {
            permit.advance(crate::writer::permits::Stage::Input);
        }
        let page = result.map_err(|e| Failure::read(e, ReadPhase::Work))?;
        self.session_cardinality_dirty = true;
        if !self.sessions.holds(session) {
            self.dispose_page(effect);
            self.counted()
                .emit(
                    "work_page_ignored",
                    json!({
                        "details": {
                            "session": session.get().to_string(),
                            "effect": effect_text(effect),
                            "code": "retired_session",
                        },
                    }),
                )
                .map_err(event_failure)?;
            return Ok(());
        }
        #[cfg(feature = "test-hooks")]
        for item in page.items.as_slice() {
            if self.held_for_hooks.work_cache.len() >= self.limits.capacities().delivery_rows()
                && !self.held_for_hooks.work_cache.contains_key(&item.delivery)
            {
                return Err(Failure::plain("work_cache_budget"));
            }
            self.held_for_hooks
                .work_cache
                .insert(item.delivery, item.clone());
        }
        self.queue(Input::WorkPage {
            effect,
            session,
            items: page.items,
            next: page.next,
            left_out: page.left_out,
            frontier: page.frontier,
            read_rev: page.read_rev,
        })
    }

    /// The page of `effect` is disposed of (applied, discarded as stale or
    /// ignored for a retired session): its permit returns, and the session
    /// that waits first is offered its work again.
    pub(super) fn dispose_page(&mut self, effect: EffectId) {
        self.owner.page_gone(effect);
        if self.stored_reads.permits.remove(&effect).is_some() {
            self.offer_first_reader();
        }
        #[cfg(test)]
        self.check_page_permits("page disposition");
    }

    /// Offers its work again to the session that waits first to read, if a
    /// permit is free and room came back since it found none.
    pub(super) fn offer_first_reader(&mut self) {
        use crate::writer::permits::Pool;
        if self.stored_reads.line.is_empty() {
            return;
        }
        let held = Pool::Page.total() - self.reply_pools.free(Pool::Page);
        if held < page_quota(self.limits.in_flight)
            && let Some(session) = self.stored_reads.line.to_offer(
                |first| self.owner.connection_of(first),
                |bytes| self.owner.has_page_room(bytes),
            )
        {
            self.queue_work(session);
        }
    }

    /// `session` was offered its work, and the step did other work or none.
    /// It stays in the line of the reads while it has work: that may be the
    /// read it waits for.
    #[cold]
    pub(super) fn reader_stepped(&mut self, session: SessionId) {
        if !self.stored_reads.line.is_first(session) {
            return;
        }
        if self.owner.has_ready_work(session) {
            self.queue_work(session);
        } else {
            self.stored_reads.line.leave(session);
            self.owner
                .set_page_reads_wait(self.stored_reads.line.waits_for_room());
        }
    }

    /// The conservation of the page permits (K = 0), checked at each
    /// transition of a read of stored work (planning, dispatch, receipt,
    /// park, disposition) and with the other pools: the permits free and
    /// held make the pool's total; the coordinator lists each one held
    /// (`page_permits`), no more than `page_quota` of them unless a test
    /// lowered the limit meanwhile; a permit before its page names one
    /// read, in the core's outbox or at the writer; a permit at its page
    /// names one page, queued or parked; and every such read and page
    /// holds one. Tests.
    #[cfg(test)]
    pub(super) fn check_page_permits(&self, at: &str) {
        use crate::writer::permits::{Pool, Stage};
        let (free, [requests, replies, inputs]) = self.reply_pools.counts(Pool::Page);
        assert_eq!(
            free + requests + replies + inputs,
            Pool::Page.total(),
            "{at}: page permits: {free} free, {requests} before their page, {replies} in answers, {inputs} at their page"
        );
        assert_eq!(
            requests + replies + inputs,
            self.stored_reads.permits.len(),
            "{at}: page permits held {}, listed {}",
            requests + replies + inputs,
            self.stored_reads.permits.len()
        );
        let outbox: Vec<EffectId> = self
            .owner
            .outbox()
            .pending()
            .filter(|effect| matches!(effect.effect(), Effect::LoadWork { .. }))
            .map(mqttiumd_core::contract::effects::OwnedEffect::id)
            .collect();
        #[cfg(feature = "test-hooks")]
        let held: Vec<EffectId> = self
            .held_for_hooks
            .deferred_work
            .iter()
            .filter_map(|response| match response {
                Response::Work { effect, .. } => Some(*effect),
                _ => None,
            })
            .collect();
        #[cfg(not(feature = "test-hooks"))]
        let held: Vec<EffectId> = Vec::new();
        let pages: Vec<EffectId> = self
            .inputs
            .all()
            .chain(self.deferred_inputs.iter())
            .chain(self.test_controls.held_results.iter())
            .filter_map(|input| match input {
                Input::WorkPage { effect, .. } => Some(*effect),
                _ => None,
            })
            .collect();
        for (effect, permit) in self.stored_reads.permits.iter() {
            // A page a test holds back is still correlated with its read.
            let reads = outbox.iter().filter(|id| **id == effect).count()
                + usize::from(
                    self.stored_reads.in_flight.contains_key(&effect) || held.contains(&effect),
                );
            let queued = pages.iter().filter(|id| **id == effect).count();
            match permit.stage() {
                Some(Stage::Request) => assert!(
                    reads == 1 && queued == 0,
                    "{at}: the permit of the read {effect:?} names {reads} reads and {queued} pages"
                ),
                Some(Stage::Input) => assert!(
                    reads == 0 && queued == 1,
                    "{at}: the permit of the page {effect:?} names {reads} reads and {queued} pages"
                ),
                stage => panic!("{at}: the page permit of {effect:?} at {stage:?}"),
            }
        }
        for effect in outbox
            .iter()
            .copied()
            .chain(self.stored_reads.in_flight.keys())
            .chain(held.iter().copied())
            .chain(pages.iter().copied())
        {
            assert!(
                self.stored_reads.permits.contains_key(&effect),
                "{at}: the read or page {effect:?} holds no page permit"
            );
        }
    }
}
