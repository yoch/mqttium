//! Bounded producer confirmations. Business objects do not retain receipts.
use super::*;
use crate::contract::receipts::{
    MAX_COLLECTION_ROWS, RECEIPT_COLLECTION_TRIGGER, RECEIPT_WILL_BYTES, RECEIPT_WINDOW,
    ReceiptClass, ReceiptClosure, ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use alloc::collections::VecDeque;

/// Targeted reception mutant: closing a live unknown hole is never permitted.
const MUTANT_CONFIRM_UNKNOWN: bool = false;

/// Resume at a known consumed prefix. A missing entry also ends the scan.
#[inline]
pub fn prefix(mut cursor: usize, at: impl Fn(usize) -> Option<bool>) -> usize {
    while at(cursor) == Some(true) {
        cursor += 1;
    }
    cursor
}

/// Select a whole prefix and copy its last closure, including the payload
/// and publication frontiers. Registration and sweeps may send an empty one.
#[inline]
pub fn collection(
    registered: bool,
    sweep: bool,
    pressured: bool,
    len: usize,
    consumed: usize,
    acknowledged: ReceiptClosure,
    at: impl FnOnce(usize) -> ReceiptClosure,
) -> Option<ReceiptCollection> {
    let consumed = if MUTANT_CONFIRM_UNKNOWN {
        len
    } else {
        consumed
    };
    let consumed = consumed.min(usize::from(MAX_COLLECTION_ROWS));
    if registered && !sweep && consumed < RECEIPT_COLLECTION_TRIGGER && !(pressured && consumed > 0)
    {
        return None;
    }
    let closure = consumed.checked_sub(1).map_or(acknowledged, at);
    Some(ReceiptCollection {
        closure,
        limit: MAX_COLLECTION_ROWS,
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Entry {
    boundary: ReceiptClosure,
    consumed: bool,
    /// Which kind of command took it.
    class: ReceiptClass,
    /// What its command counts for (`Recipe::receipt_most`).
    bytes: u32,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Flight {
    collection: ReceiptCollection,
    answers: Answers,
    effect: EffectId,
    deadline: DeadlineToken,
}

#[derive(Debug)]
pub(super) struct State {
    pub(super) enabled: bool,
    registered: bool,
    acknowledged: ReceiptClosure,
    entries: VecDeque<Entry>,
    /// The entries in front of the first unconsumed one.
    consumed: usize,
    unconsumed: usize,
    /// The entries that session opens took, and other new work.
    opens: usize,
    business: usize,
    /// The bytes of the entries of each class.
    bytes: [usize; ReceiptClass::ALL.len()],
    pending: Option<Flight>,
    sweep: bool,
    /// The pass over the Wills waits for a receipt, or goes on with the Will
    /// that waited: the other continuations, which never stop, leave it the
    /// last one.
    pub(super) will_waits: bool,
}

#[derive(Debug)]
pub(super) enum Change {
    Submit { flight: Flight, activate: bool },
    Confirm { closure: ReceiptClosure, more: bool },
}

impl State {
    pub(super) fn new(origin: ReceiptOrigin) -> Result<Self, AllocationFailed> {
        let mut entries = VecDeque::new();
        entries
            .try_reserve_exact(RECEIPT_WINDOW)
            .map_err(|_| AllocationFailed)?;
        Ok(Self {
            enabled: false,
            registered: false,
            acknowledged: ReceiptClosure::empty(origin),
            entries,
            consumed: 0,
            unconsumed: 0,
            opens: 0,
            business: 0,
            bytes: [0; ReceiptClass::ALL.len()],
            pending: None,
            sweep: false,
            will_waits: false,
        })
    }

    pub(super) fn control_available(&self) -> bool {
        self.free(ReceiptClass::Control) > 0
    }

    /// Whether the publication of a Will finds a receipt: the one
    /// continuation as long as its topic and its targets, it waits for the
    /// bytes too.
    pub(super) fn will_available(&self) -> bool {
        self.room(ReceiptClass::Control) > 0
            && self.bytes[ReceiptClass::Control as usize] < RECEIPT_WILL_BYTES
    }

    /// The receipts that commands of `class` can still take, `usize::MAX`
    /// without receipts: the one bound of `check`, which refuses the
    /// command that finds none, and of the lifecycle choice, which offers
    /// none (`Owner::lifecycle_room`). The publication of a Will finds one
    /// more while it waits for one (`will_available`).
    pub(super) fn free(&self, class: ReceiptClass) -> usize {
        let kept = self.will_waits && class == ReceiptClass::Control;
        self.room(class).saturating_sub(usize::from(kept))
    }

    fn room(&self, class: ReceiptClass) -> usize {
        if !self.enabled {
            return usize::MAX;
        }
        if !self.registered {
            return 0;
        }
        let free = class.free(self.entries.len(), self.opens, self.business);
        class.within(free, self.bytes[class as usize])
    }

    fn check(&self, class: ReceiptClass) -> Result<(), Stop> {
        if self.free(class) == 0 {
            return Err(Stop::Need(CapacityNeed {
                resource: Resource::ReceiptSlots,
                amount: 1,
                wake: WakeCondition::ResultDelivered,
            }));
        }
        Ok(())
    }

    fn next_collection(&self) -> Option<ReceiptCollection> {
        let pressured =
            !self.will_available() || ReceiptClass::ALL.iter().any(|class| self.free(*class) == 0);
        collection(
            self.registered,
            self.sweep,
            pressured,
            self.entries.len(),
            self.consumed,
            self.acknowledged,
            |last| self.entries[last].boundary,
        )
    }

    /// Whether a maintenance would start a collection.
    fn collects(&self) -> bool {
        self.enabled && self.pending.is_none() && self.next_collection().is_some()
    }

    pub(super) fn apply_issued(&mut self, entry: Option<Entry>) -> Result<(), CoreFault> {
        if let Some(entry) = entry {
            if self.entries.len() >= RECEIPT_WINDOW {
                return Err(CoreFault::ReservationOverrun);
            }
            if !entry.consumed {
                self.unconsumed += 1;
            }
            self.opens += usize::from(entry.class == ReceiptClass::Open);
            self.business += usize::from(entry.class == ReceiptClass::Business);
            self.bytes[entry.class as usize] += entry.bytes as usize;
            self.entries.push_back(entry);
            self.count_consumed();
        }
        Ok(())
    }

    fn count_consumed(&mut self) {
        self.consumed = prefix(self.consumed, |index| {
            self.entries.get(index).map(|e| e.consumed)
        });
    }

    pub(super) fn consume(&mut self, operation: Option<OperationId>) -> Result<(), CoreFault> {
        if !self.enabled {
            return Ok(());
        }
        if let Some(operation) = operation {
            let origin = ReceiptOrigin::of(operation);
            let seq = operation.sequence();
            // Sequences are issued strictly monotonically; probe direct offset
            // first and fall back to binary search in O(log N).
            let index = self
                .entries
                .front()
                .and_then(|first| {
                    let offset = seq.get().checked_sub(first.boundary.through.get())?;
                    let idx = usize::try_from(offset).ok()?;
                    let candidate = self.entries.get(idx)?;
                    (candidate.boundary.through == seq && candidate.boundary.origin == origin)
                        .then_some(idx)
                })
                .or_else(|| {
                    let idx = self
                        .entries
                        .partition_point(|entry| entry.boundary.through < seq);
                    let candidate = self.entries.get(idx)?;
                    (candidate.boundary.through == seq && candidate.boundary.origin == origin)
                        .then_some(idx)
                })
                .ok_or(CoreFault::ImpossibleInput)?;
            let entry = &mut self.entries[index];
            if !entry.consumed {
                entry.consumed = true;
                self.unconsumed = self.unconsumed.saturating_sub(1);
            }
            self.count_consumed();
        }
        Ok(())
    }

    pub(super) fn apply(&mut self, change: Change) -> Result<(), CoreFault> {
        match change {
            Change::Submit { flight, activate } => {
                self.enabled |= activate;
                self.pending = Some(flight);
            }
            Change::Confirm { closure, more } => {
                while let Some(front) = self.entries.front() {
                    if front.boundary.through > closure.through {
                        break;
                    }
                    if !front.consumed {
                        self.unconsumed = self.unconsumed.saturating_sub(1);
                    }
                    self.opens -= usize::from(front.class == ReceiptClass::Open);
                    self.business -= usize::from(front.class == ReceiptClass::Business);
                    self.bytes[front.class as usize] -= front.bytes as usize;
                    let _ = self.entries.pop_front();
                    self.consumed = self.consumed.saturating_sub(1);
                }
                self.count_consumed();
                self.acknowledged = closure;
                self.registered = true;
                self.pending = None;
                self.sweep = more;
            }
        }
        Ok(())
    }

    pub(super) fn work(&self, input: &Input) -> u64 {
        if !self.enabled {
            return 0;
        }
        match input {
            Input::StoreResult { .. } => 16,
            Input::MaintainReceipts | Input::ReceiptsCollected { .. } => {
                u64::from(MAX_COLLECTION_ROWS)
            }
            _ => 0,
        }
    }

    pub(super) fn retired(&self, operation: OperationId) -> bool {
        self.registered
            && ReceiptOrigin::of(operation) == self.acknowledged.origin
            && operation.sequence() <= self.acknowledged.through
    }

    pub(super) fn priority(&self) -> Option<(EffectId, DeadlineToken)> {
        self.pending
            .as_ref()
            .map(|flight| (flight.effect, flight.deadline))
    }

    pub(super) fn maintenance_input(&self, input: &Input) -> bool {
        matches!(
            input,
            Input::MaintainReceipts | Input::ReceiptsCollected { .. }
        ) || matches!(input,Input::Deadline {token,..} if self.pending.as_ref().is_some_and(|f|f.deadline==*token))
    }
}

impl Owner {
    /// Applies a change of the receipt window. A confirmed collection
    /// returns receipt slots, of the window and of the store: a Will that
    /// waits for them owes a read (record 0071).
    pub(super) fn apply_receipts(&mut self, change: Change) -> Result<(), CoreFault> {
        let confirmed = matches!(change, Change::Confirm { .. });
        let was_full = self.receipts.free(ReceiptClass::Business) == 0;
        self.receipts.apply(change)?;
        if confirmed {
            self.will_receipts_released();
            if was_full {
                self.wake_replays();
            }
        }
        Ok(())
    }

    /// Whether the control receipts, the last room of the receipt window,
    /// are all taken: a lifecycle transition that needs one waits for the
    /// collection that frees them.
    #[must_use]
    pub fn control_receipts_full(&self) -> bool {
        !self.receipts.control_available()
    }

    /// Whether the current origin's empty prefix was durably registered.
    #[must_use]
    pub fn collection_ready(&self) -> bool {
        self.receipts.enabled && self.receipts.registered
    }

    /// Whether a receipt maintenance asked for now would start a collection.
    #[must_use]
    pub fn collection_due(&self) -> bool {
        self.receipts.collects()
    }

    /// Bounded transport correlation for the current collector attempt and
    /// its retained retries. The adapter never creates another retry loop.
    #[must_use]
    pub fn collection_reply_is_live(
        &self,
        effect: EffectId,
        collection: ReceiptCollection,
    ) -> bool {
        self.receipts
            .pending
            .as_ref()
            .is_some_and(|flight| flight.collection == collection && flight.answers.names(effect))
    }

    /// Absolute durable frontier, unconfirmed sequence span and unresolved
    /// holes. Counts are observations, never reusable credit grants.
    #[must_use]
    pub fn receipt_status(&self) -> Option<(ReceiptClosure, usize, usize)> {
        self.receipts.enabled.then_some((
            self.receipts.acknowledged,
            self.receipts.entries.len(),
            self.receipts.unconsumed,
        ))
    }

    /// Whether this token is the current collector deadline, as distinct
    /// from ordinary command timers using the same bounded timer adapter.
    #[must_use]
    pub fn collection_deadline_is_live(&self, token: DeadlineToken) -> bool {
        self.receipts
            .pending
            .as_ref()
            .is_some_and(|flight| flight.deadline == token)
    }

    /// Only a live unresolved command or collector retains its current timer.
    #[must_use]
    pub fn deadline_is_live(&self, token: DeadlineToken) -> bool {
        self.receipts
            .pending
            .as_ref()
            .is_some_and(|flight| flight.deadline == token)
            || self.slot_by_deadline.contains_key(&token)
            || self.pubsub.deadline_is_live(token)
            || self.replays.waiting_for(token).is_some()
            || self.wills.deadline_is_live(token)
            || self.lifecycle_deadline_is_live(token)
    }

    /// Whether `operation` has already settled into the remembered finished
    /// set (so a queued `ResolveAndFence` for it no longer needs a writer RPC).
    #[must_use]
    pub fn is_finished_operation(&self, operation: OperationId) -> bool {
        match self.finished_by_op.as_ref() {
            Some(index) => index.contains_key(&operation),
            None => self.finished.iter().any(|item| item.operation == operation),
        }
    }

    fn receipt_flight(
        &self,
        collection: ReceiptCollection,
        previous: Option<&Flight>,
        draft: &mut Draft,
    ) -> Result<Flight, Stop> {
        let effect = draft.emit(|| Effect::CollectReceipts { collection })?;
        let deadline = draw(&mut draft.counters.deadline, DeadlineToken::checked_next)?;
        draft.emit(|| Effect::ArmDeadline {
            token: deadline,
            after: self.resolution_delay,
        })?;
        Ok(Flight {
            collection,
            effect,
            deadline,
            answers: previous.map_or_else(
                || Answers::new(effect),
                |old| old.answers.clone().with(effect),
            ),
        })
    }

    pub(super) fn plan_receipt_maintenance(
        &self,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        if let Some(change) = self.plan_release_wake(draft)? {
            return Ok(change);
        }
        if self.receipts.pending.is_some() {
            return Ok(super::Change::Nothing);
        }
        if !self.receipts.enabled {
            // Collection registers the empty prefix, so it starts only
            // before the first operation is drawn. Afterwards the input can
            // only ask for the wake of the deferred releases (record 0074):
            // with none to draw, one outstanding or nothing selected, it
            // does nothing.
            if self.counters.operation != Some(OperationSeq::new(1)) {
                return Ok(super::Change::Nothing);
            }
            if self.outbox.capacity() < MAX_TRANSITION_SLOTS + 2 {
                return Err(Stop::Fatal(CoreFault::BoxTooSmall {
                    requested: MAX_TRANSITION_SLOTS + 2,
                    capacity: self.outbox.capacity(),
                }));
            }
        }
        let Some(collection) = self.receipts.next_collection() else {
            return Ok(super::Change::Nothing);
        };
        let flight = self.receipt_flight(collection, None, draft)?;
        Ok(super::Change::Receipts(alloc::boxed::Box::new(
            Change::Submit {
                flight,
                activate: !self.receipts.enabled,
            },
        )))
    }

    pub(super) fn plan_receipt_result(
        &self,
        effect: EffectId,
        collection: ReceiptCollection,
        reply: ReceiptCollectionReply,
    ) -> Result<super::Change, Stop> {
        if effect.epoch != self.epoch
            || effect.owner != self.id
            || !issued(effect.sequence, self.counters.effect)
        {
            return Err(IMPOSSIBLE);
        }
        let Some(flight) = self.receipts.pending.as_ref() else {
            return Ok(super::Change::Nothing);
        };
        if collection != flight.collection || !flight.answers.names(effect) {
            return Ok(super::Change::Nothing);
        }
        match reply {
            ReceiptCollectionReply::PendingOrUnknown => Ok(super::Change::Nothing),
            ReceiptCollectionReply::Refused(_) => Err(IMPOSSIBLE),
            ReceiptCollectionReply::Applied { closure, more, .. } => {
                if closure != collection.closure {
                    return Err(IMPOSSIBLE);
                }
                Ok(super::Change::Receipts(alloc::boxed::Box::new(
                    Change::Confirm { closure, more },
                )))
            }
        }
    }

    pub(super) fn plan_receipt_deadline(
        &self,
        token: DeadlineToken,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        let Some(previous) = self
            .receipts
            .pending
            .as_ref()
            .filter(|flight| flight.deadline == token)
        else {
            return Ok(None);
        };
        let flight = self.receipt_flight(previous.collection, Some(previous), draft)?;
        Ok(Some(super::Change::Receipts(alloc::boxed::Box::new(
            Change::Submit {
                flight,
                activate: false,
            },
        ))))
    }

    pub(super) fn prepare_receipt_entry(
        &self,
        recipe: &Recipe,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        let class = ReceiptClass::of(recipe);
        // A Will is planned once it finds one, which may be the one kept.
        if recipe.is_will() {
            debug_assert!(self.receipts.will_available());
        } else {
            self.receipts.check(class)?;
        }
        if self.receipts.enabled {
            let operation = recipe.operation();
            draft.receipt_issued = Some(Entry {
                boundary: ReceiptClosure {
                    origin: ReceiptOrigin::of(operation),
                    through: operation.sequence(),
                    publication_through: PublicationSeq::new(
                        draft
                            .counters
                            .publication
                            .map_or(u64::MAX, |next| next.get() - 1),
                    ),
                    payload_through: PayloadSeq::new(
                        draft
                            .counters
                            .payload
                            .map_or(u64::MAX, |next| next.get() - 1),
                    ),
                },
                consumed: false,
                class,
                bytes: u32::try_from(recipe.receipt_most()).unwrap_or(u32::MAX),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod test_support {
    use super::*;
    impl State {
        /// Fills the window; the results of the first `consumed` commands
        /// are consumed.
        pub(crate) fn test_fill_window(&mut self, consumed: usize) {
            let first = self.entries[0].boundary;
            // The new work took its parts last: a collection of the oldest
            // returns what the continuations had.
            for class in [
                ReceiptClass::Control,
                ReceiptClass::Business,
                ReceiptClass::Open,
            ] {
                while self.free(class) > 0 {
                    let sequence = first.through.get() + u64::try_from(self.entries.len()).unwrap();
                    self.apply_issued(Some(Entry {
                        boundary: ReceiptClosure {
                            through: OperationSeq::new(sequence),
                            ..first
                        },
                        consumed: self.entries.len() < consumed,
                        class,
                        bytes: 0,
                    }))
                    .unwrap();
                }
            }
            assert_eq!(self.entries.len(), RECEIPT_WINDOW);
        }

        pub(crate) fn test_request_sweep(&mut self) {
            self.sweep = true;
        }

        pub(crate) fn snapshot(&self) -> super::super::tests::ReceiptSnapshot {
            super::super::tests::ReceiptSnapshot {
                enabled: self.enabled,
                registered: self.registered,
                acknowledged: self.acknowledged,
                entries: self.entries.iter().copied().collect(),
                pending: self.pending.clone(),
                sweep: self.sweep,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::receipts::{
        RECEIPT_BUSINESS_PART, RECEIPT_DATA_WINDOW, RECEIPT_OPEN_PART, RECEIPT_WINDOW_MOST,
    };

    fn state() -> State {
        let mut state = State::new(ReceiptOrigin {
            incarnation: StoreIncarnation::new(9),
            epoch: RunEpoch::new(2),
            owner: LogicalOwnerId::new(3),
        })
        .unwrap();
        state.enabled = true;
        state.registered = true;
        state
    }

    fn entry(state: &State, sequence: u64, consumed: bool) -> Entry {
        Entry {
            boundary: ReceiptClosure {
                through: OperationSeq::new(sequence),
                publication_through: PublicationSeq::new(sequence / 2),
                payload_through: PayloadSeq::new(sequence / 2),
                ..state.acknowledged
            },
            consumed,
            class: ReceiptClass::Business,
            bytes: 0,
        }
    }

    /// Issues commands of `class` until the window refuses one, each
    /// already consumed; how many it took.
    fn fill(state: &mut State, next: &mut u64, class: ReceiptClass) -> usize {
        let before = state.entries.len();
        while state.check(class).is_ok() {
            *next += 1;
            let entry = Entry {
                class,
                ..entry(state, *next, true)
            };
            state.apply_issued(Some(entry)).unwrap();
        }
        state.entries.len() - before
    }

    fn collect(state: &mut State) {
        let closure = state.next_collection().expect("a collection").closure;
        state
            .apply(Change::Confirm {
                closure,
                more: false,
            })
            .unwrap();
    }

    /// The longest commands of every kind, as many as the window takes: each
    /// kind waits for its own bytes only, what is short and continues never
    /// does, the window stays within what a page may read, and with nothing
    /// in flight but answers applied it empties by itself.
    #[test]
    fn the_longest_commands_wait_for_a_collection_that_is_always_possible() {
        let most = Recipe::max_canonical_len(1_024, usize::from(u16::MAX));
        for short in [0, 600, RECEIPT_WINDOW] {
            let (mut state, mut next) = (state(), 0);
            let mut issue = |state: &mut State, class, bytes: usize| {
                next += 1;
                let entry = Entry {
                    class,
                    bytes: u32::try_from(bytes).unwrap(),
                    ..entry(state, next, true)
                };
                state.apply_issued(Some(entry)).unwrap();
            };
            while state.will_available() {
                issue(
                    &mut state,
                    ReceiptClass::Control,
                    Recipe::max_will_len(1_024),
                );
            }
            while state.free(ReceiptClass::Business) > 0 {
                issue(&mut state, ReceiptClass::Business, most);
            }
            // Every open announced is admitted, each the longest.
            loop {
                let opens = state.free(ReceiptClass::Open);
                if opens == 0 {
                    break;
                }
                for _ in 0..opens {
                    state.check(ReceiptClass::Open).unwrap();
                    issue(&mut state, ReceiptClass::Open, Recipe::MAX_SESSION_LEN);
                }
            }
            for _ in 0..short {
                if state.control_available() {
                    issue(&mut state, ReceiptClass::Control, 512);
                }
            }
            assert_eq!(state.control_available(), short < RECEIPT_WINDOW);
            assert!(state.bytes.iter().sum::<usize>() <= RECEIPT_WINDOW_MOST);
            while state.next_collection().is_some() {
                collect(&mut state);
            }
            assert!(state.entries.len() < RECEIPT_COLLECTION_TRIGGER);
            assert!(state.will_available());
            assert!(ReceiptClass::ALL.iter().all(|class| state.free(*class) > 0));
            let held = state.entries.iter().map(|entry| entry.bytes as usize);
            assert_eq!(held.sum::<usize>(), state.bytes.iter().sum::<usize>());
        }
    }

    #[test]
    fn a_session_open_finds_its_part_whatever_the_rest_takes() {
        let (mut state, mut next) = (state(), 0);
        let part = RECEIPT_OPEN_PART;
        let business = fill(&mut state, &mut next, ReceiptClass::Business);
        assert_eq!(business, RECEIPT_DATA_WINDOW - part);
        let control = fill(&mut state, &mut next, ReceiptClass::Control);
        assert_eq!(control, RECEIPT_WINDOW - RECEIPT_DATA_WINDOW);
        assert_eq!(fill(&mut state, &mut next, ReceiptClass::Open), part);
        assert_eq!(state.entries.len(), RECEIPT_WINDOW);
        // Continuations take back at once whatever a collection returns:
        // the part comes back with the opens that hold it, and stays.
        for _ in 0..RECEIPT_WINDOW / usize::from(MAX_COLLECTION_ROWS) {
            assert_eq!(state.free(ReceiptClass::Open), 0);
            collect(&mut state);
            fill(&mut state, &mut next, ReceiptClass::Control);
        }
        assert_eq!(state.free(ReceiptClass::Control), 0);
        // Announced: those of the part that the longest opens can take.
        assert_eq!(
            state.free(ReceiptClass::Open),
            ReceiptClass::Open.within(part, 0)
        );
        assert_eq!(fill(&mut state, &mut next, ReceiptClass::Open), part);
    }

    #[test]
    fn a_publication_finds_a_receipt_whatever_opens_and_continuations_take() {
        let (mut state, mut next) = (state(), 0);
        // Neither ever stops: they take at once what a collection returns.
        for _ in 0..2 * RECEIPT_WINDOW / usize::from(MAX_COLLECTION_ROWS) {
            fill(&mut state, &mut next, ReceiptClass::Open);
            fill(&mut state, &mut next, ReceiptClass::Control);
            assert_eq!(state.free(ReceiptClass::Business), RECEIPT_BUSINESS_PART);
            collect(&mut state);
        }
    }

    #[test]
    fn a_live_unknown_hole_prevents_closing_later_consumed_results() {
        let mut state = state();
        for sequence in 1..=RECEIPT_WINDOW as u64 {
            state
                .apply_issued(Some(entry(&state, sequence, sequence != 1)))
                .unwrap();
        }
        assert!(state.next_collection().is_none(), "closure_crossed_unknown");
        assert!(state.check(ReceiptClass::Business).is_err());
        assert!(state.check(ReceiptClass::Control).is_err());
        let first = OperationId::new(
            state.acknowledged.origin.incarnation,
            state.acknowledged.origin.epoch,
            state.acknowledged.origin.owner,
            OperationSeq::new(1),
        );
        state.consume(Some(first)).unwrap();
        let collection = state.next_collection().unwrap();
        assert_eq!(
            collection.closure.through.get(),
            u64::from(MAX_COLLECTION_ROWS)
        );
        assert_eq!(
            collection.closure.publication_through.get(),
            u64::from(MAX_COLLECTION_ROWS) / 2,
            "identity boundary must be taken at this pass, never at the last issued operation"
        );
        state
            .apply(Change::Confirm {
                closure: collection.closure,
                more: false,
            })
            .unwrap();
        assert_eq!(
            state.entries.len(),
            RECEIPT_WINDOW - usize::from(MAX_COLLECTION_ROWS)
        );
        assert!(state.check(ReceiptClass::Business).is_err());
        assert!(state.check(ReceiptClass::Control).is_ok());
    }

    #[test]
    fn business_cannot_spend_the_continuation_window() {
        let mut state = state();
        for sequence in 1..=(RECEIPT_DATA_WINDOW - RECEIPT_OPEN_PART) as u64 {
            state
                .apply_issued(Some(entry(&state, sequence, false)))
                .unwrap();
        }
        assert!(state.check(ReceiptClass::Business).is_err());
        assert!(state.check(ReceiptClass::Control).is_ok());
        assert_eq!(state.free(ReceiptClass::Business), 0);
        assert_eq!(
            state.free(ReceiptClass::Control),
            RECEIPT_WINDOW - RECEIPT_DATA_WINDOW
        );
        assert!(state.next_collection().is_none());
    }

    /// A collection costs a commit, whatever it takes.
    #[test]
    fn a_collection_without_pressure_takes_as_many_receipts_as_it_may() {
        let mut state = state();
        for sequence in 1..=u64::from(MAX_COLLECTION_ROWS) {
            assert!(state.next_collection().is_none(), "{sequence}");
            state
                .apply_issued(Some(entry(&state, sequence, true)))
                .unwrap();
        }
        let closure = state.next_collection().unwrap().closure;
        assert_eq!(closure.through.get(), u64::from(MAX_COLLECTION_ROWS));
    }

    /// Commands that wait for their answer make no collection due, however many
    /// they are, nor do the receipts that a collection under way does not take.
    #[test]
    fn a_collection_is_due_when_it_would_start() {
        let mut state = state();
        for sequence in 1..=u64::from(MAX_COLLECTION_ROWS) {
            let entry = entry(&state, sequence, sequence != 1);
            state.apply_issued(Some(entry)).unwrap();
        }
        assert!(!state.collects(), "the first command has no answer");
        let ReceiptOrigin {
            incarnation,
            epoch,
            owner,
        } = state.acknowledged.origin;
        let first = OperationId::new(incarnation, epoch, owner, OperationSeq::new(1));
        state.consume(Some(first)).unwrap();
        assert!(state.collects());
        let effect = EffectId {
            epoch,
            owner,
            sequence: EffectSeq::new(1),
        };
        let flight = Flight {
            collection: state.next_collection().unwrap(),
            answers: Answers::new(effect),
            effect,
            deadline: DeadlineToken::new(1),
        };
        let activate = false;
        state.apply(Change::Submit { flight, activate }).unwrap();
        assert!(!state.collects(), "one is under way");
    }

    /// Whichever kind the receipts that wait for a collection are of, each kind
    /// finds what is kept for it.
    #[test]
    fn the_receipts_that_wait_leave_every_kind_its_part() {
        for class in ReceiptClass::ALL {
            let mut state = state();
            for sequence in 1..RECEIPT_COLLECTION_TRIGGER as u64 {
                let entry = Entry {
                    class,
                    ..entry(&state, sequence, true)
                };
                state.apply_issued(Some(entry)).unwrap();
            }
            assert!(state.next_collection().is_none());
            let parts = [
                RECEIPT_OPEN_PART,
                RECEIPT_BUSINESS_PART,
                RECEIPT_WINDOW - RECEIPT_DATA_WINDOW,
            ];
            for (kind, part) in ReceiptClass::ALL.into_iter().zip(parts) {
                let part = kind.within(part, 0);
                assert!(state.free(kind) >= part, "{kind:?} behind {class:?}");
            }
        }
    }

    /// The count of the consumed entries in front is what a walk finds, whatever
    /// the order in which the commands end.
    #[test]
    fn the_consumed_entries_in_front_are_counted() {
        let mut state = state();
        let (mut random, mut next, mut asked) = (7u64, 0u64, None);
        for _ in 0..20_000 {
            random = random.wrapping_mul(6_364_136_223_846_793_005) + 1;
            let pick = (random >> 33) as usize;
            match pick % 9 {
                0..=3 if state.entries.len() < RECEIPT_WINDOW => {
                    next += 1;
                    let consumed = pick.is_multiple_of(5);
                    let entry = entry(&state, next, consumed);
                    state.apply_issued(Some(entry)).unwrap();
                }
                4..=7 if state.entries.len() > state.consumed => {
                    let among = (state.entries.len() - state.consumed).min(40);
                    let ended = state.consumed + pick / 9 % among;
                    let through = state.entries[ended].boundary.through;
                    let origin = state.acknowledged.origin;
                    let operation =
                        OperationId::new(origin.incarnation, origin.epoch, origin.owner, through);
                    state.consume(Some(operation)).unwrap();
                }
                8 => match asked.take() {
                    Some(closure) => {
                        let more = false;
                        state.apply(Change::Confirm { closure, more }).unwrap();
                    }
                    None => asked = state.next_collection().map(|c| c.closure),
                },
                _ => {}
            }
            let walked = state.entries.iter().take_while(|e| e.consumed).count();
            assert_eq!(state.consumed, walked);
        }
        assert!(state.acknowledged.through.get() > 1_000);
    }

    #[test]
    fn empty_hole_blocked_and_below_threshold_producers_do_not_spin() {
        let mut state = state();
        assert!(state.next_collection().is_none());
        for sequence in 1..RECEIPT_COLLECTION_TRIGGER as u64 {
            state
                .apply_issued(Some(entry(&state, sequence, true)))
                .unwrap();
        }
        assert!(state.next_collection().is_none());
        state.sweep = true;
        let collection = state.next_collection().unwrap();
        state
            .apply(Change::Confirm {
                closure: collection.closure,
                more: false,
            })
            .unwrap();
        assert!(state.entries.is_empty());
        assert!(state.next_collection().is_none());
    }

    #[test]
    fn pressure_can_close_a_short_known_prefix_without_crossing_its_next_hole() {
        let mut state = state();
        for sequence in 1..=(RECEIPT_DATA_WINDOW - RECEIPT_OPEN_PART) as u64 {
            state
                .apply_issued(Some(entry(&state, sequence, sequence == 1)))
                .unwrap();
        }
        let collection = state.next_collection().unwrap();
        assert_eq!(collection.closure.through.get(), 1);
        state
            .apply(Change::Confirm {
                closure: collection.closure,
                more: false,
            })
            .unwrap();
        assert!(state.check(ReceiptClass::Business).is_ok());
        assert!(state.next_collection().is_none());
    }
}
