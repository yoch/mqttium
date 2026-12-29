//! One bounded durable-intent cursor, and the Wills that the store has not
//! answered for good.
//!
//! Source-session cleanup never removes this work. The store authorizes and
//! consumes the exact intent, once it is due, in the same transaction as publication.
use super::pubsub::LiveMessage;
use super::*;
use crate::contract::message_expiry::{MessageExpiry, MessageTime};
use crate::contract::properties::PublishProperties;
use crate::contract::pubsub::LiveOrigin;
use crate::contract::wide::WideWill;
use crate::contract::will::{MAX_WILLS_READ, WillIntent, WillPublication};
use alloc::boxed::Box;
use alloc::collections::VecDeque;

/// The work of planning one Will of a page, besides the selection of its
/// receivers.
pub(super) const PAGE_WORK: u64 = 256;
/// The most Wills without a last answer at once. No Will is read beyond: one
/// whose outcome is unknown keeps its place until its receipt is known.
pub(super) const MAX_UNANSWERED: usize = 64;
/// The most receivers of a Will that waits for no turn (`WideSender::Wills`).
const MOST_WITHOUT_A_TURN: u32 = super::routing::DEFAULT_TARGETS as u32;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WillDeferredReason {
    Fanout,
    ReceiptCapacity,
    StoreRefusal,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WillStatus {
    pub reading: bool,
    pub admission_pending: bool,
    pub deferred: Option<(OperationId, WillDeferredReason)>,
}
/// A read of the inventory, until the last Will of its page is planned.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Read {
    effect: EffectId,
    /// Where it began, then the last Will planned.
    after: Option<OperationId>,
    /// How many Wills it may give.
    limit: u32,
    /// How many of them are planned.
    planned: usize,
    /// It gives the Will whose turn has come, beside the pass.
    turn: bool,
}
/// Where the pass goes on once a Will is planned.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum GoesOn {
    /// With the next Will of the page, behind this one.
    Page(OperationId),
    /// The page ends: with a read behind this place, or nothing more is due.
    Read(Option<OperationId>),
}
#[derive(Clone, PartialEq, Eq, Debug)]
pub(super) struct Flight {
    will: OperationId,
    client_id: SharedBytes,
    publication: PublicationId,
    in_flight: InFlight,
    /// How many sessions its commit stores a message for.
    receivers: usize,
    /// Those that the commit makes no claim for. On it, those that read their
    /// copy from the store owe a scan if they survive; one that gets it at
    /// QoS 0 was not connected. For the others, memory keeps it.
    unclaimed: Unclaimed,
    /// Whether a session gets it, from a row or from memory (`qos0_queue`).
    received: bool,
    /// Whose Will it is, and its topic.
    source: SessionId,
    topic: SharedBytes,
    /// A retained Will: its commit clears or replaces a retained value.
    retain: bool,
    /// What choosing its receivers did to the per-session queue bound;
    /// applied with the submission.
    queue: Option<alloc::boxed::Box<super::queue_bound::QueuePlan>>,
    /// What had been released when it was planned.
    released: Released,
}
/// How many releases of what a refused Will waits for (`Waits`) the owner has
/// observed. The refusal of a Will and a release reach the owner by two
/// lanes: the release may come first, while no Will waits for it yet. The
/// refusal is then compared with what had been released before.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Released {
    receipts: u64,
    /// While a Will may need it (`Owner::will_waits_for_stored`).
    stored: u64,
}
impl Flight {
    /// The sessions that have a row to be sent at QoS 0.
    fn at_qos0(&self) -> impl Iterator<Item = (SessionId, Revision)> {
        (self.unclaimed.read.iter())
            .filter(|target| target.at_qos0)
            .map(|target| (target.session, target.revision))
    }
}
#[derive(Debug)]
pub(super) struct State {
    /// Where the pass under way goes on: a pass reads the inventory from
    /// its start, page after page.
    after: Option<OperationId>,
    /// The first operation of the Wills newer than the pass, none if there
    /// can be none. The pass ends there and the next one is owed: clients
    /// that come and go would otherwise keep it going without end, and a
    /// Will behind it, pending since, would never be read.
    newer: Option<OperationId>,
    read: Option<Read>,
    /// The Wills without a last answer, in the order of their commands,
    /// [`MAX_UNANSWERED`] at most. Each holds its client, and nobody else.
    flights: alloc::vec::Vec<Flight>,
    /// The client of the last one that left them (`State::leaves`), until the
    /// runtime takes it (`Owner::take_freed_client`).
    freed: Option<SharedBytes>,
    /// The last Will put off.
    deferred: Option<(OperationId, WillDeferredReason)>,
    /// A read of the inventory from its start is owed: set when a Will
    /// may have become Pending (the start, the end of a session with one,
    /// a retry deadline), cleared when such a read begins. With no cursor
    /// either, nothing is read: an idle owner reads no inventory.
    pub(super) rescan: bool,
    /// A Will became Pending since the last read from the inventory's
    /// start, or one refused for its receipt may find one: the read owed
    /// is not for nothing (`Owner::will_read_at_once`).
    pub(super) due: bool,
    /// The earliest time at which a Will that waits for its delay may come due:
    /// a read is owed then. Set by the answer to the command that left it,
    /// cleared when a pass begins, brought nearer by the answers of its reads.
    later: Option<u64>,
    /// The latest loss of a connection with a Will: it is no later than now,
    /// though the owner may not have been told the time since.
    pub(super) lost_at: u64,
    /// The one deadline at which the deferred Wills are read again: after
    /// a fence (record 0071) or a decided refusal, one resolution delay
    /// later, never at once.
    retry: Option<DeadlineToken>,
    /// A Will was deferred for its fan-out since the last read from the
    /// inventory's start: a subscription change that removes or replaces
    /// a route may bring it within the limit, and owes that read.
    fanout: bool,
    /// The Wills that wait for their turn (`WideSender::Wills`), in the order in
    /// which they get it: each has more receivers than an ordinary command
    /// lists.
    wide: VecDeque<OperationId>,
    /// The one whose turn has come: it is read alone, and then the pass goes on
    /// from where it is.
    turn: Option<OperationId>,
    /// The pass waits where it is, before a Will that found no receipt
    /// (`Change::Wait`), for a collection of receipts.
    waits: bool,
    /// A Will was refused by the store for its receipt slots since the last
    /// read from the inventory's start: a collection of receipts owes that
    /// read.
    receipts: bool,
    /// A Will was refused by the store for its message references or its
    /// payload bytes, of its accounts or of its retained inventory (the
    /// refusal does not tell them apart), since the last read from the
    /// inventory's start: a stored delivery that ends, or a retained value
    /// cleared or replaced, owes that read.
    stored: bool,
    released: Released,
    /// A policy reload is under way, or the broker stops: no Will
    /// publication is planned meanwhile (`Owner::set_will_gated`).
    gated: bool,
}
impl Flight {
    /// Whether the store has said nothing of it yet: its deadline may have
    /// passed.
    fn awaits_first_answer(&self) -> bool {
        !self.in_flight.store_answered
    }
}
impl State {
    pub(super) const fn new() -> Self {
        Self {
            after: None,
            newer: None,
            read: None,
            flights: alloc::vec::Vec::new(),
            freed: None,
            deferred: None,
            rescan: true,
            due: false,
            later: None,
            lost_at: 0,
            retry: None,
            fanout: false,
            wide: VecDeque::new(),
            turn: None,
            waits: false,
            receipts: false,
            stored: false,
            released: Released {
                receipts: 0,
                stored: 0,
            },
            gated: false,
        }
    }
    /// A Will is to be published from `at` on, at the soonest.
    pub(super) fn comes_due(&mut self, at: u64, now: u64) {
        if at <= now {
            self.rescan = true;
            self.due = true;
        } else {
            self.later = Some(self.later.map_or(at, |later| later.min(at)));
        }
    }
    /// The broker's time is `now`.
    pub(super) fn time_is(&mut self, now: u64) {
        if let Some(at) = self.later.take() {
            self.comes_due(at, now);
        }
    }
    fn owed(&self) -> bool {
        self.rescan || self.after.is_some() || self.turn.is_some()
    }
    /// Whether none may go for now, whatever its receivers.
    fn held(&self) -> bool {
        self.gated || self.waits || self.flights.len() >= MAX_UNANSWERED
    }
    /// Whether `will` waits for its turn, or for the read that this gives it.
    fn in_line(&self, will: OperationId) -> bool {
        self.turn == Some(will) || self.wide.contains(&will)
    }
    /// The pass goes on, or ends there. It stays where it is if what was read is
    /// the Will whose turn it is, which is said.
    fn go_on(&mut self, to: GoesOn) -> Result<bool, CoreFault> {
        match to {
            GoesOn::Page(after) => {
                let read = self.read.as_mut().ok_or(CoreFault::StalePlan)?;
                read.after = Some(after);
                read.planned += 1;
            }
            GoesOn::Read(next) => {
                if self.read.take().is_some_and(|read| read.turn) {
                    return Ok(true);
                }
                self.after = next.filter(|&next| self.newer.is_none_or(|newer| next < newer));
                self.rescan |= self.after != next;
            }
        }
        Ok(false)
    }
    pub(super) fn has_flight(&self) -> bool {
        !self.flights.is_empty()
    }
    /// Whether a Will is with the store, or on its way to it, and nothing
    /// is known of it yet: its command names the routes.
    pub(super) fn awaits_first_answer(&self) -> bool {
        self.flights.iter().any(Flight::awaits_first_answer)
    }
    /// Whether `operation` publishes a Will, has no answer, and its deadline has
    /// not passed.
    pub(super) fn is_submitted(&self, operation: OperationId) -> bool {
        self.of(operation)
            .is_some_and(|flight| flight.in_flight.phase == CommandPhase::Submitted)
    }
    pub(super) fn deadline_is_live(&self, token: DeadlineToken) -> bool {
        self.retry == Some(token) || self.due_at(token).is_some()
    }
    fn of(&self, operation: OperationId) -> Option<&Flight> {
        (self.flights.iter()).find(|flight| flight.in_flight.operation == operation)
    }
    /// The receivers without a claim of the command `operation`, if it
    /// publishes a Will and has no last answer.
    pub(super) fn unclaimed_mut(&mut self, operation: OperationId) -> Option<&mut Unclaimed> {
        let flight = self.of_mut(operation).ok()?;
        Some(&mut flight.unclaimed)
    }
    fn of_mut(&mut self, operation: OperationId) -> Result<&mut Flight, CoreFault> {
        (self.flights.iter_mut())
            .find(|flight| flight.in_flight.operation == operation)
            .ok_or(CoreFault::StalePlan)
    }
    /// The command `operation` has its last answer, whatever it is: its client
    /// is held no longer, and may wait for that.
    fn leaves(&mut self, operation: OperationId) -> Result<Flight, CoreFault> {
        let at = (self.flights.iter())
            .position(|flight| flight.in_flight.operation == operation)
            .ok_or(CoreFault::StalePlan)?;
        let flight = self.flights.remove(at);
        self.freed = Some(flight.client_id.clone());
        Ok(flight)
    }
    fn due_at(&self, token: DeadlineToken) -> Option<&Flight> {
        (self.flights.iter()).find(|flight| flight.in_flight.deadline() == Some(token))
    }
}
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a step makes one of them at most, in a box (`super::Change::Will`)"
)]
pub(super) enum Change {
    Scan(Read),
    Page {
        to: GoesOn,
        deferred: Option<(OperationId, WillDeferredReason)>,
        /// The Will is read again from the same place.
        again: bool,
        retry: Option<DeadlineToken>,
    },
    /// The Will has more receivers than an ordinary command lists, and waits for
    /// its turn, which reads it again. That is the ordinary course: nothing is
    /// said of it.
    WaitsForTurn {
        will: OperationId,
        to: GoesOn,
    },
    /// The Will finds no receipt: its page ends there, and the pass goes on
    /// with it once there is one.
    /// No Will behind it would find one now, and one of them would take the
    /// next: with clients that leave without pause, this one would wait
    /// without end.
    Wait {
        will: OperationId,
        retry: Option<DeadlineToken>,
    },
    Submit {
        flight: Flight,
        /// The claims that its commit makes, and what they hold.
        claims: InlineClaimPlans,
        /// Its payload, its lifetime and its properties.
        message: Box<(
            SharedBytes,
            Option<MessageExpiry>,
            Option<alloc::sync::Arc<PublishProperties>>,
        )>,
        to: GoesOn,
    },
    Await {
        operation: OperationId,
        phase: CommandPhase,
        /// `InFlight::still_unknown`.
        resolution: Option<(DeadlineToken, EffectId)>,
        armed: Option<DeadlineToken>,
    },
    Done {
        finished: Finished,
        deferred: bool,
        /// The capacity a refusal waits for, if the owner observes its
        /// release; a fence and the other refusals wait for the deadline.
        waits: Option<Waits>,
        retry: Option<DeadlineToken>,
    },
    /// The retry deadline: the inventory is read again from its start.
    Retry,
}
/// A capacity a Will refused by the store waits for, whose release the
/// owner observes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Waits {
    /// Receipt slots: returned by a collection of receipts.
    Receipts,
    /// Message references or payload bytes: returned by a stored delivery
    /// that ends, or by a retained value cleared or replaced.
    Stored,
}
impl Waits {
    fn of(reason: RejectReason) -> Option<Self> {
        match reason {
            RejectReason::CapacityExceeded(Resource::References | Resource::PayloadBytes) => {
                Some(Self::Stored)
            }
            RejectReason::CapacityExceeded(Resource::ReceiptSlots) => Some(Self::Receipts),
            _ => None,
        }
    }
}
/// The place in the inventory just before `will`: read from there, it is the
/// first.
fn just_before(will: OperationId) -> OperationId {
    OperationId::new(
        will.incarnation(),
        will.epoch(),
        will.owner(),
        OperationSeq::new(will.sequence().get() - 1),
    )
}
fn changed(change: Change) -> super::Change {
    super::Change::Will(alloc::boxed::Box::new(change))
}
impl Owner {
    #[must_use]
    pub fn will_status(&self) -> WillStatus {
        WillStatus {
            reading: self.wills.read.is_some(),
            admission_pending: self.wills.has_flight(),
            deferred: self.wills.deferred,
        }
    }

    /// `Owner::stored_qos0_open`, of the Wills without a last answer.
    pub(super) fn will_qos0_open(&self, session: SessionId) -> bool {
        self.wills.flights.iter().any(|flight| {
            flight
                .at_qos0()
                .any(|(target, revision)| target == session && self.survives(target, revision))
        })
    }

    /// The client whose Will had its last answer in the last step, if one had,
    /// once: `holds_will_of` held it until then.
    #[must_use]
    pub fn take_freed_client(&mut self) -> Option<SharedBytes> {
        self.wills.freed.take()
    }
    /// Whether a Will of `client` has a command without a last answer.
    #[must_use]
    pub fn holds_will_of(&self, client: &SharedBytes) -> bool {
        (self.wills.flights.iter()).any(|flight| flight.client_id == *client)
    }
    /// The read of the Will inventory whose page the owner awaits.
    #[must_use]
    pub fn will_read(&self) -> Option<EffectId> {
        self.wills.read.map(|read| read.effect)
    }
    /// Whether a read of the Will inventory is owed: the runtime asks for
    /// one only then.
    #[must_use]
    pub fn will_discovery_owed(&self) -> bool {
        self.wills.owed()
    }
    /// Whether a read of the Will inventory is owed and the owner would
    /// start it now (`plan_will_discover`): no read in flight nor page of one
    /// under way, a first answer to every Will, a place for one more, and no
    /// Will that waits for a receipt. A Will of unknown outcome holds no other.
    /// The subscription changes in flight and the session lifecycle operations
    /// do not hold it: the page that it brings waits for them. A request for one
    /// meanwhile changes nothing.
    #[must_use]
    pub fn will_discovery_startable(&self) -> bool {
        !self.wills.gated
            && self.wills.owed()
            && !self.wills.waits
            && self.wills.read.is_none()
            && self.wills.flights.len() < MAX_UNANSWERED
            && !self.wills.awaits_first_answer()
    }
    /// When a Will that waits for its delay may come due, at the soonest: the
    /// owner is told the time then (`Input::MessageClock`).
    #[must_use]
    pub fn next_will(&self) -> Option<u64> {
        self.wills.later
    }
    /// The broker's time as the owner knows it.
    #[must_use]
    pub fn time(&self) -> u64 {
        let told = self.message_now.map_or(0, |now| now.logical);
        told.max(self.wills.lost_at)
    }
    /// Whether nothing is gained by waiting before the read owed: a Will
    /// came due since the last pass over them began, or the pass under way
    /// goes on. Otherwise it may find only Wills already put off.
    #[must_use]
    pub fn will_read_at_once(&self) -> bool {
        self.wills.due || self.wills.after.is_some() || self.wills.turn.is_some()
    }
    /// Holds (`true`) or releases the planning of Will publications while
    /// a policy reload is under way: a Will is judged under the policy in
    /// force when it fires, never published by a user the reload removed.
    /// A stop holds it too, for good. While held no read of the inventory
    /// starts and a page read before is answered "again"; the Wills stay
    /// owed, so the discovery the caller asks for after releasing, or the
    /// next start, loses none.
    pub fn set_will_gated(&mut self, gated: bool) {
        self.wills.gated = gated;
    }
    /// The deadline at which the Wills refused or deferred are read again.
    #[must_use]
    pub fn will_retry(&self) -> Option<DeadlineToken> {
        self.wills.retry
    }
    /// Whether `token` is a deadline of the Wills.
    #[must_use]
    pub fn will_deadline_is_live(&self, token: DeadlineToken) -> bool {
        self.wills.deadline_is_live(token)
    }
    /// The oldest command of a Will without a last answer, and its deadline.
    #[must_use]
    pub fn will_dispatch(&self) -> Option<(OperationId, DeadlineToken)> {
        (self.wills.flights.first())
            .and_then(|flight| Some((flight.in_flight.operation, flight.in_flight.deadline()?)))
    }
    #[must_use]
    pub fn will_operation_is_live(&self, operation: OperationId) -> bool {
        self.wills.of(operation).is_some()
    }
    pub(super) fn will_work_bound(&self, input: &Input) -> u64 {
        if let Input::StoreResult { operation, .. } = input {
            // Its commit visits each of its targets.
            return (self.wills.of(*operation)).map_or(0, |flight| {
                super::pubsub::stored_targets_work(flight.receivers)
            });
        }
        if !matches!(input, Input::WillPage { .. }) {
            return 0;
        }
        self.selection_work().saturating_add(PAGE_WORK)
    }
    /// A subscription change removed or replaced a route, or a session went
    /// with its own: a Will deferred for its fan-out may fit now, so the
    /// inventory owes a read from its start (record 0037: a capacity refusal
    /// is retried after route changes), not only at the retry deadline. A
    /// reconnect of its ClientID waits behind it, within the CONNECT
    /// deadline.
    pub(super) fn will_routes_removed(&mut self) {
        if self.wills.fanout {
            self.wills.rescan = true;
        }
    }
    /// A collection of receipts confirmed: the pass that waits for one goes
    /// on, and a Will refused for receipt slots may fit now, and owes a read
    /// from the inventory's start (record 0071), not only at its retry
    /// deadline.
    pub(super) fn will_receipts_released(&mut self) {
        self.wills.released.receipts = self.wills.released.receipts.wrapping_add(1);
        self.wills.waits &= !self.receipts.will_available();
        if self.wills.receipts {
            self.wills.rescan = true;
            self.wills.due |= self.receipts.will_available();
        }
    }
    /// A stored delivery ended, a session went with its own, a Will left
    /// without one, or a retained value was cleared or replaced: a Will
    /// refused for message references or payload bytes may fit now, and owes
    /// a read from the inventory's start (record 0071). With no such Will,
    /// nothing: a delivery reads no inventory. Every release the owner
    /// observes comes here.
    pub(super) fn will_stored_released(&mut self) {
        self.wills.released.stored = self.wills.released.stored.wrapping_add(1);
        if self.wills.stored {
            self.wills.rescan = true;
        }
    }
    /// Whether a release of message references or payload bytes matters to a
    /// Will: one waits for them, or is with the store, which may refuse it
    /// for want of them.
    #[inline]
    pub(super) fn will_waits_for_stored(&self) -> bool {
        self.wills.stored || self.wills.has_flight()
    }
    /// Whether a Will waits for a turn, and could go.
    #[must_use]
    pub fn wide_will_waits(&self) -> bool {
        !self.wills.wide.is_empty() && !self.wills.held()
    }
    /// Whether the turn of a Will goes on. It ends when they are held: no other
    /// message waits for that.
    #[must_use]
    pub fn is_turn_of_wills(&self) -> bool {
        self.wide_place == receivers::WILLS_TURN && !self.wills.held()
    }
    /// The first of those that wait has its turn, if there is one.
    pub(super) fn turn_of_a_will(&mut self) -> bool {
        self.wills.turn = self.wills.wide.pop_front();
        self.wills.turn.is_some()
    }
    /// The turn ends. A Will that was not read in it keeps its place.
    pub(super) fn turn_of_a_will_ends(&mut self) {
        if let Some(will) = self.wills.turn.take() {
            self.wills.wide.push_front(will);
        }
    }
    /// The pass goes on with `to`. The Will whose turn it was had it, whether it
    /// goes or not: refused, it waits as any other does, then behind the others.
    fn will_pass_goes_on(&mut self, to: GoesOn) -> Result<(), CoreFault> {
        if self.wills.go_on(to)? {
            self.wills.turn = None;
            if self.wide_place == receivers::WILLS_TURN {
                self.wide_place = WidePlace::Nobody;
            }
        }
        Ok(())
    }
    pub(super) fn plan_will_discover(&self, draft: &mut Draft) -> Result<super::Change, Stop> {
        if !self.will_discovery_startable() {
            return Ok(super::Change::Nothing);
        }
        // The page's room is admitted before the read exists (`ReplyRoom`).
        if !self.reply_admitted(draft) {
            return Err(super::sessions::no_reply_room());
        }
        let turn = self.wills.turn;
        let after = turn.map_or(self.wills.after, |will| Some(just_before(will)));
        let places = u32::try_from(MAX_UNANSWERED - self.wills.flights.len());
        let most = if turn.is_some() { 1 } else { MAX_WILLS_READ };
        let limit = places.unwrap_or(1).min(most);
        let now = self.time();
        let effect = draft.emit(|| Effect::LoadWills { after, limit, now })?;
        Ok(changed(Change::Scan(Read {
            effect,
            after,
            limit,
            planned: 0,
            turn: turn.is_some(),
        })))
    }
    /// Plans the next Will of a page. The input stays with the caller while
    /// more of them are behind it.
    pub(super) fn plan_will_page(
        &self,
        effect: EffectId,
        items: &[WillIntent],
        next: Option<OperationId>,
        next_due: Option<u64>,
        draft: &mut Draft,
    ) -> Result<super::Change, Stop> {
        let Some(read) = self.wills.read.filter(|read| read.effect == effect) else {
            return Ok(super::Change::Nothing);
        };
        if items.len() > read.limit as usize
            || next.is_some_and(|next| items.last().is_none_or(|last| last.id != next))
        {
            return Err(IMPOSSIBLE);
        }
        draft.next_will = next_due;
        let Some((intent, behind)) = items
            .get(read.planned..)
            .and_then(<[WillIntent]>::split_first)
            .filter(|(intent, _)| !read.turn || self.wills.turn == Some(intent.id))
        else {
            return Ok(changed(Change::Page {
                to: GoesOn::Read(None),
                deferred: None,
                again: false,
                retry: None,
            }));
        };
        let to = if behind.is_empty() {
            GoesOn::Read(next)
        } else {
            GoesOn::Page(intent.id)
        };
        let change = self.plan_will(read, intent, to, draft)?;
        if let Change::Page { to, .. } | Change::WaitsForTurn { to, .. } | Change::Submit { to, .. } =
            &change
            && matches!(to, GoesOn::Page(_))
        {
            draft.progress = Progress::ContinuationScheduled;
        }
        Ok(changed(change))
    }
    /// Plans one Will. The pass goes on with `to`, unless the page ends here.
    fn plan_will(
        &self,
        read: Read,
        intent: &WillIntent,
        to: GoesOn,
        draft: &mut Draft,
    ) -> Result<Change, Stop> {
        // The page ends, and the next read begins with this Will.
        let again = |deferred| Change::Page {
            to: GoesOn::Read(read.after),
            deferred,
            again: true,
            retry: None,
        };
        if !intent.state.is_due(self.time())
            || intent.id.incarnation() != self.incarnation
            || intent.id.epoch().get() == 0
            || intent.id.epoch() > self.epoch
            || intent.id.sequence().get() == 0
            || intent.session.get() == 0
            || read.after.is_some_and(|after| intent.id <= after)
            || intent.client_id.is_empty()
            || intent.client_id.len() > crate::contract::session::MAX_SESSION_CLIENT_BYTES
            || intent.client_id.as_slice().contains(&0)
            || core::str::from_utf8(intent.client_id.as_slice()).is_err()
            || intent.spec.check().is_err()
        {
            return Err(IMPOSSIBLE);
        }
        // A policy reload is under way: the Will is read again once it is
        // done, and judged then under the policy in force.
        if self.wills.gated {
            return Ok(again(None));
        }
        // Its last command may have published it, or may still; or it waits for
        // its turn. The pass goes on after it.
        if self
            .wills
            .flights
            .iter()
            .any(|flight| flight.will == intent.id)
            || (!read.turn && self.wills.in_line(intent.id))
        {
            return Ok(Change::Page {
                to,
                deferred: self.wills.deferred,
                again: false,
                retry: None,
            });
        }
        // Its command names its receivers and the revision of the routes, as
        // that of a publication does: it waits for the subscription changes
        // and the lifecycle operations in flight that may move them. The
        // changes that follow are behind it on its lane, and those operations
        // wait for its first answer (`has_pending_route_admissions`).
        if self.lifecycle_mutates_routes() {
            return Err(super::pubsub::blocked());
        }
        if !self.receipts.will_available() {
            return Ok(Change::Wait {
                will: intent.id,
                retry: self.retry_deadline(draft)?,
            });
        }
        self.no_change_in_flight(draft)?;
        // A Will its owner may not write now is consumed and published to
        // nobody, its retained copy included, as Mosquitto drops it when it
        // fires; the CONNECT that carried it was accepted. It selects nobody,
        // so it reserves nothing.
        // A Will of an owner no listener admits any longer (a user a
        // reload removed) is refused as one its owner may not write.
        let owner = intent.owner.as_ref().map(SharedBytes::as_slice);
        let refused = !self.admits(owner)
            || !self.may_write(
                owner,
                intent.client_id.as_slice(),
                intent.spec.topic.as_slice(),
            );
        let retain = intent.spec.retain && !refused;
        // The place is that of the one whose turn it is. For another, the
        // selection stops at the first receiver too many.
        let max_targets = self.limits.ok_or(IMPOSSIBLE)?.max_targets;
        let most = if self.has_wide_place(WideSender::Wills)
            && (read.turn || self.wide_place != receivers::WILLS_TURN)
        {
            max_targets
        } else {
            max_targets.min(MOST_WITHOUT_A_TURN)
        };
        // A QoS 1/2 receiver at its queue bound is skipped, as for any
        // publication; the Will goes to the others.
        let mut selected = super::routing::Selection::empty();
        let queue = if refused {
            Default::default()
        } else {
            let message = super::groups::Published {
                source: Some(intent.client_id.as_slice()),
                topic: intent.spec.topic.as_slice(),
                // The Will is published at the QoS its client asked for.
                qos: intent.spec.qos,
                maximum: most,
            };
            match self.choose_receivers(message, &mut selected, draft) {
                Ok(choice) => choice.queue,
                Err(super::routing::Refusal::Capacity) if most < max_targets => {
                    return Ok(Change::WaitsForTurn {
                        will: intent.id,
                        to,
                    });
                }
                // A deferred Will is read again at the retry deadline.
                Err(super::routing::Refusal::Capacity) => {
                    let retry = self.retry_deadline(draft)?;
                    return Ok(Change::Page {
                        to,
                        deferred: Some((intent.id, WillDeferredReason::Fanout)),
                        again: false,
                        retry,
                    });
                }
                Err(super::routing::Refusal::Revision) => return Err(IMPOSSIBLE),
            }
        };
        let topic = &intent.spec.topic;
        // Its lifetime begins now that the broker takes it, as that of a PUBLISH
        // does when it is received.
        let now = MessageTime {
            logical: self.time(),
        };
        let expiry = intent.lifetime(now);
        let properties = &intent.spec.properties.message;
        let copies = selected.copies(properties.clone());
        let message = (topic, &intent.spec.payload, expiry.is_some(), &copies);
        let mut in_memory = self.take_lines(&mut selected, retain, message, draft);
        self.find_line_room(None, &mut in_memory, message, draft)?;
        let queue = (!queue.is_empty()).then(|| Box::new(queue));
        let connected = self.take_connected(&mut selected, retain);
        let received = selected.len() > 0 || !connected.is_empty() || !in_memory.is_empty();
        // While Wills are behind this one, the page keeps the room of its own
        // answer.
        if matches!(to, GoesOn::Page(_))
            && self.outbox.business_replies() + 1 >= self.reply_room.free
        {
            return Err(super::sessions::no_reply_room());
        }
        let operation = self.operation(draft)?;
        let publication = PublicationId::new(
            self.incarnation,
            self.epoch,
            self.id,
            draw(
                &mut draft.counters.publication,
                PublicationSeq::checked_next,
            )?,
        );
        let payload_id = PayloadId::new(
            self.incarnation,
            self.epoch,
            self.id,
            draw(&mut draft.counters.payload, PayloadSeq::checked_next)?,
        );
        let route_revision = self.route_revision.ok_or(IMPOSSIBLE)?;
        let length = PayloadBytes::new(intent.spec.payload.len() as u64);
        let payload = &intent.spec.payload;
        let carried = PayloadRef {
            id: payload_id,
            length,
        };
        let costs = Costs {
            payload_bytes: length,
            references: References::new(
                selected.len() as u64 + u64::from(retain && length.get() != 0),
            ),
            exchange_slots: ExchangeSlots::ZERO,
            receipt_slots: ReceiptSlots::new(1),
        };
        let (will, claims, unclaimed) =
            if let Some(targets) = receivers::packed(selected.len(), selected.iter(), retain)? {
                let will = Recipe::WideWill(WideWill {
                    operation,
                    will: intent.id,
                    publication,
                    route_revision,
                    retain,
                    message: WideMessage {
                        topic: topic.clone(),
                        payload: carried,
                        costs,
                        targets,
                    },
                    now,
                });
                // No copy is claimed with the message: every receiver reads its own
                // from the store, as for a PUBLISH.
                (will, InlineClaimPlans::None, Self::unclaimed_of(&selected))
            } else {
                let mut targets = BoundedVec::with_capacity(selected.len())?;
                for target in receivers::listed(publication, selected.iter()) {
                    targets.try_push(target).map_err(|_| IMPOSSIBLE)?;
                }
                let live_retain = if retain {
                    Some(receivers::flags(selected.len(), selected.iter())?)
                } else {
                    None
                };
                let will = Recipe::WillPublication(WillPublication {
                    operation,
                    will: intent.id,
                    publication,
                    route_revision,
                    topic: topic.clone(),
                    payload: carried,
                    costs,
                    targets,
                    live_retain,
                    now,
                });
                // The copies of those that keep up leave with the commit, as those
                // of a PUBLISH do. Read after it, they could come behind what the
                // client says next (`models/wills-together`).
                let bytes = || super::pubsub::carried_bytes(topic, payload, properties.as_deref());
                let kept = (retain, expiry.is_some());
                let (claims, unclaimed) = self.plan_claims(&selected, kept, bytes())?;
                (will, claims, unclaimed)
            };
        let submitted = Self::with_claims(will, &claims).and_then(|recipe| {
            let ids = selected.identifiers_by_place()?;
            let recipe = receivers::with_identifiers(recipe, ids);
            self.plan_submission(operation, recipe, Some(payload.clone()), draft)
        });
        let in_flight = match submitted {
            Ok(in_flight) => in_flight,
            Err(stop) => {
                return Err(stop);
            }
        };
        // Those that get it at QoS 0 get it once it is known committed. Sent
        // before, it could be sent again after a crash.
        if retain || !connected.is_empty() || !in_memory.is_empty() {
            let message = LiveMessage {
                access_revision: self.access_revision(),
                origin: LiveOrigin::Will { will: intent.id },
                topic: topic.clone(),
                payload: payload.clone(),
                expiry,
                properties: copies,
            };
            let client_id = &intent.client_id;
            let receivers = (connected, in_memory);
            Self::plan_queue_admission(client_id, message, receivers, (operation, retain), draft);
        }
        let flight = Flight {
            will: intent.id,
            client_id: intent.client_id.clone(),
            publication,
            in_flight,
            receivers: selected.len(),
            unclaimed: unclaimed.map_or_else(Unclaimed::default, |unclaimed| *unclaimed),
            received,
            source: intent.session,
            topic: topic.clone(),
            retain,
            queue,
            released: self.wills.released,
        };
        Ok(Change::Submit {
            flight,
            claims,
            message: Box::new((payload.clone(), expiry, properties.clone())),
            to,
        })
    }
    pub(super) fn plan_will_result(
        &self,
        effect: EffectId,
        operation: OperationId,
        reply: &StoreReply,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        let Some(flight) = self.wills.of(operation) else {
            return Ok(None);
        };
        if !flight.in_flight.answers.names(effect) {
            return Ok(Some(super::Change::Nothing));
        }
        let outcome = match reply {
            StoreReply::Outcome(outcome) => *outcome,
            StoreReply::Violation(StoreViolation::RecipeMismatch) => {
                return Err(Stop::Fatal(CoreFault::RecipeMismatch { operation }));
            }
        };
        let verdict = flight
            .in_flight
            .phase
            .on(CommandEvent::StoreResult(OutcomeClass::of(&outcome)));
        let waits = match outcome {
            StoreOutcome::RejectedCertain(reason) => Waits::of(reason),
            _ => None,
        };
        let (phase, facts, deferred) = match (verdict, outcome) {
            (Verdict::Transition(CommandPhase::Committed), StoreOutcome::Committed(facts)) => {
                if facts
                    != (CommitFacts::WillPublished {
                        will: flight.will,
                        publication: flight.publication,
                    })
                {
                    return Err(Stop::Fatal(CoreFault::ContradictoryOutcome { operation }));
                }
                (CommandPhase::Consumed, Some(facts), false)
            }
            (
                Verdict::Transition(CommandPhase::RejectedCertain),
                StoreOutcome::RejectedCertain(_),
            ) => (CommandPhase::RejectedCertain, None, true),
            // Undecided again: no deadline or resolution changes, so the
            // answer is absorbed.
            (Verdict::Transition(CommandPhase::Indeterminate), _)
                if flight.in_flight.store_answered =>
            {
                return Ok(Some(super::Change::Nothing));
            }
            (Verdict::Transition(CommandPhase::Indeterminate), _) => {
                // A store that answers at once has no deadline to pass
                // until its answer leaves the outcome unknown.
                let armed = match flight.in_flight.deadline() {
                    Some(_) => None,
                    None => Some(self.arm_deadline(draft)?),
                };
                return Ok(Some(changed(Change::Await {
                    operation,
                    phase: CommandPhase::Indeterminate,
                    resolution: None,
                    armed,
                })));
            }
            // A receipt cannot retire before this owner consumed its known result.
            _ => return Err(IMPOSSIBLE),
        };
        // A refusal, a fence included, admitted nothing and the Will is
        // still owed: it is read again, under a fresh operation, at the
        // retry deadline (record 0071).
        let retry = if deferred {
            self.retry_deadline(draft)?
        } else {
            None
        };
        self.queue_answered(operation, !deferred, draft);
        self.plan_claims_answer(operation, !deferred, draft)?;
        draft.receipt_consumed = Some(operation);
        Ok(Some(changed(Change::Done {
            finished: Finished::new(operation, flight.in_flight.answers.clone(), phase, facts),
            deferred,
            waits: waits.filter(|_| deferred),
            retry,
        })))
    }
    /// A new retry deadline, one resolution delay away, unless one is
    /// armed: it reads every deferred Will again.
    fn retry_deadline(&self, draft: &mut Draft) -> Result<Option<DeadlineToken>, Stop> {
        if self.wills.retry.is_some() {
            return Ok(None);
        }
        self.arm_deadline(draft).map(Some)
    }
    pub(super) fn plan_will_deadline(
        &self,
        token: DeadlineToken,
        draft: &mut Draft,
    ) -> Result<Option<super::Change>, Stop> {
        if self.wills.retry == Some(token) {
            return Ok(Some(changed(Change::Retry)));
        }
        let Some(flight) = self.wills.due_at(token) else {
            return Ok(None);
        };
        let Verdict::Transition(phase) = flight.in_flight.phase.on(CommandEvent::ResultTimeout)
        else {
            return Err(IMPOSSIBLE);
        };
        if !self.reply_admitted(draft) {
            return Err(super::sessions::no_reply_room());
        }
        let effect = draft.emit(|| Effect::ResolveAndFence {
            operation: flight.in_flight.operation,
        })?;
        let deadline = draw(&mut draft.counters.deadline, DeadlineToken::checked_next)?;
        draft.emit(|| Effect::ArmDeadline {
            token: deadline,
            after: self.resolution_delay,
        })?;
        Ok(Some(changed(Change::Await {
            operation: flight.in_flight.operation,
            phase,
            resolution: Some((deadline, effect)),
            armed: None,
        })))
    }
    pub(super) fn apply_will(&mut self, change: Change) -> Result<(), CoreFault> {
        match change {
            Change::Scan(read) => {
                if read.after.is_none() {
                    self.wills.rescan = false;
                    self.wills.due = false;
                    self.wills.later = None;
                    self.wills.fanout = false;
                    self.wills.receipts = false;
                    self.wills.stored = false;
                    let (incarnation, epoch) = (self.incarnation, self.epoch);
                    let next = self.counters.operation;
                    self.wills.newer =
                        next.map(|next| OperationId::new(incarnation, epoch, self.id, next));
                }
                self.wills.read = Some(read);
            }
            Change::Page {
                to,
                deferred,
                again,
                retry,
            } => {
                if !again {
                    self.will_pass_goes_on(to)?;
                } else if !self.wills.go_on(to)? {
                    self.wills.rescan |= to == GoesOn::Read(None);
                }
                self.wills.deferred = deferred;
                let reason = deferred.map(|(_, reason)| reason);
                self.wills.fanout |= reason == Some(WillDeferredReason::Fanout);
                // The one that waited for a receipt is no longer there, or
                // not for this.
                self.receipts.will_waits &= again;
                if retry.is_some() {
                    self.wills.retry = retry;
                }
            }
            Change::WaitsForTurn { will, to } => {
                self.will_pass_goes_on(to)?;
                self.wills.wide.push_back(will);
                self.receipts.will_waits = false;
            }
            Change::Wait { will, retry } => {
                // For the one whose turn it is, the pass keeps its place.
                if self.wills.read.take().is_none_or(|read| !read.turn) {
                    self.wills.after = Some(just_before(will));
                }
                self.wills.waits = true;
                self.receipts.will_waits = true;
                self.wills.deferred = Some((will, WillDeferredReason::ReceiptCapacity));
                if retry.is_some() {
                    self.wills.retry = retry;
                }
            }
            Change::Submit {
                mut flight,
                claims,
                message,
                to,
            } => {
                self.will_pass_goes_on(to)?;
                self.receipts.will_waits = false;
                let wide = flight.receivers >= MIN_WIDE_TARGETS;
                self.wide_admissions += usize::from(wide);
                self.message_went(wide);
                // It takes its place among the retained commands: one kept
                // since before it does not come back over it. One that is not
                // retained is only a later message of its client.
                if flight.retain {
                    (self.pubsub.retained).admitted_behind(&flight.in_flight, &flight.topic);
                } else if flight.received {
                    let operation = flight.in_flight.operation;
                    (self.pubsub.retained).awaits_later(flight.source, &flight.topic, operation);
                }
                if let Some(queue) = flight.queue.take() {
                    self.apply_queue(flight.in_flight.operation, *queue);
                }
                let Unclaimed { read, kept } = &flight.unclaimed;
                if !read.is_empty() {
                    let sessions = read.iter().map(|target| target.session);
                    self.pubsub.open_stored(flight.publication, sessions);
                }
                if !claims.is_empty() || !kept.is_empty() {
                    let (payload, expiry, properties) = *message;
                    let message = (flight.topic.clone(), payload, expiry, properties);
                    let operation = flight.in_flight.operation;
                    self.apply_claims(operation, flight.publication, claims, kept, message)?;
                }
                self.wills.flights.push(flight);
                self.wills.deferred = None;
            }
            Change::Await {
                operation,
                phase,
                resolution,
                armed,
            } => {
                let flight = self.wills.of_mut(operation)?;
                (flight.in_flight).still_unknown(phase, resolution, armed);
            }
            Change::Done {
                finished,
                deferred,
                waits,
                retry,
            } => {
                let flight = self.wills.leaves(finished.operation)?;
                self.wide_admissions -= usize::from(flight.receivers >= MIN_WIDE_TARGETS);
                self.settle_queue(flight.in_flight.operation, !deferred);
                self.retained_decided(flight.in_flight.operation, !deferred);
                let Unclaimed { read, kept } = &flight.unclaimed;
                self.pubsub
                    .close_stored(flight.publication, read.iter().map(|to| to.session));
                match waits {
                    Some(Waits::Receipts) => {
                        self.wills.receipts = true;
                        if flight.released.receipts != self.wills.released.receipts {
                            self.will_receipts_released();
                        }
                    }
                    Some(Waits::Stored) => {
                        self.wills.stored = true;
                        if flight.released.stored != self.wills.released.stored {
                            self.will_stored_released();
                        }
                    }
                    None => {}
                }
                if retry.is_some() {
                    self.wills.retry = retry;
                }
                if deferred {
                    self.wills.deferred = Some((flight.will, WillDeferredReason::StoreRefusal));
                }
                self.stored_qos0_answered(flight.at_qos0(), !deferred);
                if !deferred {
                    self.stored_targets_committed(
                        flight.publication,
                        read.iter().map(|to| (to.session, to.revision)),
                    );
                    // A retained Will cleared or replaced a retained value;
                    // one stored for nobody returned its own room.
                    if flight.retain || flight.receivers == 0 {
                        self.will_stored_released();
                    }
                }
                for &keep in kept {
                    self.kept_answered(finished.operation, flight.publication, keep, !deferred);
                }
                self.remember_finished(finished)?;
            }
            Change::Retry => {
                self.wills.retry = None;
                self.wills.rescan = true;
                self.wills.waits = false;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod behind_retained;
#[cfg(test)]
mod beside_publications;
#[cfg(test)]
mod capacity_wake;
#[cfg(test)]
mod ends;
#[cfg(test)]
mod pages;
#[cfg(test)]
mod passes;
#[cfg(test)]
mod route_wake;
#[cfg(test)]
mod unanswered;
#[cfg(test)]
mod waits;
#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::command::StartupNonce;
    use crate::contract::effects::{SubmitBlock, SubmitResult};
    use crate::contract::ids::LogicalTime;
    use crate::contract::outcome::{EpochOpened, EpochOpening, OpeningOutcome, OpeningReply};
    use crate::contract::pubsub::SubscriptionOptions;
    use crate::contract::session::{SessionAction, SessionChange, SessionExpiry};
    use crate::contract::will::WillSpec;
    use alloc::vec::Vec;

    const TURN: TurnGrant = TurnGrant {
        work_limit: WorkUnits::new(100_000),
    };
    struct Taking(Vec<(EffectId, Effect)>);
    impl EffectSink for Taking {
        fn offer<'o>(
            &mut self,
            offer: crate::contract::effects::EffectOffer<'o>,
        ) -> crate::contract::effects::SubmitDecision<'o> {
            offer.submit_with(|effect: crate::contract::effects::OwnedEffect| -> crate::contract::effects::SubmitResult {
            self.0.push(effect.into_parts());
            SubmitResult::Accepted
        })
        }
    }
    fn nz(value: u32) -> NonZeroU32 {
        NonZeroU32::new(value).unwrap()
    }
    fn bytes(value: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(value, 128).unwrap()
    }
    fn apply(owner: &mut Owner, input: Input) -> Vec<(EffectId, Effect)> {
        let result = owner.step_checked(input, TURN);
        assert!(matches!(result, StepOutcome::Applied { .. }), "{result:?}");
        let mut sink = Taking(Vec::new());
        owner.dispatch(&mut sink);
        sink.0
    }
    fn world() -> Owner {
        let incarnation = StoreIncarnation::new(1);
        let epoch = RunEpoch::new(2);
        let mut opening = EpochOpening::new(incarnation, StartupNonce::new([8; 16]));
        let command = opening.submit(RunEpoch::new(1)).unwrap();
        let _ = opening
            .observe(OpeningReply {
                command,
                outcome: OpeningOutcome::Committed(EpochOpened { incarnation, epoch }),
            })
            .unwrap();
        let mut authority =
            OwnerAuthority::from_grant(opening.hand_over().unwrap(), nz(1)).unwrap();
        let outbox = authority
            .create_outbox(
                LogicalOwnerId::new(4),
                NonZeroUsize::new(32).unwrap(),
                nz(8),
            )
            .unwrap();
        let mut owner = Owner::new(
            OwnerConfig {
                max_sessions: nz(24),
                max_routes: nz(24),
                max_exchanges: nz(8),
                max_deliveries: nz(8),
                session_qos2_exchanges: NonZeroU32::MAX,
                account: AccountId::new(1),
                outgoing_bytes: 1 << 26,
                payload_bytes: PayloadBytes::new(1024),
                resolution_delay: LogicalDuration::new(1),
                retained_operations: nz(32),
                remembered_connections: nz(4),
                filter_key: FilterKey::new([7; 16]),
            },
            outbox,
        )
        .unwrap();
        let mut facts = Vec::new();
        facts.push(RecoveredFact::Epoch { incarnation, epoch });
        facts.push(RecoveredFact::Limits {
            max_targets_per_admission: 16,
            max_topic_bytes: 128,
            max_payload_bytes: PayloadBytes::new(128),
        });
        facts.push(RecoveredFact::RouteTable {
            revision: Revision::new(0),
        });
        for target in 1..=2 {
            facts.push(RecoveredFact::Route {
                topic: bytes(b"atelier/#"),
                target: SessionId::new(target),
                target_revision: Revision::new(1),
                max_qos: Qos::AtLeastOnce,
                options: if target == 2 {
                    SubscriptionOptions::from_bits(4).unwrap()
                } else {
                    SubscriptionOptions::DEFAULT
                },
                identifier: None,
            });
        }
        for (target, client_id) in [(1, b"dashboard".as_slice()), (2, b"capteur".as_slice())] {
            facts.push(RecoveredFact::Session {
                session: SessionId::new(target),
                client_id: bytes(client_id),
                revision: Revision::new(1),
                expiry: SessionExpiry::Never,
                opened_by: None,
                detached: None,
                owner: None,
            });
        }
        assert!(
            apply(
                &mut owner,
                Input::Recovery {
                    facts: BoundedVec::from_slice(&facts, facts.len()).unwrap(),
                    last: true
                }
            )
            .is_empty()
        );
        owner
    }
    fn intent(sequence: u64) -> WillIntent {
        WillIntent {
            id: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(4),
                OperationSeq::new(sequence),
            ),
            session: SessionId::new(99),
            client_id: bytes(b"capteur"),
            owner: None,
            spec: WillSpec {
                retain: false,
                qos: crate::contract::packet::Qos::AtLeastOnce,
                topic: bytes(b"atelier/capteur/status"),
                payload: bytes(b"offline"),
                properties: Default::default(),
            },
            state: crate::contract::will::WillState::Due(0),
        }
    }
    fn page(owner: &mut Owner, value: &WillIntent) -> Vec<(EffectId, Effect)> {
        let read = apply(owner, Input::DiscoverWills);
        assert!(matches!(read.as_slice(), [(_, Effect::LoadWills { .. })]));
        apply(
            owner,
            Input::WillPage {
                effect: read[0].0,
                items: BoundedVec::from_slice(core::slice::from_ref(value), 1).unwrap(),
                next: None,
                next_due: None,
            },
        )
    }
    fn submitted(effects: &[(EffectId, Effect)]) -> (EffectId, OperationId, CommitFacts) {
        let (effect, Effect::Persist { command }) = &effects[0] else {
            panic!("Will admission expected");
        };
        let Recipe::WillPublication(value) = command.recipe.get() else {
            panic!("wrong recipe");
        };
        (
            *effect,
            value.operation,
            CommitFacts::WillPublished {
                will: value.will,
                publication: value.publication,
            },
        )
    }
    /// A Will is published only if its owner may write its topic when it
    /// fires (record 0081): otherwise it is consumed, published to nobody,
    /// its retained copy not written. A topic reserved for the broker is
    /// refused whatever the policy.
    #[test]
    fn will_owner_without_write_not_published() {
        struct WritesOnly(&'static [u8]);
        impl crate::contract::access::AccessCheck for WritesOnly {
            fn can_read(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                true
            }
            fn can_write(&self, principal: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                principal == Some(self.0)
            }
            fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                true
            }
        }
        for (owner_name, topic, retain, published) in [
            (&b"writer"[..], &b"atelier/capteur/status"[..], false, true),
            (b"other", b"atelier/capteur/status", false, false),
            (b"writer", b"atelier/capteur/status", true, true),
            (b"other", b"atelier/capteur/status", true, false),
            (b"writer", b"$SYS/capteur", false, false),
        ] {
            let mut owner = world();
            owner.set_access(alloc::sync::Arc::new(WritesOnly(b"writer")));
            let mut value = intent(9);
            value.owner = Some(bytes(owner_name));
            value.spec.topic = bytes(topic);
            value.spec.retain = retain;
            let effects = page(&mut owner, &value);
            let (_, Effect::Persist { command }) = &effects[0] else {
                panic!("the Will is consumed in every case");
            };
            let Recipe::WillPublication(publication) = command.recipe.get() else {
                panic!("wrong recipe");
            };
            let targets = usize::from(topic.starts_with(b"atelier/"));
            assert_eq!(
                publication.targets.len(),
                if published { targets } else { 0 },
                "{owner_name:?} {topic:?} retain {retain}"
            );
            assert_eq!(
                publication.live_retain.is_some(),
                retain && published,
                "{owner_name:?} {topic:?} retain {retain}"
            );
        }
    }

    /// A Will whose owner no listener admits any longer (a user a reload
    /// removed) is consumed and published to nobody, whatever its write
    /// right; an admitted owner's Will is published.
    #[test]
    fn will_of_an_owner_admitted_nowhere_not_published() {
        struct Removed(&'static [u8]);
        impl crate::contract::access::AccessCheck for Removed {
            fn can_read(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                true
            }
            fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                true
            }
            fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                true
            }
            fn admits(&self, principal: Option<&[u8]>) -> bool {
                principal != Some(self.0)
            }
        }
        for (owner_name, published) in [(&b"kept"[..], true), (b"gone", false)] {
            let mut owner = world();
            owner.set_access(alloc::sync::Arc::new(Removed(b"gone")));
            let mut value = intent(9);
            value.owner = Some(bytes(owner_name));
            let effects = page(&mut owner, &value);
            let (_, Effect::Persist { command }) = &effects[0] else {
                panic!("the Will is consumed in every case");
            };
            let Recipe::WillPublication(publication) = command.recipe.get() else {
                panic!("wrong recipe");
            };
            assert_eq!(publication.targets.is_empty(), !published, "{owner_name:?}");
        }
    }

    /// A Will at QoS 0 whose connected receiver was chosen before a reload,
    /// and whose commit is known after it: it is judged by the new rules.
    #[test]
    fn a_qos0_will_chosen_before_a_reload_is_judged_again() {
        struct Nobody;
        impl crate::contract::access::AccessCheck for Nobody {
            fn can_read(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                false
            }
            fn can_write(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                true
            }
            fn covers(&self, _: Option<&[u8]>, _: &[u8], _: &[u8]) -> bool {
                false
            }
        }
        for revoked in [false, true] {
            let mut owner = world();
            let connection = ConnectionGeneration::new(20);
            apply(
                &mut owner,
                Input::ConnectionSettings {
                    connection,
                    receive_maximum: 8,
                    maximum_packet_size: 4096,
                },
            );
            apply(
                &mut owner,
                Input::Packet {
                    connection,
                    ingress_order: 1,
                    packet: InboundPacket::ConnectResume {
                        client_id: bytes(b"dashboard"),
                    },
                },
            );
            let mut value = intent(9);
            value.spec.qos = Qos::AtMostOnce;
            let (effect, operation, facts) = submitted(&page(&mut owner, &value));
            if revoked {
                owner.set_access(alloc::sync::Arc::new(Nobody));
            }
            let mut effects = apply(
                &mut owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                },
            );
            let mut sent = 0;
            let mut drops = Vec::new();
            while let Some((_, effect)) = effects.pop() {
                match effect {
                    Effect::Continue { continuation } => {
                        let next = Input::Continue {
                            continuation,
                            budget: WorkUnits::new(100),
                        };
                        effects.extend(apply(&mut owner, next));
                    }
                    Effect::EmitQos0 { .. } => sent += 1,
                    Effect::Qos0Dropped { reason, target, .. } => {
                        drops.push((reason.code(), target));
                    }
                    _ => {}
                }
            }
            let target = Some(SessionId::new(1));
            let expected = if revoked {
                (0, alloc::vec![("access_revoked", target)])
            } else {
                (1, Vec::new())
            };
            assert_eq!((sent, drops), expected, "revoked: {revoked}");
        }
    }

    /// While a policy reload holds the Wills, no read of the inventory
    /// starts and a page read before the hold is answered "again" without
    /// a publication; once released, the same Will is read and published.
    #[test]
    fn a_held_owner_publishes_no_will_until_released() {
        let mut owner = world();
        let value = intent(9);
        let read = apply(&mut owner, Input::DiscoverWills);
        let [(effect, Effect::LoadWills { .. })] = read.as_slice() else {
            panic!("a read of the inventory: {read:?}");
        };
        // The page in flight when the reload begins.
        owner.set_will_gated(true);
        let answered = apply(
            &mut owner,
            Input::WillPage {
                effect: *effect,
                items: BoundedVec::from_slice(core::slice::from_ref(&value), 1).unwrap(),
                next: None,
                next_due: None,
            },
        );
        assert!(
            answered.is_empty(),
            "a Will was planned while held: {answered:?}"
        );
        assert!(!owner.will_discovery_startable());
        assert!(owner.will_discovery_owed(), "the held Will was forgotten");
        assert!(apply(&mut owner, Input::DiscoverWills).is_empty());
        owner.set_will_gated(false);
        assert!(owner.will_discovery_startable());
        let effects = page(&mut owner, &value);
        submitted(&effects);
    }

    /// A committed Will owes a scan to the sessions it stores a delivery
    /// for, and to no other: a Will that matches no subscriber marks no
    /// session; one that matches `dashboard` (`capteur` subscribes with
    /// No Local) marks `dashboard` only.
    #[test]
    fn a_committed_will_marks_only_its_targets() {
        for (topic, owed) in [
            (b"elsewhere/status".as_slice(), Vec::new()),
            (
                b"atelier/capteur/status".as_slice(),
                alloc::vec![SessionId::new(1)],
            ),
        ] {
            let mut owner = world();
            let mut value = intent(9);
            value.spec.topic = bytes(topic);
            let effects = page(&mut owner, &value);
            let (effect, operation, facts) = submitted(&effects);
            apply(
                &mut owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                },
            );
            assert!(!owner.will_operation_is_live(operation));
            assert_eq!(
                owner
                    .pubsub
                    .discovery_owed
                    .iter()
                    .copied()
                    .collect::<Vec<_>>(),
                owed,
                "the sessions a Will to {topic:?} owes a scan"
            );
        }
    }
    /// The commit of a Will visits each of its targets
    /// (`stored_targets_committed`): the turn pays for them. With the same
    /// owner, a grant enough for a commit with one target refuses one with
    /// a wide fan-out, `NeedCapacity(Work)`, before any change, and hands
    /// the result back intact; a grant for all of them applies it.
    #[test]
    fn a_committed_will_charges_its_targets_to_the_turn() {
        let mut owner = world();
        let mut value = intent(9);
        value.spec.topic = bytes(b"atelier/capteur/status");
        let effects = page(&mut owner, &value);
        let (effect, operation, facts) = submitted(&effects);
        let input = || Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
        };
        owner.wills.flights[0].receivers = 1;
        let grant = TurnGrant {
            work_limit: owner.cost(&input()),
        };
        owner.wills.flights[0].receivers = 1024;
        match owner.step_checked(input(), grant) {
            StepOutcome::NeedCapacity {
                input: back, need, ..
            } => {
                assert_eq!(need.resource, Resource::Work);
                assert_eq!(back, input(), "the result came back changed");
            }
            other => panic!("a wide fan-out ran on the grant of one target: {other:?}"),
        }
        assert!(
            owner.will_operation_is_live(operation),
            "the flight was taken"
        );
        apply(&mut owner, input());
        assert!(!owner.will_operation_is_live(operation));
    }
    #[test]
    fn pending_will_admits_after_source_cleanup_without_a_fabricated_exchange() {
        let mut owner = world();
        let value = intent(9);
        let effects = page(&mut owner, &value);
        let (_, operation, _) = submitted(&effects);
        let Effect::Persist { command } = &effects[0].1 else {
            panic!();
        };
        let Recipe::WillPublication(publication) = command.recipe.get() else {
            panic!();
        };
        assert_eq!(publication.will, value.id);
        assert_eq!(
            publication.targets.len(),
            1,
            "no_local_must_compare_frozen_client_id_after_source_cleanup"
        );
        assert_eq!(publication.targets.as_slice()[0].session, SessionId::new(1));
        assert_eq!(publication.costs.exchange_slots, ExchangeSlots::ZERO);
        assert_eq!(publication.costs.references, References::new(1));
        assert_eq!(command.payload.as_ref().unwrap().as_slice(), b"offline");
        assert!(
            owner.slots.is_empty(),
            "will_must_not_create_an_inbound_exchange"
        );
        assert!(owner.will_operation_is_live(operation));
        assert!(effects.iter().all(|(_, effect)| !matches!(
            effect,
            Effect::EmitFrame { .. } | Effect::EmitPublish { .. }
        )));
    }
    #[test]
    fn will_unknown_result_resolves_the_same_operation_and_consumes_once() {
        let mut owner = world();
        let effects = page(&mut owner, &intent(9));
        let (effect, operation, facts) = submitted(&effects);
        assert!(
            apply(
                &mut owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
                }
            )
            .is_empty()
        );
        assert!(
            apply(&mut owner, Input::DiscoverWills).is_empty(),
            "unknown_will_admission_must_not_restart"
        );
        let (_, deadline) = owner.will_dispatch().unwrap();
        let retry = apply(
            &mut owner,
            Input::Deadline {
                token: deadline,
                now: LogicalTime::new(100),
            },
        );
        let (resolve, repeated) = retry
            .iter()
            .find_map(|(effect, value)| match value {
                Effect::ResolveAndFence { operation } => Some((*effect, *operation)),
                _ => None,
            })
            .expect("will_resolution_missing_for_unknown_admission");
        assert_eq!(
            repeated, operation,
            "will_resolution_changed_operation_identity"
        );
        assert_eq!(
            retry[0].0, resolve,
            "will_resolution_deadline_preceded_submission"
        );
        assert!(owner.deadline_is_live(owner.will_dispatch().unwrap().1));
        assert!(
            apply(
                &mut owner,
                Input::StoreResult {
                    effect: resolve,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(facts))
                }
            )
            .is_empty()
        );
        assert!(!owner.will_status().admission_pending);
        assert!(
            apply(
                &mut owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::Committed(facts))
                }
            )
            .is_empty(),
            "duplicate_will_result_readmitted"
        );
        assert_eq!(
            owner
                .finished
                .iter()
                .filter(|done| done.operation == operation)
                .count(),
            1
        );
    }
    /// An undecided answer of a Will already undecided is a self-transition
    /// that changes no deadline and no resolution: it is absorbed.
    #[test]
    fn a_repeated_undecided_will_answer_is_absorbed() {
        let mut owner = world();
        let effects = page(&mut owner, &intent(9));
        let (effect, operation, _) = submitted(&effects);
        let undecided = || Input::StoreResult {
            effect,
            operation,
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
        };
        assert!(apply(&mut owner, undecided()).is_empty());
        assert!(!owner.last_step_absorbed(), "the Will becomes undecided");
        let flights = owner.wills.flights.clone();
        assert_eq!(flights[0].in_flight.phase, CommandPhase::Indeterminate);
        let dispatch = owner.will_dispatch();
        assert!(apply(&mut owner, undecided()).is_empty());
        assert!(owner.last_step_absorbed(), "the copy changes nothing");
        assert!(!owner.last_step_may_unblock_work());
        assert_eq!(owner.wills.flights, flights);
        assert_eq!(owner.will_dispatch(), dispatch);
        assert!(owner.will_operation_is_live(operation));
    }
    #[test]
    fn an_old_page_cannot_create_a_second_admission_after_its_result() {
        let mut owner = world();
        let value = intent(9);
        let read = apply(&mut owner, Input::DiscoverWills)[0].0;
        let effects = apply(
            &mut owner,
            Input::WillPage {
                effect: read,
                items: BoundedVec::from_slice(core::slice::from_ref(&value), 1).unwrap(),
                next: None,
                next_due: None,
            },
        );
        let (effect, operation, facts) = submitted(&effects);
        let _ = apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
            },
        );
        assert!(
            apply(
                &mut owner,
                Input::WillPage {
                    effect: read,
                    items: BoundedVec::from_slice(&[value], 1).unwrap(),
                    next: None,
                    next_due: None,
                }
            )
            .is_empty(),
            "stale_will_page_created_admission"
        );
    }
    #[test]
    fn fanout_refusal_keeps_the_durable_intent_and_advances_the_bounded_cursor() {
        let mut owner = world();
        owner.routes.as_mut_slice()[1].options = SubscriptionOptions::DEFAULT;
        owner.limits.as_mut().unwrap().max_targets = 1;
        let value = intent(9);
        let read = apply(&mut owner, Input::DiscoverWills)[0].0;
        let deferred = apply(
            &mut owner,
            Input::WillPage {
                effect: read,
                items: BoundedVec::from_slice(core::slice::from_ref(&value), 1).unwrap(),
                next: Some(value.id),
                next_due: None,
            },
        );
        assert!(
            matches!(deferred.as_slice(), [(_, Effect::ArmDeadline { .. })]),
            "the deferred Will has its retry deadline: {deferred:?}"
        );
        assert_eq!(
            owner.will_status().deferred,
            Some((value.id, WillDeferredReason::Fanout)),
            "will_fanout_was_truncated_or_dropped"
        );
        assert!(
            matches!(apply(&mut owner, Input::DiscoverWills).as_slice(), [(_, Effect::LoadWills { after: Some(after), .. })] if *after == value.id)
        );
    }
    #[test]
    fn empty_will_inventory_has_no_self_rearming_busy_loop() {
        let mut owner = world();
        let read = apply(&mut owner, Input::DiscoverWills)[0].0;
        assert!(
            apply(
                &mut owner,
                Input::WillPage {
                    effect: read,
                    items: BoundedVec::with_capacity(0).unwrap(),
                    next: None,
                    next_due: None,
                }
            )
            .is_empty()
        );
        assert!(!owner.will_status().reading);
        assert_eq!(owner.will_status().deferred, None);
        assert!(!owner.will_discovery_owed());
        assert!(
            apply(&mut owner, Input::DiscoverWills).is_empty(),
            "an inventory read to its end owes no other"
        );
    }
    #[test]
    fn certain_will_refusal_does_not_mean_the_intent_is_cancelled() {
        let mut owner = world();
        let effects = page(&mut owner, &intent(9));
        let (effect, operation, _) = submitted(&effects);
        let refused = apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    RejectReason::CapacityExceeded(Resource::References),
                )),
            },
        );
        assert_eq!(
            owner.will_status().deferred,
            Some((intent(9).id, WillDeferredReason::StoreRefusal))
        );
        apply(
            &mut owner,
            Input::Deadline {
                token: armed(&refused).unwrap(),
                now: LogicalTime::new(100),
            },
        );
        let next = page(&mut owner, &intent(9));
        let (_, next_operation, _) = submitted(&next);
        assert!(
            next_operation > operation,
            "only_certain_refusal_allows_a_new_will_admission_operation"
        );
    }
    /// The deadline the step's effects arm, if any.
    fn armed(effects: &[(EffectId, Effect)]) -> Option<DeadlineToken> {
        effects.iter().find_map(|(_, effect)| match effect {
            Effect::ArmDeadline { token, .. } => Some(*token),
            _ => None,
        })
    }
    /// The Will admission of `operation` left undecided, then fenced by its
    /// resolution: certain never to execute. The effects of the fence's
    /// step.
    fn fence(
        owner: &mut Owner,
        effect: EffectId,
        operation: OperationId,
    ) -> Vec<(EffectId, Effect)> {
        assert!(
            apply(
                owner,
                Input::StoreResult {
                    effect,
                    operation,
                    reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                },
            )
            .is_empty()
        );
        let (_, deadline) = owner.will_dispatch().unwrap();
        let resolve = apply(
            owner,
            Input::Deadline {
                token: deadline,
                now: LogicalTime::new(100),
            },
        )
        .iter()
        .find_map(|(effect, value)| {
            matches!(value, Effect::ResolveAndFence { .. }).then_some(*effect)
        })
        .expect("the undecided Will is resolved");
        apply(
            owner,
            Input::StoreResult {
                effect: resolve,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(RejectReason::Fenced)),
            },
        )
    }
    /// A Will admission refused for `reason`, then its reissue: the owner
    /// keeps the owed Will, reads nothing before the retry deadline it
    /// armed (no busy loop on a failing medium or a full store), reads it
    /// again at that deadline and admits it under a fresh operation. Each
    /// refusal leaves exactly one deadline; the commit leaves none and owes
    /// no further read.
    fn refused_then_published(refusals: &[Option<RejectReason>]) {
        let mut owner = world();
        let value = intent(9);
        let mut effects = page(&mut owner, &value);
        let mut operations = Vec::new();
        for refusal in refusals {
            let (effect, operation, _) = submitted(&effects);
            operations.push(operation);
            let refused = match refusal {
                None => fence(&mut owner, effect, operation),
                Some(reason) => apply(
                    &mut owner,
                    Input::StoreResult {
                        effect,
                        operation,
                        reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(*reason)),
                    },
                ),
            };
            assert!(!owner.will_operation_is_live(operation));
            let retry = armed(&refused).unwrap_or_else(|| {
                panic!("the refused Will ({refusal:?}) is forgotten: {refused:?}")
            });
            assert!(owner.deadline_is_live(retry));
            assert!(
                apply(&mut owner, Input::DiscoverWills).is_empty(),
                "the owed Will is read again before its retry deadline"
            );
            assert!(
                apply(
                    &mut owner,
                    Input::Deadline {
                        token: retry,
                        now: LogicalTime::new(200),
                    },
                )
                .is_empty()
            );
            assert!(!owner.deadline_is_live(retry));
            effects = page(&mut owner, &value);
        }
        let (effect, operation, facts) = submitted(&effects);
        assert!(
            operations.iter().all(|earlier| operation > *earlier),
            "issued again under a fresh operation"
        );
        let committed = apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
            },
        );
        assert_eq!(armed(&committed), None);
        assert_eq!(owner.will_status().deferred, None);
        assert!(!owner.will_status().admission_pending);
        assert!(
            apply(&mut owner, Input::DiscoverWills).is_empty(),
            "a published Will owes no further read"
        );
        operations.push(operation);
        assert_eq!(
            owner
                .finished
                .iter()
                .filter(|done| operations.contains(&done.operation)
                    && done.phase == CommandPhase::Consumed)
                .count(),
            1,
            "the Will is published once"
        );
    }
    /// A fenced Will publication never executed, and the Will is still
    /// owed (MQTT-3.1.2-8, ADR 0034): it is issued again one resolution
    /// delay later, under a fresh operation, and published once (ADR 0071).
    #[test]
    fn a_fenced_will_publication_is_issued_again_after_the_delay_and_published_once() {
        refused_then_published(&[None]);
    }
    #[test]
    fn a_will_publication_fenced_twice_is_published_once_on_its_third_issue() {
        refused_then_published(&[None, None]);
    }
    /// A decided capacity refusal certainly admitted nothing: the Will is
    /// read again after a bounded delay, not at once and not only at the
    /// next restart.
    #[test]
    fn a_will_refused_for_capacity_is_retried_after_a_bounded_delay_and_published_once() {
        refused_then_published(&[Some(RejectReason::CapacityExceeded(Resource::References))]);
    }
    #[test]
    fn will_open_waits_for_known_installation_and_closed_transport_keeps_its_disposition() {
        let mut owner = world();
        let connection = ConnectionGeneration::new(30);
        let effects = apply(
            &mut owner,
            Input::OpenSessionWillAt {
                owner: None,
                connection,
                client_id: bytes(b"new-sensor"),
                clean_start: false,
                expiry: SessionExpiry::OnDisconnect,
                now: 10,
                will: Some(intent(9).spec),
            },
        );
        assert!(
            effects
                .iter()
                .all(|(_, effect)| !matches!(effect, Effect::EmitFrame { .. })),
            "connack_before_durable_will_install"
        );
        let effect = effects[0].0;
        let operation = owner.lifecycle_dispatch().unwrap().0;
        assert!(matches!(
            owner.lifecycle_action(),
            Some(SessionAction::OpenWillAt { will: Some(_), .. })
        ));
        let _ = apply(&mut owner, Input::ConnectionClosed { connection });
        let known = apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::SessionLifecycle(
                    SessionChange::Opened {
                        session: SessionId::new(3),
                        revision: Revision::new(1),
                        session_present: false,
                        expiry: SessionExpiry::OnDisconnect,
                        retired: None,
                        route_revision: Revision::new(0),
                        cancelled: Default::default(),
                    },
                ))),
            },
        );
        assert!(
            matches!(known.as_slice(), [(_, Effect::SessionChanged { .. })]),
            "closed_open_invented_will_close_or_success_connack"
        );
        assert!(
            owner
                .sessions
                .as_slice()
                .iter()
                .find(|s| s.id == SessionId::new(3))
                .unwrap()
                .will_managed
        );
        let end = apply(
            &mut owner,
            Input::EndSessionWill {
                connection: ConnectionKey {
                    session: SessionId::new(3),
                    generation: connection,
                },
                opened_by: Some(operation),
                expiry: SessionExpiry::OnDisconnect,
                observed_at: 11,
                publish: false,
            },
        );
        assert!(
            matches!(&end[0].1, Effect::Persist { command } if matches!(command.recipe.get(), Recipe::SessionLifecycle(crate::contract::session::SessionLifecycle { action: SessionAction::EndWill { publish: false, guard, .. }, .. }) if guard.opened_by == Some(operation))),
            "normal_close_lost_captured_disposition"
        );
    }
    #[test]
    fn an_old_will_close_cannot_cancel_a_new_attachment() {
        let mut owner = world();
        let session = &mut owner.sessions.as_mut_slice()[0];
        session.opened_by = Some(intent(10).id);
        session.connection = Some(ConnectionGeneration::new(30));
        session.will_managed = true;
        assert!(
            apply(
                &mut owner,
                Input::EndSessionWill {
                    connection: ConnectionKey {
                        session: SessionId::new(1),
                        generation: ConnectionGeneration::new(29)
                    },
                    opened_by: Some(intent(9).id),
                    expiry: SessionExpiry::OnDisconnect,
                    observed_at: 11,
                    publish: true
                }
            )
            .is_empty(),
            "old_close_affected_new_will_attachment"
        );
    }
    #[test]
    fn will_admission_reserves_all_effects_before_drawing_any_identity_or_losing_the_page() {
        let mut owner = world();
        let read = apply(&mut owner, Input::DiscoverWills)[0].0;
        let value = intent(9);
        let input = Input::WillPage {
            effect: read,
            items: BoundedVec::from_slice(&[value], 1).unwrap(),
            next: None,
            next_due: None,
        };
        let counters = owner.counters;
        let revision = owner.revision;
        let status = owner.will_status();
        let reserved = owner
            .outbox
            .reserve(NonZeroUsize::new(owner.outbox.free_slots() - 1).unwrap())
            .unwrap();
        let outcome = owner.step(input, TURN);
        let StepOutcome::NeedCapacity { input, need, .. } = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(need.resource, Resource::EffectSlots);
        assert_eq!(
            owner.counters, counters,
            "will_reservation_refusal_burned_identity"
        );
        assert_eq!(owner.revision, revision);
        assert_eq!(
            owner.will_status(),
            status,
            "will_reservation_refusal_lost_pending_read"
        );
        owner.outbox.release(reserved).unwrap();
        let effects = apply(&mut owner, input);
        assert!(matches!(
            effects.as_slice(),
            [(_, Effect::Persist { .. }), (_, Effect::ArmDeadline { .. })]
        ));
    }
    /// A Will page admits its publication only with room for the answer of
    /// its `Persist` (`ReplyRoom`), as a PUBLISH does: without it the page is
    /// handed back, nothing drawn and the read kept, to wait for the
    /// disposition of an answer. The room of the session commands
    /// (`PersistRoom`) is not its own.
    #[test]
    fn a_will_page_waits_for_room_for_the_answer_of_its_persist() {
        let mut owner = world();
        let read = apply(&mut owner, Input::DiscoverWills)[0].0;
        let page = || Input::WillPage {
            effect: read,
            items: BoundedVec::from_slice(&[intent(9)], 1).unwrap(),
            next: None,
            next_due: None,
        };
        let counters = owner.counters;
        let status = owner.will_status();
        owner.set_persist_room(PersistRoom { free: 0 });
        owner.set_reply_room(ReplyRoom { free: 0 });
        let outcome = owner.step(page(), TURN);
        let StepOutcome::NeedCapacity { need, .. } = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(
            (need.resource, need.wake),
            (Resource::ResultSlots, WakeCondition::ResourceReleased)
        );
        assert_eq!(
            owner.counters, counters,
            "will_persist_refusal_drew_an_identity"
        );
        assert_eq!(
            owner.will_status(),
            status,
            "will_persist_refusal_lost_the_read"
        );
        owner.set_reply_room(ReplyRoom { free: 1 });
        let effects = apply(&mut owner, page());
        assert!(matches!(
            effects.as_slice(),
            [(_, Effect::Persist { .. }), (_, Effect::ArmDeadline { .. })]
        ));
    }
    #[test]
    fn will_receipt_hole_blocks_retirement_and_known_result_closes_its_identity_spaces() {
        use crate::contract::receipts::ReceiptCollectionReply;
        let mut owner = world();
        let registration = apply(&mut owner, Input::MaintainReceipts);
        let (registration_effect, Effect::CollectReceipts { collection }) = registration[0] else {
            panic!();
        };
        let _ = apply(
            &mut owner,
            Input::ReceiptsCollected {
                effect: registration_effect,
                collection,
                reply: ReceiptCollectionReply::Applied {
                    closure: collection.closure,
                    removed: 0,
                    retained: 0,
                    more: false,
                },
            },
        );
        let effects = page(&mut owner, &intent(9));
        let (effect, operation, facts) = submitted(&effects);
        let (_, span, holes) = owner.receipt_status().unwrap();
        assert_eq!(
            (span, holes),
            (1, 1),
            "unknown_will_result_was_prematurely_consumed"
        );
        owner.receipts.test_request_sweep();
        let maintenance = apply(&mut owner, Input::MaintainReceipts);
        let (maintenance_effect, Effect::CollectReceipts { collection }) = maintenance[0] else {
            panic!();
        };
        assert_eq!(
            collection.closure.through,
            OperationSeq::new(0),
            "closure_crossed_unknown_will"
        );
        let _ = apply(
            &mut owner,
            Input::ReceiptsCollected {
                effect: maintenance_effect,
                collection,
                reply: ReceiptCollectionReply::Applied {
                    closure: collection.closure,
                    removed: 0,
                    retained: 1,
                    more: false,
                },
            },
        );
        let _ = apply(
            &mut owner,
            Input::StoreResult {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
            },
        );
        assert_eq!(owner.receipt_status().unwrap().2, 0);
        owner.receipts.test_request_sweep();
        let maintenance = apply(&mut owner, Input::MaintainReceipts);
        let (_, Effect::CollectReceipts { collection }) = maintenance[0] else {
            panic!();
        };
        assert_eq!(collection.closure.through, operation.sequence());
        assert_eq!(
            collection.closure.publication_through,
            PublicationSeq::new(1),
            "will_publication_identity_not_protected_after_collection"
        );
        assert_eq!(
            collection.closure.payload_through,
            PayloadSeq::new(1),
            "will_payload_identity_not_protected_after_collection"
        );
    }
    struct ControlsOnly {
        taken: Vec<(EffectId, Effect)>,
        refuse_persist: bool,
    }
    impl EffectSink for ControlsOnly {
        fn offer<'o>(
            &mut self,
            offer: crate::contract::effects::EffectOffer<'o>,
        ) -> crate::contract::effects::SubmitDecision<'o> {
            offer.submit_with(|effect: crate::contract::effects::OwnedEffect| -> crate::contract::effects::SubmitResult {
            let refusal = match effect.effect() {
                Effect::EmitFrame { .. } => Some(SubmitBlock::TransportBackpressure),
                Effect::Persist { .. } if self.refuse_persist => Some(SubmitBlock::QueueFull),
                _ => None,
            };
            if let Some(reason) = refusal {
                SubmitResult::NotSubmitted { effect, reason }
            } else {
                self.taken.push(effect.into_parts());
                SubmitResult::Accepted
            }
        })
        }
    }
    fn block_network_head(owner: &mut Owner) -> EffectId {
        let id = EffectId {
            epoch: owner.epoch,
            owner: owner.id,
            sequence: draw(&mut owner.counters.effect, EffectSeq::checked_next).unwrap(),
        };
        let reservation = owner.outbox.reserve(NonZeroUsize::new(1).unwrap()).unwrap();
        owner
            .outbox
            .publish(
                reservation,
                OwnedEffect::new(
                    id,
                    Effect::EmitFrame {
                        connection: ConnectionKey {
                            session: SessionId::new(1),
                            generation: ConnectionGeneration::new(60),
                        },
                        frame: OutboundFrame::Pingresp,
                        publish_order: None,
                        pubrel: None,
                    },
                ),
            )
            .unwrap();
        id
    }
    #[test]
    fn will_query_admission_and_resolution_bypass_a_retained_network_head_without_reordering_their_deadline()
     {
        let mut owner = world();
        let blocked = block_network_head(&mut owner);
        let mut sink = ControlsOnly {
            taken: Vec::new(),
            refuse_persist: false,
        };
        assert!(matches!(
            owner.step(Input::DiscoverWills, TURN),
            StepOutcome::Applied { .. }
        ));
        let report = owner.dispatch(&mut sink);
        assert_eq!(
            report.accepted, 1,
            "blocked_network_pinned_durable_will_discovery"
        );
        let (read, Effect::LoadWills { .. }) = sink.taken.pop().unwrap() else {
            panic!();
        };
        assert!(matches!(
            owner.step(
                Input::WillPage {
                    effect: read,
                    items: BoundedVec::from_slice(&[intent(9)], 1).unwrap(),
                    next: None,
                    next_due: None,
                },
                TURN
            ),
            StepOutcome::Applied { .. }
        ));
        sink.refuse_persist = true;
        let report = owner.dispatch(&mut sink);
        assert_eq!(report.accepted, 0);
        assert!(
            sink.taken.is_empty(),
            "will_deadline_armed_before_persist_acceptance"
        );
        sink.refuse_persist = false;
        let report = owner.dispatch(&mut sink);
        assert_eq!(report.accepted, 2, "blocked_network_pinned_will_admission");
        assert!(matches!(
            sink.taken.as_slice(),
            [(_, Effect::Persist { .. }), (_, Effect::ArmDeadline { .. })]
        ));
        let (operation, deadline) = owner.will_dispatch().unwrap();
        sink.taken.clear();
        assert!(matches!(
            owner.step(
                Input::Deadline {
                    token: deadline,
                    now: LogicalTime::new(100)
                },
                TURN
            ),
            StepOutcome::Applied { .. }
        ));
        let report = owner.dispatch(&mut sink);
        assert_eq!(
            report.accepted, 2,
            "blocked_network_pinned_unknown_will_resolution"
        );
        assert!(
            matches!(sink.taken.as_slice(), [(_, Effect::ResolveAndFence { operation: resolved }), (_, Effect::ArmDeadline { .. })] if *resolved == operation)
        );
        assert_eq!(owner.outbox.len(), 1);
        let mut all = Taking(Vec::new());
        owner.dispatch(&mut all);
        assert_eq!(
            all.0[0].0, blocked,
            "will_control_scan_lost_or_replaced_retained_network_effect"
        );
    }
}
