//! High-throughput indexed in-memory store (`VolatileStore`, ADR 0052) with
//! optional periodic atomic SQLite snapshots.
//!
//! Preserves 100% of the `DurableStore` contract (including exact guards,
//! accounting, receipt retirement, retained replay, message expiry, and Will
//! semantics) while eliminating per-command disk fsyncs and full-state clones.
//! Every write command executes check-then-mutate atomically in O(1)/O(log N)
//! time using maintained secondary indices and zero-copy `SharedBytes` blobs.

#![forbid(unsafe_code)]

mod changes;
mod content;
#[cfg(test)]
mod filter_text;
mod image;
mod kept;
pub mod log;
mod messages;
mod order;
mod policy_purge;
mod read;
mod replay;
#[cfg(test)]
mod session_end_size;
mod session_work;
mod snapshot;
mod tables;
mod wills;
mod witness;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use mqttiumd_contract::admission::{Admission, Kept, WillMessage};
use mqttiumd_contract::capacity::{
    ExchangeSlots, PayloadBytes, ReceiptSlots, References, Resource,
};
use mqttiumd_contract::command::{
    ChangeSubscriptions, ClaimDelivery, Command, ConsumeDelivery, EpochLedger, EpochPhase,
    FinishDelivery, FrozenRecipe, LedgerOpening, OpenEpoch, Recipe, ReleaseInbound,
};
use mqttiumd_contract::effects::InboundPhase;
use mqttiumd_contract::flat_map::shared::Walk;
use mqttiumd_contract::flat_map::{ScopedSeqMap, SegmentedMap, SegmentedSet};
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, LogicalOwnerId, OperationId, OperationSeq, OutboundPacketId,
    PayloadId, PublicationId, PublicationSeq, Revision, RunEpoch, SessionId, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{ExpireDelivery, ExpiryState, MessageExpiry, MessageTime};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::outcome::{
    CommitFacts, OpeningOutcome, RejectReason, StoreOutcome, StoreViolation,
};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions, WorkCursor};
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, MAX_COLLECTION_ROWS, MAX_RECEIPT_ORIGINS,
    RECEIPT_WINDOW, ReceiptClass, ReceiptClosure, ReceiptCollection, ReceiptCollectionRefusal,
    ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_contract::session::{
    SessionAction, SessionCancellations, SessionChange, SessionDetachment, SessionEndReason,
    SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_contract::will::{AT_ONCE, WillIntent, WillState};
use mqttiumd_store_api::{
    Accounts, AdminCommand, AdminDone, AdminRefused, Applied, Decision, Durability, DurableState,
    DurableStore, ExpiredDelivery, ExpiryCursor, Held, InboundRecord, InventoryRows, Limits,
    MAX_CLIENT_ID_BYTES, MESSAGE_EXPIRY_SWEEP_DELIVERIES, MESSAGE_EXPIRY_SWEEP_PUBLICATIONS,
    MessageExpirySweep, ObligationPhase, OpenReceipts, PublicationRecord, ReadBudget, ReadError,
    RecoveryCursor, RecoveryPage, RecoveryRefused, ReplayStreamRecord, Resolved, RetainedRecord,
    RouteTarget, RunLimits, STORED_PAYLOAD_BYTES, SessionClockAnchor, SessionClockReading,
    SessionState, Settled, UnknownCause, WillPage, WorkPage, all_identifiers_bytes, client_bytes,
    exceeds, publication_bytes, will_content,
};

pub use content::Contents;
pub use log::{LOG_MAX_GROUP, LogStore};
pub use mqttiumd_store_sqlite::{OpenError, StoragePolicy};
use mqttiumd_store_sqlite::{StateRows, StoredContents, StoredRows, Written};
pub use snapshot::VolatileHandle;

/// The largest number of commands that one group of a [`VolatileStore`] holds.
pub const MAX_GROUP: usize = 64;

/// Why a group was not started. Nothing was read and nothing written; the
/// commands stay with the caller, untouched.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum GroupRefused {
    /// More commands than the store takes at once.
    TooLarge { commands: usize, max: usize },
}

/// Whether this build has the points inside a commit of the log
/// (`log-write-points`), which a build of the product never has.
pub const LOG_WRITE_POINTS_ENABLED: bool = cfg!(feature = "log-write-points");

use changes::Noted;
use kept::KeptValues;
use messages::{
    Claims, Delivery, Message, Messages, Rest, SharedContent, SharedContents, Stage, contents,
};
use order::PublicationOrder;
use replay::{Page, StreamKey, Streams};
use session_work::SessionObligations;
use tables::{OriginOpTable, RouteTargets, SessionTable, VRecipe, VSession};
use wills::Wills;
use witness::{CachedBounds, IdentityBounds, OriginWitness};

/// Zero-copy receipt stored in `VolatileStore::operations` with compact
/// precomputed `CachedBounds` so `collect_receipts` skips canonical decoding
/// on locally committed rows.
#[derive(Clone, Debug)]
pub(crate) struct VOperation {
    pub recipe: VRecipe,
    pub decision: Decision,
    pub cached_bounds: CachedBounds,
    /// Precomputed canonical recipe length in bytes so `collect_receipts`
    /// meters `ReadBudget` without dereferencing `Arc<Recipe>` or `topic`.
    pub canonical_len: u32,
}

/// What a command leaves of the filters it changes, at most eight.
struct RoutePlan<'a> {
    changed: BTreeMap<&'a SharedBytes, Changed>,
    total_routes: usize,
    revision: Revision,
}

/// What a command leaves of one filter: its text, that of its row if it has
/// one, the target of its session, whether it gives up the place it had, and
/// how many others there are.
struct Changed {
    filter: SharedBytes,
    held: Option<RouteTarget>,
    leaves: bool,
    others: usize,
}

enum Established {
    Outcome(Settled),
    Absent,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitErr {
    Refused(RejectReason),
    NotWritten(UnknownCause),
}

impl From<UnknownCause> for CommitErr {
    fn from(cause: UnknownCause) -> Self {
        Self::NotWritten(cause)
    }
}

type Step<T> = Result<T, CommitErr>;

/// The answers of a group whose members were applied in turn on a failing
/// medium: when one of them needed a write, none can be committed and every
/// member is answered `FailingMedium`; otherwise each keeps its answer.
pub(crate) fn collapse_on_failing_medium(replies: Vec<Applied>) -> Vec<Applied> {
    let failing = Applied::unknown(UnknownCause::FailingMedium);
    if replies.contains(&failing) {
        vec![failing; replies.len()]
    } else {
        replies
    }
}

/// What one of those who hold a payload of `length` bytes holds; the `last`
/// one holds the payload too.
#[inline]
const fn delivery_holds(length: u64, last: bool) -> Accounts {
    let one = References::new(1);
    if last {
        Accounts::message(PayloadBytes::new(length), one)
    } else {
        Accounts {
            references: one,
            ..Accounts::NONE
        }
    }
}

/// What ending a session removes, found before anything is changed.
struct Cancellation {
    markers: Vec<(SessionId, InboundPacketId)>,
    deliveries: Vec<DeliveryId>,
    routes: usize,
    /// What these rows hold.
    holds: Accounts,
}

#[cfg(test)]
std::thread_local! {
    /// The rows of the store's tables this thread visited for the sessions
    /// that end (`note_end_visited`).
    static END_VISITED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// `rows` of a table are visited because a session ends: tests count them,
/// the product does nothing.
#[inline(always)]
fn note_end_visited(rows: usize) {
    #[cfg(test)]
    END_VISITED.with(|visited| visited.set(visited.get() + rows as u64));
    #[cfg(not(test))]
    let _ = rows;
}

/// The most rows a table of publications, payloads or deliveries holds: each
/// row is one reference at least.
fn max_rows(limits: Limits) -> usize {
    usize::try_from(limits.references.whole).unwrap_or(usize::MAX)
}

/// Indexed, zero-clone in-memory realisation of `DurableStore`.
#[derive(Debug)]
pub struct VolatileStore {
    pub(crate) ledger: EpochLedger,
    pub(crate) collected_through: RunEpoch,
    pub(crate) revision: u64,
    /// The revision of the state in the file, for a store that has one.
    written: u64,
    /// How many hold each content of that file, by number, if it changed.
    counts: BTreeMap<u64, u64>,
    pub(crate) limits: Limits,
    pub(crate) accounts: Accounts,
    pub(crate) next_session: SessionId,
    pub(crate) session_clock: Option<SessionClockAnchor>,
    pub(crate) route_revision: Revision,
    pub(crate) sessions: Noted<SessionTable, SessionId>,
    pub(crate) routes: Noted<OrderedMap<SharedBytes, RouteTargets>, SharedBytes>,
    pub(crate) operations: Noted<OriginOpTable<VOperation>, OperationId>,
    pub(crate) fences: Noted<OrderedMap<OperationId, ()>, OperationId>,
    pub(crate) receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    pub(crate) hot_frontier: Option<(ReceiptOrigin, ReceiptClosure)>,
    /// By topic; each shares its text with the message it names.
    pub(crate) retained: Noted<RetainedTrie<RetainedRecord>, SharedBytes>,
    pub(crate) streams: Noted<Streams, StreamKey>,
    /// The values before them that a replay still owes.
    pub(crate) kept: Noted<KeptValues, Revision>,
    pub(crate) wills: Noted<Wills, OperationId>,
    pub(crate) messages: Noted<Messages, PublicationId>,
    pub(crate) shared: SharedContents,
    /// The changes noted are those of every claim, in this table or not.
    pub(crate) claims: Noted<Claims, DeliveryId>,
    pub(crate) inbound: Noted<
        OrderedMap<(SessionId, InboundPacketId), InboundRecord>,
        (SessionId, InboundPacketId),
    >,
    /// The messages that the file holds for good and that have not left the
    /// memory yet.
    leaving: Vec<PublicationId>,
    /// Those that a replay brought back, until the next checkpoint.
    back: Vec<PublicationId>,
    /// The file, for what is no longer in memory.
    filed: Option<StoredContents>,
    /// Whether it follows a file (`follow_file`).
    follows_file: bool,
    // Maintained secondary indices for O(1)/O(log N) operations:
    pub(crate) active_sessions: usize,
    pub(crate) active_by_client: BTreeMap<SharedBytes, SessionId>,
    pub(crate) total_routes: usize,
    /// Each filter has the text of its row in `routes`.
    pub(crate) routes_by_session: BTreeMap<SessionId, BTreeSet<SharedBytes>>,
    /// The live deliveries of each session. The changes noted are those of the
    /// rows of the deliveries, which the messages have.
    pub(crate) obligations_by_target:
        Noted<SegmentedMap<SessionId, SessionObligations>, DeliveryId>,
    /// The publications of `messages`.
    pub(crate) publication_order: PublicationOrder,
    pub(crate) inbound_by_pub: ScopedSeqMap<PublicationId, u32>,
    pub(crate) outbound_by_target_pi: SegmentedSet<(SessionId, OutboundPacketId)>,
    pub(crate) hot_witness: Option<(ReceiptOrigin, OriginWitness)>,
    pub(crate) witnesses: BTreeMap<ReceiptOrigin, OriginWitness>,
    pub(crate) open_receipts: OpenReceipts,
    /// The messages that may expire, by the instant at which they do. One that
    /// has expired leaves once a sweep has visited all of its copies: those left
    /// are claimed, and it is given no other.
    expiring: BTreeSet<(u64, PublicationId)>,
    /// Monotonic identity high-water mark for the single active scope when
    /// created cleanly; any strictly larger `(pub_seq, payload_seq)` in this
    /// scope is guaranteed unused across publications, payloads, obligations,
    /// outbound claims, witnesses, and receipt frontiers.
    pub(crate) hot_scope_clean: bool,
    pub(crate) hot_scope: Option<(StoreIncarnation, RunEpoch, LogicalOwnerId)>,
    pub(crate) hot_max_pub_seq: u64,
    pub(crate) hot_max_payload_seq: u64,
    pub(crate) validated: bool,
    pub(crate) durability: Durability,
    /// How many kept values left for want of room; never part of durable state.
    given_up: u64,
    /// The access policy the retained replay serves under, installed by
    /// `DurableStore::set_access_policy`; never part of durable state.
    pub(crate) access: ReplayAccess,
    /// Of the file, and set when it is opened.
    owners: Owners,
    /// A purge of a policy reconcile is under way: it began
    /// (`begin_policy_purge`) and no page of it answered that none follow.
    /// Meanwhile a claim or a consumption of a copy its target may no longer
    /// read under `access` is refused (`unfenced`).
    pub(crate) purging: bool,
    /// The recovery under way, between two of its pages.
    pub(crate) recovery: std::cell::RefCell<Option<read::RecoveryRows>>,
    /// The number of the current recovery read, 0 before the first
    /// (`RecoveryCursor`); never part of durable state.
    pub(crate) recovery_read: core::cell::Cell<u64>,
}

/// Takes a publication of a state, with its content if that is still stored.
type TakePublication<'a> =
    dyn FnMut(PublicationId, &PublicationRecord, Option<SharedContent>) -> Written + 'a;

/// What was decided of a command before it runs: by the policy of this run
/// (`ruling`), or by the frame that says how it ran (`apply_framed`).
pub(crate) enum Ruling {
    /// Nothing the command does not say.
    AsIs,
    /// The fence of a purge refuses it.
    Fenced,
    /// What the page serves.
    Page(Step<Page>),
}

impl Ruling {
    /// The retained messages it serves, if it serves any.
    pub(crate) fn served(&self) -> &[PublicationId] {
        match self {
            Self::Page(Ok(page)) => &page.served,
            _ => &[],
        }
    }
}

/// The policy that gives each ClientID of a secured store its owner. The file
/// takes no session of another: neither does the store.
#[derive(Clone, Default)]
pub(crate) struct Owners(Option<Arc<StoragePolicy>>);

impl Owners {
    fn have(&self, client: &[u8]) -> bool {
        (self.0.as_ref()).is_none_or(|policy| policy.owners.contains_key(client))
    }
}

impl core::fmt::Debug for Owners {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("Owners").field(&self.0.is_some()).finish()
    }
}

/// The access policy of the retained replay: allow-all until one is set.
#[derive(Clone, Default)]
pub(crate) struct ReplayAccess(Option<mqttiumd_contract::access::SharedAccess>);

impl core::fmt::Debug for ReplayAccess {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(if self.0.is_some() {
            "ReplayAccess(set)"
        } else {
            "ReplayAccess(allow-all)"
        })
    }
}

/// The text of `filter`: that of its row, if it has one.
fn text_of(routes: &OrderedMap<SharedBytes, RouteTargets>, filter: &[u8]) -> SharedBytes {
    match routes.get_key_value(filter) {
        Some((held, _)) => held.clone(),
        None => SharedBytes::copy_from(filter, filter.len()).expect("its own length"),
    }
}

/// The place of the message `id` among those that may expire, if it is one.
fn expires(id: PublicationId, expiry: Option<MessageExpiry>) -> Option<(u64, PublicationId)> {
    Some((expiry?.expires_at()?, id))
}

impl VolatileStore {
    #[inline]
    fn is_strictly_fresh_in_hot_scope(
        &self,
        pub_id: PublicationId,
        payload_id: Option<PayloadId>,
    ) -> bool {
        if !self.hot_scope_clean || !self.validated {
            return false;
        }
        let scope = (pub_id.incarnation(), pub_id.epoch(), pub_id.owner());
        let Some(hot) = self.hot_scope else {
            return false;
        };
        if hot != scope || pub_id.sequence().get() <= self.hot_max_pub_seq {
            return false;
        }
        match payload_id {
            Some(pid) => {
                (pid.incarnation(), pid.epoch(), pid.owner()) == scope
                    && pid.sequence().get() > self.hot_max_payload_seq
            }
            None => true,
        }
    }

    #[inline]
    fn note_scope_seqs(
        &mut self,
        scope: (StoreIncarnation, RunEpoch, LogicalOwnerId),
        pub_seq: u64,
        payload_seq: u64,
    ) {
        if !self.hot_scope_clean {
            return;
        }
        match self.hot_scope {
            Some(hot) if hot == scope => {
                if pub_seq > self.hot_max_pub_seq {
                    self.hot_max_pub_seq = pub_seq;
                }
                if payload_seq > self.hot_max_payload_seq {
                    self.hot_max_payload_seq = payload_seq;
                }
            }
            None => {
                self.hot_scope = Some(scope);
                self.hot_max_pub_seq = pub_seq;
                self.hot_max_payload_seq = payload_seq;
            }
            Some(_) => {}
        }
    }

    /// Notes the identities of a publication and of its payload as used.
    #[inline]
    fn note_identities(&mut self, id: PublicationId, payload: PayloadId) {
        let scope = (id.incarnation(), id.epoch(), id.owner());
        let payload_seq = if (payload.incarnation(), payload.epoch(), payload.owner()) == scope {
            payload.sequence().get()
        } else {
            0
        };
        self.note_scope_seqs(scope, id.sequence().get(), payload_seq);
    }

    /// Whether a purge of the policy goes on (`begin_policy_purge`).
    #[must_use]
    pub const fn policy_purging(&self) -> bool {
        self.purging
    }

    /// What the store holds of what its limits bound, and these limits.
    #[must_use]
    pub const fn usage(&self) -> (Accounts, Limits) {
        (self.accounts, self.limits)
    }

    /// Whether a sweep may have something to remove, now or later, or the store
    /// still requires full validation scans.
    #[inline]
    #[must_use]
    pub fn has_expiring_publications(&self) -> bool {
        !self.expiring.is_empty() || !self.validated
    }

    /// Where the page of a sweep starts that visits the first message expired at
    /// `now`, if there is one: nothing else is to be swept.
    pub fn first_expired(&mut self, now: MessageTime) -> Option<ExpiryCursor> {
        loop {
            let &(at, id) = self.expiring.first()?;
            if at > now.logical {
                return None;
            }
            // One that a replay alone still owes is as if it had left.
            if self.is_only_kept(id) {
                self.expiring.pop_first();
                continue;
            }
            let before = PublicationSeq::new(id.sequence().get().checked_sub(1)?);
            let before = PublicationId::new(id.incarnation(), id.epoch(), id.owner(), before);
            return Some(ExpiryCursor::AfterPublication(before));
        }
    }

    #[inline]
    fn insert_message(&mut self, id: PublicationId, message: Message) {
        let rest = message.rest().expect("a new message is in memory");
        self.note_identities(id, rest.payload(id));
        self.expiring.extend(expires(id, message.expiry()));
        self.publication_order.insert(id);
        self.messages.change(&id).insert(id, message);
    }

    /// The live delivery `id` and its message.
    #[inline]
    pub(crate) fn delivery(&self, id: &DeliveryId) -> Option<(&Message, &Delivery)> {
        let message = self.messages.get(&id.publication)?;
        Some((message, message.delivery(id.index)?))
    }

    /// The session `command` ends or replaces, if there is one.
    fn session_of(&self, command: &SessionLifecycle) -> Option<SessionId> {
        match &command.action {
            SessionAction::Open { client_id, .. }
            | SessionAction::OpenAt { client_id, .. }
            | SessionAction::OpenWillAt { client_id, .. } => {
                self.active_by_client.get(client_id.as_slice()).copied()
            }
            SessionAction::EndWill { guard, .. }
            | SessionAction::Detach { guard, .. }
            | SessionAction::Expire { guard, .. }
            | SessionAction::Close { guard, .. } => Some(guard.session),
        }
    }

    /// Creates an empty volatile store. No epoch is open in it.
    #[must_use]
    pub fn create(incarnation: StoreIncarnation, limits: Limits) -> Self {
        let rows = max_rows(limits);
        Self {
            ledger: EpochLedger::fresh(incarnation),
            collected_through: RunEpoch::new(0),
            revision: 0,
            written: 0,
            counts: BTreeMap::new(),
            limits,
            accounts: Accounts::NONE,
            next_session: SessionId::new(1),
            session_clock: None,
            route_revision: Revision::new(0),
            sessions: SessionTable::new(limits.max_sessions).into(),
            routes: OrderedMap::default().into(),
            operations: OriginOpTable::new().into(),
            fences: OrderedMap::default().into(),
            receipt_frontiers: BTreeMap::new(),
            hot_frontier: None,
            retained: RetainedTrie::default().into(),
            streams: Streams::default().into(),
            kept: KeptValues::default().into(),
            wills: Wills::default().into(),
            messages: Messages::new().into(),
            shared: SharedContents::new(),
            claims: Claims::new().into(),
            inbound: OrderedMap::default().into(),
            leaving: Vec::new(),
            back: Vec::new(),
            filed: None,
            follows_file: false,
            active_sessions: 0,
            active_by_client: BTreeMap::new(),
            total_routes: 0,
            routes_by_session: BTreeMap::new(),
            obligations_by_target: SegmentedMap::with_limit(limits.max_sessions).into(),
            publication_order: PublicationOrder::default(),
            inbound_by_pub: ScopedSeqMap::with_limit(rows),
            outbound_by_target_pi: SegmentedSet::with_limit(rows),
            hot_witness: None,
            witnesses: BTreeMap::new(),
            open_receipts: OpenReceipts::default(),
            expiring: BTreeSet::new(),
            hot_scope_clean: true,
            hot_scope: None,
            hot_max_pub_seq: 0,
            hot_max_payload_seq: 0,
            validated: true,
            durability: Durability::Available,
            given_up: 0,
            access: ReplayAccess::default(),
            owners: Owners::default(),
            purging: false,
            recovery: std::cell::RefCell::default(),
            recovery_read: core::cell::Cell::new(0),
        }
    }

    #[inline]
    fn frontier_of(&self, origin: ReceiptOrigin) -> Option<ReceiptClosure> {
        if let Some((hot_o, closure)) = self.hot_frontier
            && hot_o == origin
        {
            return Some(closure);
        }
        if self.receipt_frontiers.is_empty() {
            None
        } else {
            self.receipt_frontiers.get(&origin).copied()
        }
    }

    #[inline]
    fn set_frontier(&mut self, origin: ReceiptOrigin, closure: ReceiptClosure) {
        self.note_scope_seqs(
            (origin.incarnation, origin.epoch, origin.owner),
            closure.publication_through.get(),
            closure.payload_through.get(),
        );
        self.hot_frontier = Some((origin, closure));
        self.receipt_frontiers.insert(origin, closure);
    }

    #[inline]
    fn remove_frontier(&mut self, origin: &ReceiptOrigin) {
        if self.hot_frontier.is_some_and(|(o, _)| o == *origin) {
            self.hot_frontier = None;
        }
        self.receipt_frontiers.remove(origin);
    }

    #[inline]
    fn witness_of(&self, origin: ReceiptOrigin) -> Option<&OriginWitness> {
        if let Some((hot_o, w)) = &self.hot_witness
            && *hot_o == origin
        {
            return Some(w);
        }
        if self.witnesses.is_empty() {
            None
        } else {
            self.witnesses.get(&origin)
        }
    }

    #[inline]
    fn witness_of_mut(&mut self, origin: ReceiptOrigin) -> Option<&mut OriginWitness> {
        if self.hot_witness.as_ref().is_some_and(|(o, _)| *o == origin) {
            return self.hot_witness.as_mut().map(|(_, w)| w);
        }
        if self.witnesses.is_empty() {
            None
        } else {
            self.witnesses.get_mut(&origin)
        }
    }

    #[inline]
    fn record_witness(&mut self, origin: ReceiptOrigin, bounds: IdentityBounds) {
        let scope = (origin.incarnation, origin.epoch, origin.owner);
        let pub_seq = if (
            bounds.last.incarnation(),
            bounds.last.epoch(),
            bounds.last.owner(),
        ) == scope
        {
            bounds.last.sequence().get()
        } else {
            0
        };
        let payload_seq = bounds
            .payload
            .filter(|pid| (pid.incarnation(), pid.epoch(), pid.owner()) == scope)
            .map_or(0, |pid| pid.sequence().get());
        self.note_scope_seqs(scope, pub_seq, payload_seq);
        if let Some((hot_o, w)) = &mut self.hot_witness {
            if *hot_o == origin {
                w.record(bounds);
                return;
            }
            self.witnesses.entry(origin).or_default().record(bounds);
            return;
        }
        if let Some(w) = self.witnesses.get_mut(&origin) {
            w.record(bounds);
            return;
        }
        let mut w = OriginWitness::default();
        w.record(bounds);
        self.hot_witness = Some((origin, w));
    }

    fn remove_witness(&mut self, origin: &ReceiptOrigin) {
        if self.hot_witness.as_ref().is_some_and(|(o, _)| o == origin) {
            self.hot_witness = None;
        }
        self.witnesses.remove(origin);
    }

    /// A store of what `state` holds (such as a SQLite snapshot).
    #[must_use]
    pub fn reopen(state: DurableState) -> Self {
        Self::of_rows(&state).expect("a state in memory gives every row")
    }

    /// A store of the rows of `state`, which it takes one at a time: they are
    /// never in memory twice. A state is refused whose deliveries and claims
    /// are not of one of its messages and one of its sessions.
    pub fn of_rows(state: &impl StateRows) -> Result<Self, OpenError> {
        Self::of_rows_and(state, Contents::InMemory, |take| {
            let mut contents = SharedContents::new();
            state.payloads(|number, id, row| {
                let length = u32::try_from(row.bytes.len()).map_err(|_| OpenError::Corrupt)?;
                let content = SharedContent {
                    number,
                    bytes: Some(row.bytes.clone()),
                    check: row.check,
                    length,
                    holders: row.references,
                    kept: false,
                };
                contents.insert(id, content);
                Ok(())
            })?;
            state.publications(|id, row, _| take(id, row, contents.get(&row.payload).cloned()))
        })
    }

    /// As `of_rows`, for a file whose messages stay in it.
    pub(crate) fn of_rows_on_file(state: &StoredRows<'_>) -> Result<Self, OpenError> {
        Self::of_rows_and(state, Contents::OnFile, |take| {
            state.publications_and_sizes(|id, row, content| {
                let content = match content {
                    None => None,
                    Some((number, size)) => Some(SharedContent {
                        number,
                        bytes: None,
                        check: 0,
                        length: u32::try_from(size.length).map_err(|_| OpenError::Corrupt)?,
                        holders: size.references,
                        kept: false,
                    }),
                };
                take(id, row, content)
            })
        })
    }

    /// `publications` gives those of `state`, each with its content if that is
    /// still stored.
    fn of_rows_and(
        state: &impl StateRows,
        kept: Contents,
        publications: impl FnOnce(&mut TakePublication<'_>) -> Written,
    ) -> Result<Self, OpenError> {
        let meta = state.meta();
        let mut active_sessions = 0usize;
        let mut active_by_client = BTreeMap::new();
        let mut dup_active_client = false;
        let rows = max_rows(meta.limits);
        let mut sessions = SessionTable::new(meta.limits.max_sessions);
        state.sessions(|id, row| {
            sessions.insert_record(id, row);
            if row.state == SessionState::Active {
                active_sessions += 1;
                let cid = sessions.get(&id).expect("just inserted").client_id.clone();
                if active_by_client.insert(cid, id).is_some() {
                    dup_active_client = true;
                }
            }
            Ok(())
        })?;
        let mut total_routes = 0usize;
        let mut routes = OrderedMap::default();
        let mut routes_by_session: BTreeMap<SessionId, BTreeSet<SharedBytes>> = BTreeMap::new();
        state.routes(|topic, _, target| {
            total_routes = total_routes.saturating_add(1);
            let topic = text_of(&routes, topic);
            routes.get_or_insert_default(topic.clone()).push(*target);
            routes_by_session
                .entry(target.session)
                .or_default()
                .insert(topic);
            Ok(())
        })?;
        let mut witnesses: BTreeMap<ReceiptOrigin, OriginWitness> = BTreeMap::new();
        let mut open_receipts = OpenReceipts::default();
        let mut all_receipts_valid = true;
        let mut operations = OriginOpTable::new();
        state.operations(|op, record| {
            // Counted only: a stop is heard at the step that follows.
            let _ = mqttiumd_store_api::progress::advance();
            if witness::is_open_will_recipe(&record.recipe) {
                open_receipts = open_receipts.and(record.recipe.len());
            }
            let cached_bounds = match witness::receipt_bounds(op, &record.recipe, record.decision) {
                Ok(bounds) => {
                    if let Some(b) = bounds {
                        witnesses
                            .entry(ReceiptOrigin::of(op))
                            .or_default()
                            .record(b);
                    }
                    CachedBounds::from_known(op.scope(), bounds)
                }
                Err(_) => {
                    all_receipts_valid = false;
                    CachedBounds::Unknown
                }
            };
            let canonical_len = u32::try_from(record.recipe.len()).unwrap_or(u32::MAX);
            operations.insert(
                op,
                VOperation {
                    recipe: VRecipe::Raw(std::sync::Arc::from(record.recipe.as_slice())),
                    decision: record.decision,
                    cached_bounds,
                    canonical_len,
                },
            );
            Ok(())
        })?;
        let mut fences = OrderedMap::default();
        state.fences(|id| {
            fences.insert(id, ());
            Ok(())
        })?;
        let mut shared = SharedContents::new();
        let mut messages = Messages::new();
        let mut claims = Claims::new();
        let mut publication_order = PublicationOrder::default();
        let mut expiring = BTreeSet::new();
        publications(&mut |id, row, content| {
            let mut rest = Rest::of(id, row);
            let (number, length) = match (content, row.retain) {
                (None, _) => (0, 0),
                (Some(content), true) => {
                    shared.insert(row.payload, content);
                    (0, 0)
                }
                (Some(content), false) => {
                    (rest.content, rest.check) = (content.bytes, content.check);
                    (content.number, content.length)
                }
            };
            let mut message = Message::new(Revision::new(number), rest, length);
            message.set_expiry(row.expiry);
            if let Some(version) = row.retained_version {
                message.set_retained_version(version);
            }
            // It may be the retained value of its topic.
            if kept == Contents::OnFile {
                message.leave_memory(id, row.retained_version.is_none(), &mut claims);
            }
            expiring.extend(expires(id, row.expiry));
            publication_order.insert(id);
            messages.insert(id, message);
            Ok(())
        })?;
        let mut obligations_by_target: SegmentedMap<SessionId, SessionObligations> =
            SegmentedMap::with_limit(meta.limits.max_sessions);
        state.obligations(|id, row, ids| {
            let message = messages.get_mut(&id.publication);
            let message = message.ok_or(OpenError::Corrupt)?;
            if message.count() == 0 {
                message.set_order_rev(row.order_rev);
            }
            let stage = match row.phase {
                ObligationPhase::Pending => Stage::from(row.qos),
                ObligationPhase::AwaitPubcomp => Stage::AwaitPubcomp,
            };
            let target = sessions.place(&row.target).ok_or(OpenError::Corrupt)?;
            let delivery = Delivery {
                target,
                packet_id: None,
                stage,
                retain: row.retain,
            };
            let session = sessions.at(target).expect("its place");
            if message.obligation(&delivery, session) != *row {
                return Err(OpenError::Corrupt);
            }
            message.add_delivery(id.index, delivery);
            message.set_identifiers(id.index, ids.cloned());
            obligations_by_target
                .get_or_insert_default(row.target)
                .insert(row.place(id));
            Ok(())
        })?;
        // A content that a message does not share, whose number is never 0, is
        // held by its deliveries.
        if messages.iter().any(|(_, message)| {
            !message.retain() && (message.number() == 0) != (message.count() == 0)
        }) {
            return Err(OpenError::Corrupt);
        }
        let mut streams = Streams::default();
        let mut old_values = KeptValues::default();
        state.replay_streams(|session, cutoff, change, row| {
            old_values.open(cutoff);
            let filter = text_of(&routes, row.filter.as_slice());
            let row = ReplayStreamRecord {
                filter,
                ..row.clone()
            };
            streams.insert((session, cutoff, change), row);
            Ok(())
        })?;
        state.kept(|end, row| {
            let message = messages.get(&row.value.publication);
            let payload = message.and_then(|message| message.shared_payload(row.value.publication));
            let content = payload.and_then(|payload| shared.get_mut(&payload));
            let content = content.filter(|content| content.holders != 0 && !content.kept);
            let content = content.ok_or(OpenError::Corrupt)?;
            content.holders -= 1;
            content.kept = true;
            let topic = message.and_then(Message::topic);
            let topic = topic
                .filter(|topic| **topic == row.topic)
                .unwrap_or(&row.topic);
            old_values.keep(end, topic.clone(), row.value.clone());
            Ok(())
        })?;
        // No content is without a message, nor in two that do not share it.
        let (mut payloads, mut payload_bytes) = (0, 0);
        for (_, content) in contents(&messages, &shared, Walk::All) {
            if content.holders != 0 || !content.kept {
                payloads += 1;
                payload_bytes += u64::from(content.length);
            }
        }
        if (payloads, payload_bytes) != (meta.accounts.payloads, meta.accounts.payload_bytes.get())
        {
            return Err(OpenError::Corrupt);
        }
        let mut outbound_by_target_pi = SegmentedSet::with_limit(rows);
        state.outbound(|id, row| {
            let message = messages.get_mut(&id.publication);
            let message = message.ok_or(OpenError::Corrupt)?;
            let operation = message.rest().map(|rest| rest.operation(id.publication));
            let delivery = message.delivery_mut(id.index).ok_or(OpenError::Corrupt)?;
            let session = sessions.get(&row.target).ok_or(OpenError::Corrupt)?;
            if sessions.place(&row.target) != Some(delivery.target)
                || session.revision != row.target_revision
            {
                return Err(OpenError::Corrupt);
            }
            delivery.packet_id = Some(row.packet_id);
            if operation != Some(row.claim) {
                claims.insert(id, row.claim);
            }
            outbound_by_target_pi.insert((row.target, row.packet_id));
            Ok(())
        })?;
        let mut inbound = OrderedMap::default();
        let mut inbound_by_pub: ScopedSeqMap<PublicationId, u32> = ScopedSeqMap::with_limit(rows);
        state.inbound(|session, packet, row| {
            *inbound_by_pub.get_or_insert_default(row.publication) += 1;
            inbound.insert((session, packet), *row);
            Ok(())
        })?;
        let mut receipt_frontiers = BTreeMap::new();
        state.receipt_frontiers(|closure| {
            receipt_frontiers.insert(closure.origin, *closure);
            Ok(())
        })?;
        let mut retained = RetainedTrie::default();
        state.retained(|topic, row| {
            let of = messages.get(&row.publication);
            match of.and_then(Message::topic) {
                Some(shared) if shared.as_slice() == topic => {
                    retained.insert_shared(shared.clone(), row.clone());
                }
                _ => {
                    retained.insert(topic, row.clone());
                }
            }
            Ok(())
        })?;
        let mut wills = Wills::default();
        state.wills(|_, intent| {
            wills.insert(intent.clone());
            Ok(())
        })?;
        let hot_frontier = receipt_frontiers.iter().next_back().map(|(o, c)| (*o, *c));
        let mut store = Self {
            ledger: meta.ledger,
            collected_through: meta.collected_through,
            revision: meta.revision,
            written: 0,
            counts: BTreeMap::new(),
            limits: meta.limits,
            accounts: meta.accounts,
            next_session: meta.next_session,
            session_clock: meta.session_clock,
            route_revision: meta.route_revision,
            sessions: sessions.into(),
            routes: routes.into(),
            operations: operations.into(),
            fences: fences.into(),
            receipt_frontiers,
            hot_frontier,
            retained: retained.into(),
            streams: streams.into(),
            kept: old_values.into(),
            wills: wills.into(),
            messages: messages.into(),
            shared,
            claims: claims.into(),
            inbound: inbound.into(),
            leaving: Vec::new(),
            back: Vec::new(),
            filed: None,
            follows_file: false,
            active_sessions,
            active_by_client,
            total_routes,
            routes_by_session,
            obligations_by_target: obligations_by_target.into(),
            publication_order,
            inbound_by_pub,
            outbound_by_target_pi,
            hot_witness: None,
            witnesses,
            open_receipts,
            expiring,
            hot_scope_clean: false,
            hot_scope: None,
            hot_max_pub_seq: 0,
            hot_max_payload_seq: 0,
            validated: false,
            durability: Durability::Available,
            given_up: 0,
            access: ReplayAccess::default(),
            owners: Owners::default(),
            purging: false,
            recovery: std::cell::RefCell::default(),
            recovery_read: core::cell::Cell::new(0),
        };
        if kept == Contents::OnFile {
            // The retained values and the kept ones are known only now.
            let named = (store.messages.iter()).filter(|(_, row)| row.topic().is_some());
            let named: Vec<_> = named.map(|(id, _)| id).collect();
            for id in named {
                store.leave_memory(id);
            }
        }
        if !dup_active_client
            && all_receipts_valid
            && read::check_inventory_bound(&store.tables()).is_ok()
            && read::validate_retained(&store.tables(), ReadBudget::complete()).is_ok()
        {
            store.validated = true;
        }
        Ok(store)
    }

    /// Sets whether the medium accepts writes.
    pub fn set_durability(&mut self, durability: Durability) {
        self.durability = durability;
    }

    /// What the store holds of everything a limit bounds.
    fn held(&self) -> Held {
        Held {
            sessions: self.sessions.len() as u64,
            subscriptions: self.total_routes as u64,
            session_subscriptions: self
                .routes_by_session
                .values()
                .map(BTreeSet::len)
                .max()
                .unwrap_or(0) as u64,
            route_targets: self
                .routes
                .values()
                .map(RouteTargets::len)
                .max()
                .unwrap_or(0) as u64,
            accounts: self.accounts,
        }
    }

    fn subscriptions_of(&self, session: SessionId) -> usize {
        self.routes_by_session
            .get(&session)
            .map_or(0, BTreeSet::len)
    }

    /// `left`, what an operation leaves of the accounts, with `costs`.
    fn charged(&self, left: Accounts, costs: Accounts) -> Result<Accounts, RejectReason> {
        left.charged(costs, &self.accounts, &self.limits)
            .map_err(RejectReason::CapacityExceeded)
    }

    /// Whether the limits of this run admit what the store holds.
    pub(crate) fn check(&self, run: &RunLimits) -> Result<(), OpenError> {
        run.admit(&self.limits, &self.held())
            .map_err(OpenError::OverLimit)
    }

    /// Puts the store under the limits of this run, if they admit what it
    /// holds: a change of the state like any other, of the next revision.
    pub(crate) fn adopt(&mut self, run: &RunLimits) -> Result<(), OpenError> {
        self.check(run)?;
        let limits = run.limits;
        if self.limits == limits {
            return Ok(());
        }
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(OpenError::Read(ReadError::LimitExceeded))?;
        self.limits = limits;
        Ok(())
    }

    /// Applies up to `MAX_GROUP` commands in order, as one commit.
    pub fn apply_group(&mut self, commands: &[&Command]) -> Result<Vec<Applied>, GroupRefused> {
        if commands.len() > MAX_GROUP {
            return Err(GroupRefused::TooLarge {
                commands: commands.len(),
                max: MAX_GROUP,
            });
        }
        match commands {
            [] => return Ok(Vec::new()),
            [only] => return Ok(vec![self.apply(only)]),
            _ => {}
        }
        let replies: Vec<Applied> = commands.iter().map(|c| self.apply(c)).collect();
        // On a failing medium nothing is written: a member that needed a
        // write was answered `FailingMedium`, and the group is then not
        // committed. A group that needed no write keeps the answers of its
        // members.
        if self.durability == Durability::Failing {
            return Ok(collapse_on_failing_medium(replies));
        }
        Ok(replies)
    }

    /// The revision of the next write: the end of the counter comes
    /// before the failing medium, as in every store.
    fn next_revision(&self) -> Result<u64, UnknownCause> {
        let next = self
            .revision
            .checked_add(1)
            .ok_or(UnknownCause::RevisionExhausted)?;
        if self.durability == Durability::Failing {
            return Err(UnknownCause::FailingMedium);
        }
        Ok(next)
    }

    /// The revision of the state once the command under way is committed: the
    /// place of what it stores in the order of the commits.
    const fn commit_revision(&self) -> Revision {
        Revision::new(self.revision.saturating_add(1))
    }

    fn established_inner(&self, operation: OperationId) -> Established {
        if operation.incarnation() != self.ledger.incarnation() {
            return Established::Outcome(Settled::Rejected(RejectReason::PreconditionFailed));
        }
        if operation.epoch() <= self.collected_through && operation.epoch().get() != 0 {
            return Established::Outcome(Settled::Retired);
        }
        if self
            .frontier_of(ReceiptOrigin::of(operation))
            .is_some_and(|closure| operation.sequence() <= closure.through)
        {
            return Established::Outcome(Settled::Retired);
        }
        if let Some(record) = self.operations.get(&operation) {
            return Established::Outcome(Settled::from(record.decision));
        }
        if !self.fences.is_empty() && self.fences.contains_key(&operation) {
            return Established::Outcome(Settled::Rejected(RejectReason::Fenced));
        }
        match self.ledger.phase_of(operation.epoch()) {
            EpochPhase::Closed => {
                Established::Outcome(Settled::Rejected(RejectReason::EpochClosed))
            }
            _ => Established::Absent,
        }
    }

    pub(crate) fn command_needs_no_write(&self, command: &Command) -> bool {
        let recipe = command.recipe.get();
        let operation = recipe.operation();
        match self.established_inner(operation) {
            Established::Outcome(_) => true,
            Established::Absent => {
                !self.receipt_capacity(operation, Some(ReceiptClass::of(recipe)))
                    || !matches!(self.will_receipt_capacity(&command.recipe), Ok(true))
                    || self.charged(self.accounts, Accounts::RECEIPT).is_err()
                    || self.revision.checked_add(1).is_none()
            }
        }
    }

    /// Settles as fenced the operation of a command `fenced_by_purge`
    /// refuses, with the answer its execution gives: recovery does the same
    /// from the identity alone.
    pub(crate) fn apply_fenced(&mut self, operation: OperationId) -> Applied {
        if self.resolve_and_fence(operation).fenced_now {
            Applied::rejection_recorded(RejectReason::Fenced)
        } else {
            Applied::unknown(UnknownCause::NoReceiptRoom)
        }
    }

    pub(crate) fn can_fence(&self, operation: OperationId) -> bool {
        matches!(self.established_inner(operation), Established::Absent)
            && self.receipt_capacity(operation, None)
            && self.charged(self.accounts, Accounts::RECEIPT).is_ok()
            && self.revision.checked_add(1).is_some()
    }

    #[inline]
    fn active_session(&self, session: SessionId, revision: Revision) -> Result<(), RejectReason> {
        match self.sessions.get(&session) {
            Some(record) if record.state == SessionState::Active && record.revision == revision => {
                Ok(())
            }
            _ => Err(RejectReason::PreconditionFailed),
        }
    }

    #[inline]
    fn receipt_capacity(&self, operation: OperationId, class: Option<ReceiptClass>) -> bool {
        if let Some(closure) = self.frontier_of(ReceiptOrigin::of(operation)) {
            let span = operation
                .sequence()
                .get()
                .checked_sub(closure.through.get());
            if span.is_none_or(|span| span > RECEIPT_WINDOW as u64) {
                return false;
            }
        }
        !class.is_some_and(ReceiptClass::starts_work)
            || self.receipt_frontiers.is_empty()
            || self
                .limits
                .receipt_slots
                .has_room_for_new_work(self.accounts.receipt_slots)
    }

    #[inline]
    fn will_receipt_capacity(&self, frozen: &FrozenRecipe) -> Result<bool, ReadError> {
        let opening = tables::is_open_will(frozen.get()).then(|| frozen.canonical_len());
        self.open_receipts.has_room(opening)
    }

    fn identity_was_used(&mut self, recipe: &Recipe) -> Result<bool, ReadError> {
        let Some(incoming) = witness::bounds(recipe)? else {
            return Ok(false);
        };
        if incoming.first == incoming.last
            && self.is_strictly_fresh_in_hot_scope(incoming.first, incoming.payload)
        {
            return Ok(false);
        }
        let operation = recipe.operation();
        let origin = ReceiptOrigin::of(operation);
        if self.frontier_of(origin).is_some_and(|c| {
            incoming.first.sequence() <= c.publication_through
                || incoming
                    .payload
                    .is_some_and(|p| p.sequence() <= c.payload_through)
        }) {
            return Ok(true);
        }
        // The payload is of the operation of a publication, whose receipt or
        // the frontier of its origin says it was used.
        let pub_used = if incoming.first == incoming.last {
            self.messages.contains_key(&incoming.first)
        } else {
            (self.publication_order.from(Some(incoming.first)).next())
                .is_some_and(|id| id <= incoming.last)
        };
        if pub_used {
            return Ok(true);
        }
        if !self.validated {
            // Re-scan operations in origin when reopened from unvalidated state.
            let scope = operation.scope();
            let budget = ReadBudget::complete();
            let mut meter = read::ReadMeter::new(budget);
            let mut found = false;
            self.operations.for_each_in_scope_range(
                scope,
                OperationSeq::new(0),
                OperationSeq::new(u64::MAX),
                |op, record| {
                    if found {
                        return Ok(());
                    }
                    let rlen = record.canonical_len as usize;
                    meter.field(rlen, budget.max_field_bytes)?;
                    meter.charge(256usize.checked_add(rlen).ok_or(ReadError::LimitExceeded)?)?;
                    let bounds = match record.cached_bounds.resolve(op.scope()) {
                        Some(cached) => cached,
                        None => record.recipe.receipt_bounds(op, record.decision)?,
                    };
                    if let Some(old) = bounds
                        && (incoming.first <= old.last && old.first <= incoming.last
                            || incoming.payload.is_some() && incoming.payload == old.payload)
                    {
                        found = true;
                    }
                    Ok(())
                },
            )?;
            return Ok(found);
        }
        Ok(self
            .witness_of(origin)
            .is_some_and(|w| w.matches(origin, incoming.first, incoming.last, incoming.payload)))
    }

    #[inline]
    fn record_operation(
        &mut self,
        operation: OperationId,
        recipe: VRecipe,
        decision: Decision,
        witness_bounds: Option<IdentityBounds>,
    ) {
        let canonical_len = recipe.canonical_len();
        if recipe.is_open_will() {
            self.open_receipts = self.open_receipts.and(canonical_len);
        }
        if let Some(bounds) = witness_bounds {
            self.record_witness(ReceiptOrigin::of(operation), bounds);
        }
        self.operations.change(&operation).insert(
            operation,
            VOperation {
                recipe,
                decision,
                cached_bounds: CachedBounds::from_known(operation.scope(), witness_bounds),
                canonical_len: u32::try_from(canonical_len).unwrap_or(u32::MAX),
            },
        );
    }

    fn remove_operation(&mut self, operation: &OperationId) {
        // Read in place: a VOperation (160 bytes) is not moved out to be
        // dropped.
        let mut opening = None;
        let operations = self.operations.change(operation);
        operations.discard_with(operation, |record| {
            if record.recipe.is_open_will() {
                opening = Some(record.canonical_len as usize);
            }
        });
        if let Some(bytes) = opening {
            self.open_receipts = self.open_receipts.without(bytes);
        }
    }

    fn commit_rejection(
        &mut self,
        operation: OperationId,
        frozen: FrozenRecipe,
        reason: RejectReason,
    ) -> Applied {
        // Without a receipt slot nothing certain is said, whatever the
        // medium, as the other stores answer.
        let Ok(next_accounts) = self.charged(self.accounts, Accounts::RECEIPT) else {
            return Applied::unknown(UnknownCause::NoReceiptRoom);
        };
        let next_rev = match self.next_revision() {
            Ok(next_rev) => next_rev,
            Err(cause) => return Applied::unknown(cause),
        };
        // A refused replay burns the identities it reserved, as a served one.
        let witness_bounds = witness::bounds(frozen.get())
            .ok()
            .flatten()
            .filter(|bounds| bounds.payload.is_none());
        self.accounts = next_accounts;
        self.record_operation(
            operation,
            VRecipe::of(frozen),
            Decision::Rejected(reason),
            witness_bounds,
        );
        self.revision = next_rev;
        Applied::rejection_recorded(reason)
    }

    /// The message `id` leaves unless a delivery, an exchange or a retained
    /// value refers to it. An exchange alone keeps no content.
    #[inline]
    fn discard_completed_publication(&mut self, id: PublicationId) {
        let Some(message) = self.messages.get(&id) else {
            return;
        };
        if message.count() != 0 || self.is_retained(id) {
            return;
        }
        let kept = self.is_kept(id);
        if !self.inbound_by_pub.is_empty() && self.inbound_by_pub.contains_key(&id) {
            if !kept {
                let message = self.messages.unwritten().get_mut(&id);
                message.expect("just read").drop_content();
            }
            return;
        }
        self.accounts.publication_bytes -= message.own_bytes();
        if !kept {
            self.forget_message(id);
        }
    }

    /// A sweep visited all the copies of these messages, which have expired.
    fn forget_swept(&mut self, visited: &[Option<(u64, PublicationId)>]) {
        for swept in visited.iter().flatten() {
            self.expiring.remove(swept);
        }
    }

    /// The message `id`, which nothing refers to any more, leaves.
    #[inline]
    fn forget_message(&mut self, id: PublicationId) {
        let message = self.messages.get(&id).expect("just read");
        if let Some(expires) = expires(id, message.expiry()) {
            self.expiring.remove(&expires);
        }
        self.publication_order.remove(id);
        self.messages.change(&id).remove(&id);
    }

    /// Whether the stored message `id` is the retained one of its topic.
    pub(crate) fn is_retained(&self, id: PublicationId) -> bool {
        let message = self.messages.get(&id).filter(|message| message.retain());
        message
            .and_then(Message::topic)
            .and_then(|topic| self.retained.get(topic.as_slice()))
            .is_some_and(|retained| retained.publication == id)
    }

    /// Whether it is a value that a replay still owes.
    #[inline]
    pub(crate) fn is_kept(&self, id: PublicationId) -> bool {
        !self.kept.is_empty() && self.kept_end(id).is_some()
    }

    fn kept_end(&self, id: PublicationId) -> Option<Revision> {
        let message = self.messages.get(&id).filter(|message| message.retain())?;
        self.kept.end_of(message.topic()?.as_slice(), id)
    }

    /// Whether nothing else than a replay that still owes it refers to the
    /// message `id`: what the commands do does not depend on it.
    fn is_only_kept(&self, id: PublicationId) -> bool {
        self.is_kept(id)
            && !self.inbound_by_pub.contains_key(&id)
            && (self.messages.get(&id)).is_some_and(|message| message.count() == 0)
    }

    fn dec_inbound_pub(&mut self, publication: PublicationId) {
        if let Some(count) = self.inbound_by_pub.get_mut(&publication) {
            *count -= 1;
            if *count == 0 {
                self.inbound_by_pub.remove(&publication);
            }
        }
    }

    /// The retained value of `topic` leaves, if it has one. One that a replay
    /// `may_owe` is kept for it, out of the accounts of the messages.
    fn release_retained_in_place(&mut self, topic: &SharedBytes, may_owe: bool) {
        let Some(old) = self.retained.change(topic).remove(topic.as_slice()) else {
            return;
        };
        let id = old.publication;
        let message = self.messages.get(&id).expect("validated retained message");
        let held = message.held(id, &self.shared).expect("its content");
        // Its content has left the memory: the file holds it for good.
        let filed = held.bytes.is_none();
        let bytes = u64::from(held.length) + message.own_bytes();
        self.accounts = (self.accounts)
            .released(old.accounts(bytes))
            .expect("counted retained message");
        let kept = may_owe && self.kept.owes(old.stored_rev);
        if kept {
            let payload = message.shared_payload(id).expect("a retained content");
            let topic = message.topic().unwrap_or(topic).clone();
            let content = self.shared.get_mut(&payload);
            content.expect("its content").kept = true;
            self.accounts = (self.accounts)
                .with(old.kept_accounts(bytes))
                .expect("less than the messages counted");
            let end = self.commit_revision();
            self.kept.change(&end).keep(end, topic, old);
        }
        self.leave_content(id);
        self.discard_completed_publication(id);
        if filed && !kept {
            self.leave_memory(id);
        }
    }

    /// The kept value that `end` ended leaves.
    fn release_kept(&mut self, end: Revision) {
        let Some(row) = self.kept.change(&end).remove(end) else {
            return;
        };
        let id = row.value.publication;
        let message = self.messages.get(&id).expect("a kept message");
        let payload = message.shared_payload(id).expect("a retained content");
        let (alone, own_bytes) = (message.count() == 0, message.own_bytes());
        let content = self.shared.get_mut(&payload).expect("its content");
        content.kept = false;
        let filed = content.bytes.is_none();
        let (number, length, holders) = (content.number, content.length, content.holders);
        if holders == 0 {
            self.shared.remove(&payload);
        }
        self.note_count(number, holders);
        let accounts = row.value.kept_accounts(u64::from(length) + own_bytes);
        self.accounts = (self.accounts.released(accounts)).expect("counted kept message");
        if alone && self.inbound_by_pub.contains_key(&id) {
            let message = self.messages.unwritten().get_mut(&id);
            message.expect("just read").drop_content();
        } else if alone {
            self.forget_message(id);
        }
        if filed {
            self.leave_memory(id);
        }
    }

    /// The kept values that no replay owes any more leave, and the oldest ones
    /// as long as they take more than their share: no message is refused for
    /// them, and a replay passes over a topic whose value has left. To call
    /// between two groups of commands. Each call looks at a few of them, and at
    /// all of them before one leaves that a replay may still owe.
    pub(crate) fn trim_kept(&mut self) {
        if self.kept.is_empty() {
            return;
        }
        loop {
            for end in self.kept.unwritten().unowed() {
                self.release_kept(end);
            }
            if !self.kept.to_look_at() || !self.accounts.too_many_kept(&self.limits) {
                break;
            }
        }
        while self.accounts.too_many_kept(&self.limits)
            && let Some(end) = self.kept.oldest()
        {
            self.release_kept(end);
            self.given_up += 1;
        }
    }

    /// How many kept values left while a replay may still have owed them.
    pub fn values_given_up(&self) -> u64 {
        self.given_up
    }

    /// One of those who hold the content of the message `id` leaves it, a
    /// delivery that has ended or the retained value. The last one takes it
    /// from the memory and from the account.
    #[inline]
    fn leave_content(&mut self, id: PublicationId) {
        let message = self.messages.get(&id).expect("preflighted message");
        let (number, length, holders, references) = match message.shared_payload(id) {
            None => {
                let holders = message.count() as u64;
                (message.number(), message.length(), holders, holders)
            }
            Some(payload) => {
                let row = self.shared.get_mut(&payload);
                let row = row.expect("preflighted content");
                row.holders -= 1;
                let references = row.held().references();
                let left = (row.number, row.length, row.holders, references);
                if references == 0 {
                    self.shared.remove(&payload);
                }
                left
            }
        };
        self.note_count(number, references);
        self.accounts.references = References::new(self.accounts.references.get() - 1);
        if holders == 0 {
            self.accounts.payloads -= 1;
            self.accounts.payload_bytes =
                PayloadBytes::new(self.accounts.payload_bytes.get() - u64::from(length));
        }
    }

    /// `id` is no longer live. Its claim goes with it, and its message if
    /// nothing else refers to it.
    #[inline]
    fn end_delivery(&mut self, id: DeliveryId) {
        let message = self.messages.unwritten().get_mut(&id.publication);
        let message = message.expect("preflighted message");
        self.accounts.publication_bytes -= message.identifiers_bytes(id.index);
        let ended = message.end_delivery(id.index);
        let ended = ended.expect("preflighted delivery");
        let place = WorkCursor {
            order_rev: message.order_rev,
            delivery: id,
        };
        let (session, _) = self.sessions.at(ended.target).expect("its session");
        if let Some(work) = self.obligations_by_target.change(&id).get_mut(session) {
            work.remove(&place);
        }
        if let Some(packet_id) = ended.packet_id {
            self.claims.change(&id).remove(&id);
            self.outbound_by_target_pi.remove(&(*session, packet_id));
            self.accounts.exchange_slots =
                ExchangeSlots::new(self.accounts.exchange_slots.get() - 1);
        }
        self.leave_content(id.publication);
        self.discard_completed_publication(id.publication);
    }

    fn preflight_end_obligation(&self, delivery: DeliveryId) -> Result<(), AdminRefused> {
        let broken = AdminRefused::Inconsistent;
        let (message, row) = self.delivery(&delivery).ok_or(broken)?;
        let held = message.held(delivery.publication, &self.shared);
        let held = held.ok_or(broken)?;
        let next_refs = held.holders.checked_sub(1).ok_or(broken)?;
        let length = u64::from(held.length);
        let holds = Accounts {
            exchange_slots: ExchangeSlots::new(u64::from(row.packet_id.is_some())),
            publication_bytes: message.identifiers_bytes(delivery.index),
            ..delivery_holds(length, next_refs == 0)
        };
        self.accounts.released(holds).map(drop).ok_or(broken)
    }

    fn preflight_cancel_session(&self, session: SessionId) -> Result<Cancellation, AdminRefused> {
        let broken = AdminRefused::Inconsistent;
        let row = self
            .sessions
            .get(&session)
            .filter(|r| r.state == SessionState::Active)
            .ok_or(AdminRefused::UnknownSession)?;
        row.revision
            .checked_next()
            .map_err(|_| AdminRefused::Exhausted)?;
        let marker_keys: Vec<_> = self
            .inbound
            .between(
                (session, InboundPacketId::new(1).unwrap()),
                (session, InboundPacketId::new(u16::MAX).unwrap()),
            )
            .map(|(key, _)| key)
            .collect();
        let delivery_keys: Vec<_> = self
            .obligations_by_target
            .get(&session)
            .map_or_else(Vec::new, SessionObligations::deliveries);
        let routes_count = self
            .routes_by_session
            .get(&session)
            .map_or(0, BTreeSet::len);
        let markers = marker_keys.len();
        // Each kind of row has its own bound: a session may hold every
        // reference of the store and its routes besides.
        let held = InventoryRows {
            routes: routes_count,
            inbound: markers,
            obligations: delivery_keys.len(),
            ..InventoryRows::default()
        };
        if !held.within_format() {
            return Err(broken);
        }
        if routes_count != 0 {
            self.route_revision
                .checked_next()
                .map_err(|_| AdminRefused::Exhausted)?;
        }
        // Check aggregate decrements don't underflow.
        let mut ex_sub = markers as u64;
        let mut ref_sub = 0u64;
        // The replays end.
        let mut own_sub = self.streams.own_bytes(session);
        // The holders each shared content loses.
        let mut shared_drops: BTreeMap<PayloadId, u64> = BTreeMap::new();
        // The holders each publication loses: exchanges and deliveries.
        let mut left: BTreeMap<PublicationId, (u32, usize)> = BTreeMap::new();
        for key in &marker_keys {
            let marker = self.inbound.get(key).ok_or(broken)?;
            left.entry(marker.publication).or_default().0 += 1;
        }
        for delivery in &delivery_keys {
            let (message, row) = self.delivery(delivery).ok_or(broken)?;
            if row.packet_id.is_some() {
                ex_sub = ex_sub.checked_add(1).ok_or(broken)?;
            }
            ref_sub = ref_sub.checked_add(1).ok_or(broken)?;
            own_sub += message.identifiers_bytes(delivery.index);
            left.entry(delivery.publication).or_default().1 += 1;
            let id = delivery.publication;
            message.held(id, &self.shared).ok_or(broken)?;
            if let Some(payload) = message.shared_payload(id) {
                *shared_drops.entry(payload).or_default() += 1;
            }
        }
        // The contents that lose their last holder leave with it.
        let mut contents = Vec::new();
        for (payload, drops) in shared_drops {
            let content = self.shared.get(&payload).ok_or(broken)?;
            if content.holders < drops {
                return Err(broken);
            }
            if content.holders == drops {
                contents.push(content.length);
            }
        }
        // So do the messages.
        for (id, (markers, deliveries)) in left {
            let exchanges = self.inbound_by_pub.get(&id).copied().unwrap_or(0);
            let message = self.messages.get(&id).ok_or(broken)?;
            if let Some(own) = message.own_content()
                && own.holders == deliveries as u64
            {
                contents.push(own.length);
            }
            if markers == exchanges && deliveries == message.count() && !self.is_retained(id) {
                own_sub += message.own_bytes();
            }
        }
        let holds = Accounts {
            payloads: contents.len() as u64,
            payload_bytes: PayloadBytes::new(contents.into_iter().map(u64::from).sum()),
            publication_bytes: own_sub,
            references: References::new(ref_sub),
            exchange_slots: ExchangeSlots::new(ex_sub),
            ..Accounts::NONE
        };
        self.accounts.released(holds).ok_or(broken)?;
        Ok(Cancellation {
            markers: marker_keys,
            deliveries: delivery_keys,
            routes: routes_count,
            holds,
        })
    }

    /// `session` leaves the subscribers of `topic`, and the filter goes with
    /// its last one. Whether it was one of them.
    fn leave_route(&mut self, topic: &SharedBytes, session: SessionId) -> bool {
        let routes = self.routes.change(topic);
        let Some(targets) = routes.get_mut(topic.as_slice()) else {
            return false;
        };
        let left = targets.remove(session);
        if targets.is_empty() {
            routes.remove(topic.as_slice());
        }
        left
    }

    fn cancel_session_in_place(
        &mut self,
        session: SessionId,
        cancellation: Cancellation,
    ) -> SessionCancellations {
        let Cancellation {
            markers: marker_keys,
            deliveries: delivery_keys,
            routes: routes_count,
            holds: _,
        } = cancellation;
        if let Some(will) = self.will_of_session(session) {
            note_end_visited(1);
            self.wills.change(&will).set_due(will, AT_ONCE, AT_ONCE);
        }
        let markers = marker_keys.len() as u32;
        let deliveries = delivery_keys.len() as u32;
        for key in marker_keys {
            let marker = self.inbound.change(&key).remove(&key);
            let marker = marker.expect("preflighted inbound");
            self.dec_inbound_pub(marker.publication);
            self.accounts.exchange_slots =
                ExchangeSlots::new(self.accounts.exchange_slots.get() - 1);
            self.discard_completed_publication(marker.publication);
        }
        for delivery in delivery_keys {
            self.end_delivery(delivery);
        }
        self.obligations_by_target.unwritten().remove(&session);
        self.end_replays(session, None);
        if let Some(topics) = self.routes_by_session.remove(&session) {
            for topic in topics {
                if self.leave_route(&topic, session) {
                    self.total_routes -= 1;
                }
            }
        }
        if routes_count != 0 {
            self.route_revision = self
                .route_revision
                .checked_next()
                .expect("preflighted route_revision");
        }
        if let Some(removed) = self.sessions.change(&session).remove(&session)
            && removed.state == SessionState::Active
        {
            self.active_sessions -= 1;
            if self.active_by_client.get(removed.client_id.as_slice()) == Some(&session) {
                self.active_by_client.remove(removed.client_id.as_slice());
            }
        }
        SessionCancellations {
            inbound: markers,
            deliveries,
            routes: routes_count as u32,
        }
    }

    /// Keeps less of a retained message at QoS 0 that `reason` refuses.
    fn exec_less(
        &mut self,
        recipe: &Recipe,
        payload: &mut Option<SharedBytes>,
        mut reason: RejectReason,
    ) -> Step<CommitFacts> {
        let mut kept = Kept::Whole;
        while let Some(less) = kept.less(recipe, reason)
            && let Some(admit) = Admission::of(recipe)
        {
            kept = less;
            match self.exec_publication(admit.keeping(kept), payload, None) {
                Err(CommitErr::Refused(again)) => reason = again,
                done => return done,
            }
        }
        Err(CommitErr::Refused(reason))
    }

    /// Executes a publication, which takes the place of the Will `remove_will`
    /// if it is the message of one.
    fn exec_publication(
        &mut self,
        admit: Admission<'_>,
        payload: &mut Option<SharedBytes>,
        remove_will: Option<OperationId>,
    ) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        let operation = admit.operation;
        let same_scope = |incarnation, epoch, owner| {
            incarnation == operation.incarnation()
                && epoch == operation.epoch()
                && owner == operation.owner()
        };
        if !same_scope(
            admit.publication.incarnation(),
            admit.publication.epoch(),
            admit.publication.owner(),
        ) || !same_scope(
            admit.payload.id.incarnation(),
            admit.payload.id.epoch(),
            admit.payload.id.owner(),
        ) || admit.request.is_some_and(|request| {
            !same_scope(request.incarnation(), request.epoch(), request.owner())
        }) {
            return Err(failed);
        }
        let expired = if let Some(expiry) = admit.expiry {
            let logical = self.session_clock.ok_or(failed)?.logical;
            expiry.state(MessageTime { logical }) == ExpiryState::Expired
        } else {
            false
        };
        let (targets, inline_claims) = (admit.targets, admit.claims);
        // Claimed copies are kept, for the owner that made the claims ends
        // them. Nothing is kept either of a message there is no room for.
        let expired = (expired && inline_claims.is_empty()) || admit.kept == Kept::Nothing;
        // Those a claim may come with, and that name their delivery.
        let listed = targets.listed();
        if targets.len() > self.limits.max_targets_per_admission
            || (admit.will_source.is_none() && admit.topic.len() > self.limits.max_topic_bytes)
            || admit.route_revision != self.route_revision
        {
            return Err(failed);
        }
        let bytes = payload.as_ref().ok_or(failed)?;
        let stored_length = u32::try_from(bytes.len()).map_err(|_| failed)?;
        let length = u64::from(stored_length);
        let most = self.limits.max_payload_bytes.min(STORED_PAYLOAD_BYTES);
        if length != admit.payload.length.get()
            || (admit.will_source.is_none() && bytes.len() > most)
        {
            return Err(failed);
        }
        if let Some(props) = admit.properties
            && (props.is_empty()
                || props.check().is_err()
                || props.check_payload(bytes.as_slice()).is_err())
        {
            return Err(failed);
        }
        // An inbound QoS 2 exchange: a Will at QoS 2 has none.
        let exactly_once = admit.qos == Qos::ExactlyOnce && admit.will_source.is_none();
        let raw_ref_count = u64::try_from(targets.len()).map_err(|_| failed)?
            + u64::from(admit.retained && length > 0);
        if admit.costs.payload_bytes != admit.payload.length
            || admit.costs.references.get() != raw_ref_count
            || admit.costs.exchange_slots.get() != u64::from(exactly_once)
            || admit.costs.receipt_slots.get() != 1
        {
            return Err(failed);
        }
        if admit.will_source.is_none() {
            self.active_session(admit.source_session, admit.source_revision)
                .map_err(CommitErr::Refused)?;
        }
        let strictly_fresh =
            self.is_strictly_fresh_in_hot_scope(admit.publication, Some(admit.payload.id));
        if !strictly_fresh && self.messages.contains_key(&admit.publication) {
            return Err(failed);
        }
        // What the admission replaces leaves first: the Will it publishes,
        // whose place the message takes, and the retained value of its topic.
        let mut accounts_after_release = self.accounts;
        if let Some(will) = remove_will {
            let will = self.wills.get(will).ok_or(failed)?;
            let content = will_content(&will.spec, &will.client_id, will.owner.as_ref());
            accounts_after_release = accounts_after_release
                .released(Accounts::will(content))
                .ok_or(failed)?;
        }
        let mut release_old_retained = false;
        let own_bytes = publication_bytes(
            admit.topic.as_slice(),
            admit.properties.map(std::sync::Arc::as_ref),
        );
        // The client a retained value keeps: that of the Will it was, or of
        // the session that sent it.
        let producer = if admit.retained && length > 0 && !expired {
            Some(match admit.will_source {
                Some(source) => source,
                None => {
                    let row = self.sessions.get(&admit.source_session).ok_or(failed)?;
                    (row.client_id.as_slice(), row.owner.as_ref())
                }
            })
        } else {
            None
        };
        if admit.retained {
            if !self.validated {
                read::validate_retained(&self.tables(), ReadBudget::complete())
                    .map_err(|_| failed)?;
            }
            let existing = self.retained.get(admit.topic.as_slice());
            if let Some(old) = existing {
                let old_pub = self.messages.get(&old.publication).ok_or(failed)?;
                let held = old_pub.held(old.publication, &self.shared).ok_or(failed)?;
                if held.holders == 0 {
                    return Err(failed);
                }
                let (length, own_bytes) = (u64::from(held.length), old_pub.own_bytes());
                let mut old_message = delivery_holds(length, held.holders == 1);
                // Its deliveries, or its exchange, may keep the publication.
                if old_pub.count() == 0 && !self.inbound_by_pub.contains_key(&old.publication) {
                    old_message.publication_bytes = own_bytes;
                }
                release_old_retained = true;
                accounts_after_release = accounts_after_release
                    .released(old.accounts(length + own_bytes))
                    .and_then(|left| left.released(old_message))
                    .ok_or(failed)?;
            }
            if let Some((client, owner)) = producer {
                let kept = client_bytes(client, owner.map(SharedBytes::as_slice));
                accounts_after_release = self
                    .charged(
                        accounts_after_release,
                        Accounts::retained(length + own_bytes, kept),
                    )
                    .map_err(CommitErr::Refused)?;
            }
        }
        // Target preflight.
        for (target, _) in targets.iter(admit.publication) {
            self.active_session(target.session, target.session_revision)
                .map_err(CommitErr::Refused)?;
        }
        if !expired && listed.len() > 1 {
            if listed.len() <= 8 {
                for i in 0..listed.len() {
                    for j in (i + 1)..listed.len() {
                        if listed[i].delivery == listed[j].delivery {
                            return Err(failed);
                        }
                    }
                }
            } else {
                let mut seen = BTreeSet::new();
                for target in listed {
                    if !seen.insert(target.delivery) {
                        return Err(failed);
                    }
                }
            }
        }
        let claimed_count = u64::try_from(inline_claims.len()).map_err(|_| failed)?;
        if !inline_claims.is_empty() {
            if expired {
                return Err(failed);
            }
            let mut prev_index: Option<u16> = None;
            for (pos, claim) in inline_claims.iter().enumerate() {
                if prev_index.is_some_and(|prev| claim.target_index <= prev) {
                    return Err(failed);
                }
                prev_index = Some(claim.target_index);
                let target = listed.get(usize::from(claim.target_index)).ok_or(failed)?;
                if target.effective_qos == Qos::AtMostOnce
                    || self
                        .outbound_by_target_pi
                        .contains(&(target.session, claim.packet_id))
                {
                    return Err(failed);
                }
                if inline_claims.len() <= 16
                    && inline_claims[..pos].iter().any(|earlier| {
                        listed[usize::from(earlier.target_index)].session == target.session
                    })
                {
                    return Err(failed);
                }
            }
            if inline_claims.len() > 16 {
                let mut seen = BTreeSet::new();
                for claim in inline_claims {
                    if !seen.insert(listed[usize::from(claim.target_index)].session) {
                        return Err(failed);
                    }
                }
            }
        }
        let inbound_slot = if exactly_once {
            let (packet_id, exchange) = admit.inbound.ok_or(failed)?;
            let slot = (admit.source_session, packet_id);
            if self.inbound.contains_key(&slot) {
                return Err(failed);
            }
            let digest = admit.digest_of(bytes.as_slice());
            Some((slot, exchange, digest))
        } else {
            None
        };
        let reference_count = if expired { 0 } else { raw_ref_count };
        // A publication is kept while an obligation, a retained value or an
        // exchange refers to it: without any there is no row to make.
        let kept = reference_count > 0 || exactly_once;
        let ids = admit.identifiers.filter(|_| !expired);
        let ids_bytes = all_identifiers_bytes(ids);
        let exchange_slots = ExchangeSlots::new(
            admit
                .costs
                .exchange_slots
                .get()
                .checked_add(claimed_count)
                .ok_or(failed)?,
        );
        let final_accounts = self
            .charged(
                accounts_after_release,
                Accounts {
                    exchange_slots,
                    receipt_slots: admit.costs.receipt_slots,
                    publication_bytes: if kept { own_bytes } else { 0 } + ids_bytes,
                    ..Accounts::message(admit.costs.payload_bytes, References::new(reference_count))
                },
            )
            .map_err(CommitErr::Refused)?;
        if let Some((client, _)) = producer
            && (client.is_empty() || client.contains(&0) || std::str::from_utf8(client).is_err())
        {
            return Err(failed);
        }
        // The producer's owner is copied here, at the retained write only.
        let retained_producer = producer.map(|(client, owner)| {
            let owner = owner.map(|owner| owner.as_slice().to_vec());
            (client.to_vec(), owner)
        });
        let _next_rev = self.next_revision()?;

        // --- Infallible mutation phase ---
        if release_old_retained {
            self.release_retained_in_place(admit.topic, true);
        }
        if kept {
            let order_rev = self.commit_revision();
            let mut rest = Rest::new(
                admit.publication,
                (operation, admit.payload.id),
                admit.source_session,
                admit.topic.clone(),
                admit.properties.cloned(),
                (admit.qos, admit.retain),
            );
            if reference_count > 0 {
                let bytes = payload.take().expect("preflighted payload");
                let check = self.check_of(&bytes);
                if admit.retain {
                    let row = SharedContent {
                        number: order_rev.get(),
                        bytes: Some(bytes),
                        check,
                        length: stored_length,
                        holders: reference_count,
                        kept: false,
                    };
                    self.shared.insert(admit.payload.id, row);
                } else {
                    (rest.content, rest.check) = (Some(bytes), check);
                }
            }
            let mut message = Message::new(order_rev, rest, stored_length);
            message.set_expiry(admit.expiry);
            let mut claims = inline_claims.iter().peekable();
            let targets = (!expired).then(|| targets.iter(admit.publication));
            for (at, (target, retain)) in targets.into_iter().flatten().enumerate() {
                let claim = claims.next_if(|claim| usize::from(claim.target_index) == at);
                let packet_id = claim.map(|claim| claim.packet_id);
                let place = self.sessions.place(&target.session);
                message.add_delivery(
                    target.delivery.index,
                    Delivery {
                        target: place.expect("an active session"),
                        packet_id,
                        stage: target.effective_qos.into(),
                        retain,
                    },
                );
                if let Some(ids) = ids {
                    let ids = u32::try_from(at).ok().and_then(|place| ids.of(place));
                    message.set_identifiers(target.delivery.index, ids);
                }
                self.obligations_by_target
                    .change(&target.delivery)
                    .get_or_insert_default(target.session)
                    .insert(WorkCursor {
                        order_rev,
                        delivery: target.delivery,
                    });
                if let Some(packet_id) = packet_id {
                    self.claims.touch(&target.delivery);
                    self.outbound_by_target_pi
                        .insert((target.session, packet_id));
                }
            }
            self.insert_message(admit.publication, message);
        } else {
            self.note_identities(admit.publication, admit.payload.id);
        }
        if let Some((slot, exchange, digest)) = inbound_slot {
            self.inbound.change(&slot).insert(
                slot,
                InboundRecord {
                    exchange,
                    publication: admit.publication,
                    phase: InboundPhase::AwaitPubrel,
                    digest,
                },
            );
            *self.inbound_by_pub.get_or_insert_default(admit.publication) += 1;
        }
        if let Some(will) = remove_will {
            self.remove_will(will);
        }
        self.accounts = Accounts {
            kept: self.accounts.kept,
            kept_bytes: self.accounts.kept_bytes,
            ..final_accounts
        };
        if let Some((producer_client_id, producer_owner)) = retained_producer {
            let stored_rev = self.commit_revision();
            self.retained.change(admit.topic).insert_shared(
                admit.topic.clone(),
                RetainedRecord {
                    publication: admit.publication,
                    stored_rev,
                    producer_client_id,
                    producer_owner,
                },
            );
        }
        Ok(match (remove_will, admit.inbound) {
            (Some(will), _) => CommitFacts::WillPublished {
                will,
                publication: admit.publication,
            },
            (None, Some((_, exchange))) => CommitFacts::PublicationAdmitted {
                publication: admit.publication,
                exchange,
            },
            (None, None) => admit.kept.facts(admit.publication),
        })
    }

    fn exec_will_publish(
        &mut self,
        message: &WillMessage<'_>,
        payload: &mut Option<SharedBytes>,
    ) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        let intent = self.wills.get(message.will).ok_or(failed)?.clone();
        let admit = message.admission(&intent, payload.as_ref()).ok_or(failed)?;
        // It is due at its instant: the broker's time is no earlier from now on.
        let clock = match self.session_clock {
            Some(anchor) => Some(anchor.at(message.now.logical).map_err(|_| failed)?),
            None => None,
        };
        let facts = self.exec_publication(admit, payload, Some(message.will))?;
        self.session_clock = clock;
        Ok(facts)
    }

    /// Whether `earlier`, executed first, may change what a page of `session`
    /// serves: its session or its subscriptions. A retained value that it
    /// replaces is still there for the page (`KeptValues`).
    pub(crate) fn may_change_replay(&self, earlier: &Recipe, session: SessionId) -> bool {
        match earlier {
            Recipe::ChangeSubscriptions(update) => update.session == session,
            Recipe::UpdateSubscriptions(update) => update.session == session,
            Recipe::ReplayPage(page) => page.session == session,
            // It ends or replaces that session, or may create it. The current
            // session of a client is not indexed before validation.
            Recipe::SessionLifecycle(command) => {
                !self.validated
                    || self.sessions.get(&session).is_none()
                    || self.session_of(command) == Some(session)
            }
            _ => false,
        }
    }

    /// Executes `command`, one of a group or alone.
    pub(crate) fn run(&mut self, command: &Command) -> Applied {
        self.apply_owned_inner(command.clone(), None)
    }

    /// Executes `command` as it was ruled on, on the state the ruling read.
    pub(crate) fn apply_ruled(&mut self, command: &Command, ruling: Ruling) -> Applied {
        if let Ruling::Fenced = ruling {
            return self.apply_fenced(command.recipe.operation());
        }
        self.apply_owned_inner(command.clone(), Some(ruling))
    }

    /// What `changes` leave of the subscriptions of `session`, if they are
    /// valid and there is room for them. Changes of other sessions may have
    /// moved the number of all the subscriptions since this one was sent.
    /// Only a number that was never reached is wrong.
    fn plan_routes<'a>(
        &self,
        session: SessionId,
        route_revision: Revision,
        changes: &'a [GrantedSubscriptionChange],
    ) -> Step<RoutePlan<'a>> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        if route_revision > self.route_revision {
            return Err(failed);
        }
        let mut changed: BTreeMap<&SharedBytes, Changed> = BTreeMap::new();
        let mut delta_total: isize = 0;
        for change in changes {
            let GrantedSubscriptionChange {
                topic,
                granted,
                options,
                identifier,
            } = change;
            if (granted.is_some() && topic.len() > self.limits.max_topic_bytes)
                || !mqttiumd_contract::topic::valid_filter(topic.as_slice())
                || SubscriptionOptions::from_bits(options.bits()) != Some(*options)
                || (granted.is_none()
                    && (*options != SubscriptionOptions::DEFAULT || identifier.is_some()))
            {
                return Err(failed);
            }
            let entry = changed.entry(topic).or_insert_with(|| {
                let row = self.routes.get_key_value(topic.as_slice());
                let targets = row.map(|(_, targets)| targets);
                let held = targets.and_then(|targets| targets.get(session)).copied();
                Changed {
                    filter: row.map_or(topic, |(filter, _)| filter).clone(),
                    held,
                    leaves: false,
                    others: targets.map_or(0, RouteTargets::len) - usize::from(held.is_some()),
                }
            });
            if let Some(qos) = *granted {
                if entry.held.is_none() {
                    if entry.others >= self.limits.max_route_targets
                        || entry.others >= self.limits.max_targets_per_admission
                    {
                        return Err(CommitErr::Refused(RejectReason::CapacityExceeded(
                            Resource::References,
                        )));
                    }
                    delta_total += 1;
                }
                entry.held = Some(RouteTarget {
                    session,
                    qos,
                    options: *options,
                    identifier: *identifier,
                });
            } else if entry.held.take().is_some() {
                entry.leaves = true;
                delta_total -= 1;
            }
        }
        let total_routes = self
            .total_routes
            .checked_add_signed(delta_total)
            .ok_or(failed)?;
        if delta_total > 0
            && (total_routes > self.limits.max_subscriptions
                || self
                    .subscriptions_of(session)
                    .saturating_add_signed(delta_total)
                    > self.limits.max_subscriptions_per_session)
        {
            return Err(CommitErr::Refused(RejectReason::CapacityExceeded(
                Resource::References,
            )));
        }
        let revision = self.route_revision.checked_next().map_err(|_| failed)?;
        Ok(RoutePlan {
            changed,
            total_routes,
            revision,
        })
    }

    /// Changes the subscriptions of `session` as planned.
    fn change_routes(&mut self, session: SessionId, plan: RoutePlan<'_>) {
        for (topic, change) in plan.changed {
            let Changed {
                filter,
                held,
                leaves,
                ..
            } = change;
            if leaves {
                self.leave_route(topic, session);
            }
            if let Some(target) = held {
                self.routes
                    .change(&filter)
                    .get_or_insert_default(filter.clone())
                    .set(target);
                self.routes_by_session
                    .entry(session)
                    .or_default()
                    .insert(filter);
            } else if let Some(set) = self.routes_by_session.get_mut(&session) {
                set.remove(topic.as_slice());
                if set.is_empty() {
                    self.routes_by_session.remove(&session);
                }
            }
        }
        self.total_routes = plan.total_routes;
        self.route_revision = plan.revision;
    }

    /// While a policy purge is under way, a copy its target may no longer
    /// read is neither claimed nor consumed: only the copies claimed before
    /// the event finish. The command is refused as fenced, so its claimant
    /// keeps the delivery and claims it again later, by when the purge has
    /// ended it.
    fn unfenced(&self, target: SessionId, delivery: DeliveryId) -> Step<()> {
        if self.purging
            && let Some(policy) = self.access.0.as_deref()
            && let Some(target) = self.sessions.get(&target)
            && let Some(message) = self.messages.get(&delivery.publication)
        {
            let rest = self.rest_of(delivery.publication, message);
            let rest = rest.map_err(UnknownCause::Read)?;
            let owner = target.owner.as_ref().map(SharedBytes::as_slice);
            if !policy.can_read(owner, target.client_id.as_slice(), rest.topic.as_slice()) {
                return Err(CommitErr::Refused(RejectReason::Fenced));
            }
        }
        Ok(())
    }

    /// Whether the fence of a purge refuses `recipe`, a command not settled
    /// yet, and nothing before it does; or why nothing says it. The log asks
    /// before it writes: recovery knows neither the purge nor the policy, and
    /// would execute the command.
    pub(crate) fn fenced_by_purge(&self, recipe: &Recipe) -> Result<bool, UnknownCause> {
        if !self.purging || self.ledger.phase_of(recipe.operation().epoch()) != EpochPhase::Open {
            return Ok(false);
        }
        let (checked, target, delivery) = match recipe {
            Recipe::ClaimDelivery(claim) => (self.check_claim(claim), claim.target, claim.delivery),
            Recipe::ConsumeDelivery(consume) => (
                self.check_consume(consume),
                consume.target,
                consume.delivery,
            ),
            _ => return Ok(false),
        };
        match checked.and_then(|()| self.unfenced(target, delivery)) {
            Err(CommitErr::NotWritten(cause)) => Err(cause),
            checked => Ok(checked == Err(CommitErr::Refused(RejectReason::Fenced))),
        }
    }

    /// Whether the fence of a purge may refuse `recipe` after other commands
    /// of its group: it refuses the copy now, or the store does not hold the
    /// session or the publication yet, which one of them may bring. No other
    /// command changes the answer: an identity is never used again, and
    /// neither the owner nor the ClientID of a session changes, nor the
    /// topic of a publication.
    pub(crate) fn may_be_fenced(&self, recipe: &Recipe) -> bool {
        let (target, delivery) = match recipe {
            Recipe::ClaimDelivery(claim) => (claim.target, claim.delivery),
            Recipe::ConsumeDelivery(consume) => (consume.target, consume.delivery),
            _ => return false,
        };
        self.purging
            && (self.sessions.get(&target).is_none()
                || !self.messages.contains_key(&delivery.publication)
                || self.unfenced(target, delivery).is_err())
    }

    /// What the rows say of a claim.
    fn check_claim(&self, command: &ClaimDelivery) -> Step<()> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        self.active_session(command.target, command.target_revision)
            .map_err(CommitErr::Refused)?;
        let (_, row) = self.delivery(&command.delivery).ok_or(failed)?;
        if self.sessions.place(&command.target) != Some(row.target)
            || matches!(row.stage, Stage::AtMostOnce | Stage::AwaitPubcomp)
            || row.packet_id.is_some()
            || self
                .outbound_by_target_pi
                .contains(&(command.target, command.packet_id))
        {
            return Err(failed);
        }
        Ok(())
    }

    /// The same of a consumption.
    fn check_consume(&self, command: &ConsumeDelivery) -> Step<()> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        self.active_session(command.target, command.target_revision)
            .map_err(CommitErr::Refused)?;
        let (_, row) = self.delivery(&command.delivery).ok_or(failed)?;
        if self.sessions.place(&command.target) != Some(row.target)
            || row.stage == Stage::AwaitPubcomp
            || (row.stage != Stage::AtMostOnce
                && self.sessions.get(&command.target).ok_or(failed)?.expiry
                    != SessionExpiry::OnDisconnect)
            || row.packet_id.is_some()
        {
            return Err(failed);
        }
        Ok(())
    }

    fn exec_claim(&mut self, command: &ClaimDelivery) -> Step<CommitFacts> {
        self.check_claim(command)?;
        let next_accounts = self
            .charged(
                self.accounts,
                Accounts {
                    exchange_slots: ExchangeSlots::new(1),
                    receipt_slots: ReceiptSlots::new(1),
                    ..Accounts::NONE
                },
            )
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        self.accounts = next_accounts;
        (self.messages.unwritten())
            .get_mut(&command.delivery.publication)
            .and_then(|message| message.delivery_mut(command.delivery.index))
            .expect("checked delivery")
            .packet_id = Some(command.packet_id);
        let claims = self.claims.change(&command.delivery);
        claims.insert(command.delivery, command.operation);
        self.outbound_by_target_pi
            .insert((command.target, command.packet_id));
        Ok(CommitFacts::DeliveryClaimed {
            delivery: command.delivery,
            target: command.target,
            packet_id: command.packet_id,
            claim: command.operation,
        })
    }

    /// The delivery of `command` and its message, if the claim that sent it is
    /// the one named.
    fn claimed_by(&self, command: &FinishDelivery) -> Option<(&Message, &Delivery)> {
        let (message, row) = self.delivery(&command.delivery)?;
        let named = self.sessions.place(&command.target) == Some(row.target)
            && row.packet_id == Some(command.packet_id)
            && message.claimant(command.delivery, &self.claims) == Some(command.claim);
        named.then_some((message, row))
    }

    fn exec_finish(&mut self, command: &FinishDelivery) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        self.active_session(command.target, command.target_revision)
            .map_err(CommitErr::Refused)?;
        let (message, _) = self.claimed_by(command).ok_or(failed)?;
        let held = message.held(command.delivery.publication, &self.shared);
        let held = held.ok_or(failed)?;
        let last = held.holders.checked_sub(1).ok_or(failed)? == 0;
        // The delivery leaves the account, then its receipt is charged.
        let left = self
            .accounts
            .released(Accounts {
                exchange_slots: ExchangeSlots::new(1),
                publication_bytes: message.identifiers_bytes(command.delivery.index),
                ..delivery_holds(u64::from(held.length), last)
            })
            .ok_or(failed)?;
        self.charged(left, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        // --- Infallible mutation phase ---
        self.end_delivery(command.delivery);
        self.accounts.receipt_slots = ReceiptSlots::new(self.accounts.receipt_slots.get() + 1);
        Ok(CommitFacts::DeliveryFinished {
            delivery: command.delivery,
            target: command.target,
            packet_id: command.packet_id,
            claim: command.claim,
        })
    }

    fn exec_pubrel(&mut self, command: &FinishDelivery) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        self.active_session(command.target, command.target_revision)
            .map_err(CommitErr::Refused)?;
        let (_, row) = self.claimed_by(command).ok_or(failed)?;
        if row.stage != Stage::ExactlyOnce {
            return Err(failed);
        }
        let next_accounts = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        self.obligations_by_target.touch(&command.delivery);
        (self.messages.unwritten())
            .get_mut(&command.delivery.publication)
            .and_then(|message| message.delivery_mut(command.delivery.index))
            .expect("preflighted")
            .stage = Stage::AwaitPubcomp;
        self.accounts = next_accounts;
        Ok(CommitFacts::DeliveryPubrelReady {
            delivery: command.delivery,
            target: command.target,
            packet_id: command.packet_id,
            claim: command.claim,
        })
    }

    fn exec_expired(&mut self, command: &ExpireDelivery) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        let (message, row) = self.delivery(&command.finish.delivery).ok_or(failed)?;
        if row.stage == Stage::AwaitPubcomp
            || message.expiry() != Some(command.expiry)
            || command.expiry.state(command.observed) != ExpiryState::Expired
        {
            return Err(failed);
        }
        self.exec_finish(&command.finish)?;
        Ok(CommitFacts::DeliveryExpired {
            delivery: command.finish.delivery,
            target: command.finish.target,
            packet_id: command.finish.packet_id,
            claim: command.finish.claim,
        })
    }

    fn exec_consume(&mut self, command: &ConsumeDelivery) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        self.check_consume(command)?;
        self.preflight_end_obligation(command.delivery)
            .map_err(|_| failed)?;
        let _check_receipt = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        self.end_delivery(command.delivery);
        self.accounts.receipt_slots = ReceiptSlots::new(self.accounts.receipt_slots.get() + 1);
        Ok(CommitFacts::DeliveryConsumed {
            delivery: command.delivery,
            target: command.target,
        })
    }

    fn exec_release(&mut self, release: &ReleaseInbound) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        let slot = (release.source_session, release.packet_id);
        let publication = match self.inbound.get(&slot) {
            Some(marker)
                if marker.exchange == release.exchange
                    && marker.phase == InboundPhase::AwaitPubrel =>
            {
                marker.publication
            }
            _ => return Err(failed),
        };
        let next_ex = self
            .accounts
            .exchange_slots
            .checked_sub(ExchangeSlots::new(1))
            .ok_or(failed)?;
        let next_accounts = self
            .charged(
                Accounts {
                    exchange_slots: next_ex,
                    ..self.accounts
                },
                Accounts::RECEIPT,
            )
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        self.inbound.change(&slot).remove(&slot);
        self.dec_inbound_pub(publication);
        self.accounts = next_accounts;
        self.discard_completed_publication(publication);
        Ok(CommitFacts::InboundReleased {
            exchange: release.exchange,
        })
    }

    fn exec_session(&mut self, command: &SessionLifecycle) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        let observed = match &command.action {
            SessionAction::OpenAt { now, .. }
            | SessionAction::OpenWillAt { now, .. }
            | SessionAction::Expire { now, .. } => Some(*now),
            SessionAction::Detach { observed_at, .. }
            | SessionAction::EndWill { observed_at, .. } => Some(*observed_at),
            _ => None,
        };
        let next_clock = match (observed, self.session_clock) {
            (Some(now), Some(anchor)) => Some(anchor.at(now).map_err(|_| failed)?),
            (_, clock) => clock,
        };
        // Check receipt slot before mutations. Note: cancel_session only frees
        // exchange_slots/references/payload_bytes, NEVER receipt_slots.
        let _check_receipt = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;

        match &command.action {
            SessionAction::Open {
                client_id,
                expected,
                clean_start,
                expiry,
            }
            | SessionAction::OpenAt {
                client_id,
                expected,
                clean_start,
                expiry,
                ..
            }
            | SessionAction::OpenWillAt {
                client_id,
                expected,
                clean_start,
                expiry,
                ..
            } => {
                let (will, owner) = match &command.action {
                    SessionAction::OpenWillAt { will, owner, .. } => {
                        (will.as_ref(), owner.as_ref())
                    }
                    _ => (None, None),
                };
                // A session belongs to the user who opened it: another
                // user's Open of its ClientID changes nothing, Clean Start
                // included.
                if let Some(&id) = self.active_by_client.get(client_id.as_slice())
                    && self.validated
                    && self
                        .sessions
                        .get(&id)
                        .is_some_and(|row| row.owner.as_ref() != owner)
                {
                    return Err(CommitErr::Refused(RejectReason::OwnerMismatch));
                }
                if !self.validated
                    && self.sessions.iter().any(|(_, row)| {
                        row.state == SessionState::Active
                            && row.client_id.as_slice() == client_id.as_slice()
                            && row.owner.as_ref() != owner
                    })
                {
                    return Err(CommitErr::Refused(RejectReason::OwnerMismatch));
                }
                if let Some(spec) = will
                    && (spec.topic.len() > self.limits.max_topic_bytes
                        || spec.payload.len() > self.limits.max_payload_bytes)
                {
                    return Err(failed);
                }
                if matches!(expiry, SessionExpiry::After(_)) && self.session_clock.is_none() {
                    return Err(failed);
                }
                let current = if self.validated {
                    self.active_by_client
                        .get(client_id.as_slice())
                        .and_then(|&id| self.sessions.get(&id).map(|r| (id, r)))
                } else {
                    let mut found = self.sessions.iter().filter(|(_, r)| {
                        r.state == SessionState::Active
                            && r.client_id.as_slice() == client_id.as_slice()
                    });
                    let first = found.next().map(|(id, r)| (*id, r));
                    if found.next().is_some() {
                        return Err(failed);
                    }
                    first
                };
                if current.map(|(session, record)| SessionGuard {
                    session,
                    opened_by: self.sessions.opened_by(session, record),
                }) != *expected
                {
                    return Err(failed);
                }
                let now = match command.action {
                    SessionAction::OpenAt { now, .. } | SessionAction::OpenWillAt { now, .. } => {
                        Some(now)
                    }
                    _ => None,
                };
                if now.is_none()
                    && current
                        .is_some_and(|(_, row)| row.detached().and_then(|d| d.deadline).is_some())
                {
                    return Err(failed);
                }
                let replace = current.is_some_and(|(_, r)| {
                    *clean_start
                        || r.expiry == SessionExpiry::OnDisconnect
                        || r.detached()
                            .and_then(|d| d.deadline)
                            .zip(now)
                            .is_some_and(|(deadline, now)| deadline <= now)
                });
                let current_id = current.map(|(id, _)| id);
                // A Will that is due, or not of the session this one resumes, is
                // published first.
                let resumed = current_id.filter(|_| !replace);
                let taken_back = match self.wills.of_client(client_id.as_slice()) {
                    None => None,
                    Some(held) if now.is_some_and(|now| held.is_taken_back(resumed, now)) => {
                        let content =
                            will_content(&held.spec, &held.client_id, held.owner.as_ref());
                        Some((held.id, Accounts::will(content)))
                    }
                    Some(_) => return Err(failed),
                };
                let cancel_plan = if replace {
                    let id = current_id.ok_or(failed)?;
                    Some((id, self.preflight_cancel_session(id).map_err(|_| failed)?))
                } else {
                    None
                };
                let creating_new = current_id.is_none() || replace;
                let active_after_cancel = self.active_sessions - usize::from(replace);
                if creating_new {
                    if exceeds(
                        self.limits.max_sessions as u64,
                        self.active_sessions as u64,
                        active_after_cancel as u64 + 1,
                    ) {
                        return Err(CommitErr::Refused(RejectReason::SessionCapacityExceeded));
                    }
                    self.next_session.checked_next().map_err(|_| failed)?;
                    if !self.owners.have(client_id.as_slice()) {
                        return Err(failed);
                    }
                }
                if let Some(spec) = will {
                    // The deliveries of the session this one replaces have
                    // left, or the Will it takes back.
                    let left = match (&cancel_plan, taken_back) {
                        (Some((_, plan)), _) => self.accounts.released(plan.holds),
                        (_, Some((_, holds))) => self.accounts.released(holds),
                        _ => Some(self.accounts),
                    };
                    self.charged(
                        left.ok_or(failed)?,
                        Accounts::will(will_content(spec, client_id, owner)),
                    )
                    .map_err(CommitErr::Refused)?;
                }
                let _next_rev = self.next_revision()?;

                // --- Infallible mutation phase ---
                if let Some((will, _)) = taken_back {
                    self.remove_will(will);
                }
                let mut cancelled = SessionCancellations::default();
                let retired = if let Some((id, plan)) = cancel_plan {
                    cancelled = self.cancel_session_in_place(id, plan);
                    Some(id)
                } else {
                    None
                };
                let (session, revision, session_present) = if !creating_new {
                    let id = current_id.expect("present");
                    let rev = {
                        let row = self.sessions.change(&id).get_mut(&id).expect("present");
                        row.expiry = *expiry;
                        row.detached = None;
                        row.revision
                    };
                    let sessions = self.sessions.change(&id);
                    sessions.set_opened_by(id, Some(command.operation));
                    (id, rev, true)
                } else {
                    let session = self.next_session;
                    self.next_session = session.checked_next().expect("preflighted");
                    let revision = Revision::new(1);
                    self.sessions.change(&session).insert(
                        session,
                        VSession::new(
                            client_id.clone(),
                            owner.cloned(),
                            revision,
                            SessionState::Active,
                            *expiry,
                            None,
                        ),
                        Some(command.operation),
                    );
                    self.active_sessions += 1;
                    self.active_by_client.insert(client_id.clone(), session);
                    (session, revision, false)
                };
                if let Some(spec) = will {
                    self.accounts.wills += 1;
                    self.accounts.will_bytes += will_content(spec, client_id, owner);
                    self.wills.change(&command.operation).insert(WillIntent {
                        id: command.operation,
                        session,
                        client_id: client_id.clone(),
                        owner: owner.cloned(),
                        spec: spec.clone(),
                        state: WillState::Armed,
                    });
                }
                self.session_clock = next_clock;
                self.accounts.receipt_slots =
                    ReceiptSlots::new(self.accounts.receipt_slots.get() + 1);
                Ok(CommitFacts::SessionLifecycle(SessionChange::Opened {
                    session,
                    revision,
                    session_present,
                    expiry: *expiry,
                    retired,
                    route_revision: self.route_revision,
                    cancelled,
                }))
            }
            SessionAction::Detach {
                guard,
                expiry,
                observed_at,
            }
            | SessionAction::EndWill {
                guard,
                expiry,
                observed_at,
                ..
            } => {
                let will_publish = match command.action {
                    SessionAction::EndWill { publish, .. } => Some(publish),
                    _ => None,
                };
                if matches!(expiry, SessionExpiry::After(_)) && self.session_clock.is_none() {
                    return Err(failed);
                }
                let row = self
                    .sessions
                    .get(&guard.session)
                    .filter(|r| r.state == SessionState::Active)
                    .ok_or(failed)?;
                let opened_by = self.sessions.opened_by(guard.session, row);
                if opened_by.is_none() || opened_by != guard.opened_by || row.detached.is_some() {
                    return Err(failed);
                }
                if will_publish.is_some() {
                    let will_id = guard.opened_by.ok_or(failed)?;
                    if let Some(intent) = self.wills.get(will_id)
                        && (intent.session != guard.session || intent.state != WillState::Armed)
                    {
                        return Err(failed);
                    }
                }
                let deadline = expiry.deadline(*observed_at).ok_or(failed)?;
                let cancel_plan = if *expiry == SessionExpiry::OnDisconnect {
                    Some(
                        self.preflight_cancel_session(guard.session)
                            .map_err(|_| failed)?,
                    )
                } else {
                    None
                };
                let _next_rev = self.next_revision()?;

                // --- Infallible mutation phase ---
                if let Some(publish) = will_publish {
                    let will_id = guard.opened_by.expect("checked");
                    if !publish {
                        self.remove_will(will_id);
                    } else if let Some(intent) = self.wills.get(will_id) {
                        let at = intent.spec.due(*observed_at, *expiry);
                        let wills = self.wills.change(&will_id);
                        wills.set_due(will_id, at, *observed_at);
                    }
                }
                let change = if let Some(plan) = cancel_plan {
                    let cancelled = self.cancel_session_in_place(guard.session, plan);
                    SessionChange::Closed {
                        session: guard.session,
                        route_revision: self.route_revision,
                        cancelled,
                    }
                } else {
                    let detached = SessionDetachment {
                        operation: command.operation,
                        deadline,
                    };
                    let sessions = self.sessions.change(&guard.session);
                    let row = sessions.get_mut(&guard.session).expect("present");
                    row.expiry = *expiry;
                    row.detached = Some(Box::new(detached));
                    SessionChange::Detached {
                        session: guard.session,
                        expiry: *expiry,
                        detached,
                    }
                };
                self.session_clock = next_clock;
                self.accounts.receipt_slots =
                    ReceiptSlots::new(self.accounts.receipt_slots.get() + 1);
                Ok(CommitFacts::SessionLifecycle(change))
            }
            SessionAction::Expire {
                guard,
                detached,
                now,
            } => {
                let row = self
                    .sessions
                    .get(&guard.session)
                    .filter(|r| r.state == SessionState::Active)
                    .ok_or(failed)?;
                if self.sessions.opened_by(guard.session, row) != guard.opened_by
                    || row.detached() != Some(*detached)
                    || !matches!(row.expiry, SessionExpiry::After(_))
                    || !detached.deadline.is_some_and(|deadline| *now >= deadline)
                {
                    return Err(failed);
                }
                let plan = self
                    .preflight_cancel_session(guard.session)
                    .map_err(|_| failed)?;
                let _next_rev = self.next_revision()?;

                let cancelled = self.cancel_session_in_place(guard.session, plan);
                self.session_clock = next_clock;
                self.accounts.receipt_slots =
                    ReceiptSlots::new(self.accounts.receipt_slots.get() + 1);
                Ok(CommitFacts::SessionLifecycle(SessionChange::Closed {
                    session: guard.session,
                    route_revision: self.route_revision,
                    cancelled,
                }))
            }
            SessionAction::Close { guard, reason } => {
                let row = self
                    .sessions
                    .get(&guard.session)
                    .filter(|r| r.state == SessionState::Active)
                    .ok_or(failed)?;
                if self.sessions.opened_by(guard.session, row) != guard.opened_by
                    || (matches!(
                        reason,
                        SessionEndReason::TransportLost | SessionEndReason::Startup
                    ) && row.expiry != SessionExpiry::OnDisconnect)
                {
                    return Err(failed);
                }
                let revoked_owner =
                    (*reason == SessionEndReason::PolicyRevoked).then(|| row.owner.clone());
                let plan = self
                    .preflight_cancel_session(guard.session)
                    .map_err(|_| failed)?;
                let _next_rev = self.next_revision()?;

                // A revoked user's session ends whatever its expiry, live or
                // detached, and no Will of that user is published: the armed
                // one goes before the cancel would make it due, and those of
                // the user's clients that have left with it.
                if let Some(owner) = revoked_owner {
                    let left = (self.wills.left())
                        .filter(|intent| intent.owner == owner)
                        .map(|intent| intent.id);
                    let its_own = self.will_of_session(guard.session);
                    for will in left.chain(its_own).collect::<Vec<_>>() {
                        self.remove_will(will);
                    }
                }

                let cancelled = self.cancel_session_in_place(guard.session, plan);
                self.session_clock = next_clock;
                self.accounts.receipt_slots =
                    ReceiptSlots::new(self.accounts.receipt_slots.get() + 1);
                Ok(CommitFacts::SessionLifecycle(SessionChange::Closed {
                    session: guard.session,
                    route_revision: self.route_revision,
                    cancelled,
                }))
            }
        }
    }

    /// The Will of `session`, until it is published. There is one at most, that
    /// of the operation that opened it (`read::validate_wills`).
    fn will_of_session(&self, session: SessionId) -> Option<OperationId> {
        let row = self.sessions.get(&session)?;
        let will = self.sessions.opened_by(session, row)?;
        let intent = self.wills.get(will)?;
        (intent.session == session).then_some(will)
    }

    /// Removes the Will `id`, if there is one, with its accounting.
    fn remove_will(&mut self, id: OperationId) {
        if let Some(removed) = self.wills.change(&id).remove(id) {
            self.accounts.wills -= 1;
            self.accounts.will_bytes -=
                will_content(&removed.spec, &removed.client_id, removed.owner.as_ref());
        }
    }

    fn initial_receipt_origin_is_compatible(
        &self,
        origin: ReceiptOrigin,
    ) -> Result<bool, ReadError> {
        let id = |seq| {
            OperationId::new(
                origin.incarnation,
                origin.epoch,
                origin.owner,
                OperationSeq::new(seq),
            )
        };
        let zero_pub = PublicationId::new(
            origin.incarnation,
            origin.epoch,
            origin.owner,
            PublicationSeq::new(0),
        );
        if self.operations.contains_key(&id(0))
            || self.fences.contains_key(&id(0))
            || self.messages.contains_key(&zero_pub)
        {
            return Ok(false);
        }
        let budget = ReadBudget::complete();
        let mut meter = read::ReadMeter::new(budget);
        let scope = (origin.incarnation, origin.epoch, origin.owner);
        let mut compatible = true;
        self.operations.for_each_in_scope_range(
            scope,
            OperationSeq::new(0),
            OperationSeq::new(u64::MAX),
            |operation, record| {
                if !compatible {
                    return Ok(());
                }
                let rlen = record.canonical_len as usize;
                meter.field(rlen, budget.max_field_bytes)?;
                meter.charge(128usize.checked_add(rlen).ok_or(ReadError::LimitExceeded)?)?;
                let admit = match record.cached_bounds.resolve(operation.scope()) {
                    Some(cached) => cached,
                    None => record.recipe.receipt_bounds(operation, record.decision)?,
                };
                if let Some(admit) = admit
                    && (admit.first.sequence().get() == 0
                        || admit.payload.is_some_and(|p| p.sequence().get() == 0))
                {
                    compatible = false;
                }
                Ok(())
            },
        )?;
        Ok(compatible)
    }
    /// Ownership-moving variant of [`DurableStore::apply`] for in-thread
    /// `DirectWriter` execution: moves `command.recipe` and `command.payload`
    /// straight into the store without cloning or dropping `Arc` refcounts.
    pub fn apply_owned(&mut self, command: Command) -> Applied {
        self.trim_kept();
        self.apply_owned_inner(command, None)
    }

    /// Executes `command` as it was ruled on, or as `ruling` would.
    fn apply_owned_inner(&mut self, command: Command, ruling: Option<Ruling>) -> Applied {
        let Command {
            recipe: frozen,
            mut payload,
            digest,
        } = command;
        let settled = Applied::settled;
        let operation = frozen.operation();
        // Single-pass recognition without touching canonical bytes on the live path.
        if operation.incarnation() != self.ledger.incarnation() {
            return settled(Settled::Rejected(RejectReason::PreconditionFailed));
        }
        if (operation.epoch() <= self.collected_through && operation.epoch().get() != 0)
            || self
                .frontier_of(ReceiptOrigin::of(operation))
                .is_some_and(|closure| operation.sequence() <= closure.through)
        {
            return settled(Settled::Retired);
        }
        if let Some(record) = self.operations.get(&operation) {
            let recipe = frozen.get();
            let same_payload = match (recipe, &payload, record.decision) {
                (recipe, Some(bytes), Decision::Committed(_))
                    if witness::bounds(recipe)
                        .ok()
                        .flatten()
                        .is_some_and(|b| b.payload.is_some()) =>
                {
                    let bounds = witness::bounds(recipe)
                        .ok()
                        .flatten()
                        .expect("guarded publication bounds");
                    let pid = bounds.payload.expect("guarded publication payload");
                    // Copies may hold the content of a message that has left.
                    let message = self.messages.get(&bounds.first);
                    let own = message.and_then(Message::own_content);
                    let shared = || self.shared.get(&pid).map(SharedContent::held);
                    match own.or_else(shared) {
                        Some(held) if held.length as usize == bytes.len() => {
                            match self.bytes_of(pid, held) {
                                Ok(stored) => stored == *bytes,
                                Err(error) => return Applied::unknown(UnknownCause::Read(error)),
                            }
                        }
                        stored => stored.is_none(),
                    }
                }
                _ => true,
            };
            if !record.recipe.matches_frozen(&frozen) || !same_payload {
                return Applied::violation(StoreViolation::RecipeMismatch);
            }
            return settled(Settled::from(record.decision));
        }
        if !self.fences.is_empty() && self.fences.contains_key(&operation) {
            return settled(Settled::Rejected(RejectReason::Fenced));
        }
        let phase = match self.ledger.phase_of(operation.epoch()) {
            EpochPhase::Closed => {
                return settled(Settled::Rejected(RejectReason::EpochClosed));
            }
            phase => phase,
        };
        if !self.receipt_capacity(operation, Some(ReceiptClass::of(frozen.get()))) {
            return Applied::unknown(UnknownCause::NoReceiptRoom);
        }
        match self.will_receipt_capacity(&frozen) {
            Ok(true) => {}
            Ok(false) => return Applied::unknown(UnknownCause::NoReceiptRoom),
            Err(error) => return Applied::unknown(UnknownCause::Read(error)),
        }
        if phase != EpochPhase::Open {
            return self.commit_rejection(operation, frozen, RejectReason::PreconditionFailed);
        }
        match self.identity_was_used(frozen.get()) {
            Ok(false) => {}
            Ok(true) => {
                return self.commit_rejection(operation, frozen, RejectReason::PreconditionFailed);
            }
            Err(error) => return Applied::unknown(UnknownCause::Read(error)),
        }
        // A log that asked before it wrote is not told anything else after.
        let fenced = ruling.is_none()
            && match self.fenced_by_purge(frozen.get()) {
                Ok(fenced) => fenced,
                Err(cause) => return Applied::unknown(cause),
            };

        let (result, witness_bounds) = {
            let recipe = frozen.get();
            let res = match recipe {
                _ if fenced => Err(CommitErr::Refused(RejectReason::Fenced)),
                Recipe::AnnotatedPublication(_)
                | Recipe::ExpiringPublication(_)
                | Recipe::AdmitPublication(_)
                | Recipe::ClaimedPublication(_)
                | Recipe::MultiClaimedPublication(_)
                | Recipe::RetainedPublication(_)
                | Recipe::RetainedQos0(_)
                | Recipe::WideAdmit(_)
                | Recipe::WideRetainedQos0(_)
                | Recipe::WillPublication(_)
                | Recipe::WideWill(_)
                | Recipe::WithClaims(_)
                | Recipe::WithIdentifiers(_) => {
                    match (Admission::of(recipe), WillMessage::of(recipe)) {
                        (Some(admit), _) => {
                            self.exec_publication(Admission { digest, ..admit }, &mut payload, None)
                        }
                        (None, Some(will)) => self.exec_will_publish(&will, &mut payload),
                        (None, None) => Err(CommitErr::Refused(RejectReason::PreconditionFailed)),
                    }
                }
                Recipe::ReplayPage(command) => {
                    let ruled = match ruling {
                        Some(Ruling::Page(ruled)) => Some(ruled),
                        _ => None,
                    };
                    self.exec_page(command, ruled)
                }
                Recipe::ExpireDelivery(cmd) => self.exec_expired(cmd),
                Recipe::ReleaseInbound(release) => self.exec_release(release),
                Recipe::ChangeSubscriptions(ChangeSubscriptions {
                    session,
                    session_revision,
                    route_revision,
                    changes,
                    ..
                }) => {
                    let list: Vec<_> = changes
                        .as_slice()
                        .iter()
                        .map(|c| GrantedSubscriptionChange {
                            topic: c.topic.clone(),
                            granted: c.subscribe.then_some(Qos::AtLeastOnce),
                            options: SubscriptionOptions::DEFAULT,
                            identifier: None,
                        })
                        .collect();
                    self.exec_route_updates(*session, *session_revision, *route_revision, &list)
                }
                Recipe::UpdateSubscriptions(update) => self.exec_route_updates(
                    update.session,
                    update.session_revision,
                    update.route_revision,
                    update.changes.as_slice(),
                ),
                Recipe::ClaimDelivery(cmd) => self.exec_claim(cmd),
                Recipe::FinishDelivery(cmd) => self.exec_finish(cmd),
                Recipe::PreparePubrel(cmd) => self.exec_pubrel(cmd),
                Recipe::ConsumeDelivery(cmd) => self.exec_consume(cmd),
                Recipe::SessionLifecycle(cmd) => self.exec_session(cmd),
            };
            let res = match res {
                Err(CommitErr::Refused(reason)) => self.exec_less(recipe, &mut payload, reason),
                res => res,
            };
            let wb = if res.is_ok() {
                witness::bounds(recipe).ok().flatten()
            } else {
                None
            };
            (res, wb)
        };
        match result {
            Ok(facts) => {
                self.record_operation(
                    operation,
                    VRecipe::of(frozen),
                    Decision::Committed(facts),
                    witness_bounds,
                );
                self.revision += 1;
                Applied::committed(facts)
            }
            Err(CommitErr::Refused(reason)) => self.commit_rejection(operation, frozen, reason),
            Err(CommitErr::NotWritten(cause)) => Applied::unknown(cause),
        }
    }
}

impl DurableStore for VolatileStore {
    fn read_wills(
        &mut self,
        after: Option<OperationId>,
        now: u64,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        read::will_page(self, after, now, limit, budget)
    }

    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        read::will_of(self, client)
    }

    fn expire_messages(
        &mut self,
        now: MessageTime,
        after: Option<ExpiryCursor>,
        limit: u32,
    ) -> Result<MessageExpirySweep, ReadError> {
        if limit == 0 || limit > MESSAGE_EXPIRY_SWEEP_PUBLICATIONS {
            return Err(ReadError::LimitExceeded);
        }
        let mut result = MessageExpirySweep::default();
        // The place where the last page stopped, whether what stood there is
        // still stored or not.
        let from = after.map(|after| match after {
            ExpiryCursor::AfterPublication(id) => id,
            ExpiryCursor::WithinPublication(delivery) => delivery.publication,
        });
        // One that a replay alone still owes is as if it had left.
        let mut following = (self.publication_order.from(from)).filter(|id| {
            after != Some(ExpiryCursor::AfterPublication(*id)) && !self.is_only_kept(*id)
        });

        // Preflight all mutations before touching `self`.
        let mut retained_topics_to_release: Vec<SharedBytes> = Vec::new();
        let mut room = MESSAGE_EXPIRY_SWEEP_DELIVERIES;
        let mut visited = [None; MESSAGE_EXPIRY_SWEEP_PUBLICATIONS as usize];
        for (id, visited) in following.by_ref().take(limit as usize).zip(&mut visited) {
            result.next = Some(ExpiryCursor::AfterPublication(id));
            let message = self.messages.get(&id).ok_or(ReadError::InvalidData)?;
            // The copies of a message that has not expired are not read.
            if (message.expiry()).is_none_or(|expiry| expiry.state(now) != ExpiryState::Expired) {
                read::check_message_candidate(self, id, 0)?;
                continue;
            }
            result.reserve()?;
            let stopped = match after {
                Some(ExpiryCursor::WithinPublication(stopped)) if stopped.publication == id => {
                    Some(stopped.index)
                }
                _ => None,
            };
            let mut copies = message.deliveries_after(stopped);
            let mut last = None;
            let had = room;
            for (index, row) in copies.by_ref().take(room) {
                room -= 1;
                let delivery = DeliveryId {
                    publication: id,
                    index,
                };
                last = Some(delivery);
                read::check_delivery(id, message, row)?;
                if read::delivery_claim(&self.tables(), delivery, message, row)?.is_some() {
                    // A claimed copy stays: it may have been sent.
                    continue;
                }
                let (target, _) = self.sessions.at(row.target).ok_or(ReadError::InvalidData)?;
                let ended = ExpiredDelivery {
                    delivery,
                    target: *target,
                    payload_len: 0,
                    qos: row.stage.qos(),
                };
                (result.removed.try_push(ended)).map_err(|_| ReadError::LimitExceeded)?;
            }
            read::check_message_candidate(self, id, (had - room) as u64)?;
            if copies.next().is_some() {
                result.next = last.map(ExpiryCursor::WithinPublication);
                break;
            }
            *visited = expires(id, message.expiry());
            // The retained value goes with the last copies.
            if self.is_retained(id)
                && let Some(topic) = message.topic()
            {
                retained_topics_to_release.push(topic.clone());
                result.retained_removed += 1;
            }
            if room == 0 {
                break;
            }
        }
        if matches!(result.next, Some(ExpiryCursor::AfterPublication(_)))
            && following.next().is_none()
        {
            result.next = None;
        }
        result.more = result.next.is_some();
        drop(following);
        if result.removed.is_empty() && result.retained_removed == 0 {
            self.forget_swept(&visited);
            return Ok(result);
        }
        let next_rev = self.next_revision().map_err(|_| ReadError::Unavailable)?;
        self.forget_swept(&visited);
        for topic in retained_topics_to_release {
            self.release_retained_in_place(&topic, false);
        }
        for ended in result.removed.as_slice() {
            self.end_delivery(ended.delivery);
        }
        self.revision = next_rev;
        Ok(result)
    }

    fn set_access_policy(&mut self, policy: mqttiumd_contract::access::SharedAccess) {
        self.access = ReplayAccess(Some(policy));
    }

    fn begin_policy_purge(&mut self) {
        self.purging = true;
    }

    fn purge_unreadable(
        &mut self,
        policy: &dyn mqttiumd_contract::access::AccessCheck,
        scope: &mqttiumd_store_api::PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<mqttiumd_store_api::PolicyPurgePage, ReadError> {
        let page = self.purge_page(policy, scope, after, limit)?;
        self.purging = page.more;
        Ok(page)
    }

    fn queued_counts(&self) -> Result<Vec<mqttiumd_store_api::QueuedCount>, ReadError> {
        Ok(self.queued_by_target())
    }

    fn checkpoint_session_clock(
        &mut self,
        expected: Option<SessionClockAnchor>,
        reading: SessionClockReading,
    ) -> Result<SessionClockAnchor, ReadError> {
        let current = self.session_clock;
        if current != expected {
            return current.ok_or(ReadError::InvalidData);
        }
        let next = SessionClockAnchor::advance(current, reading)?;
        let next_rev = self.next_revision().map_err(|_| ReadError::Unavailable)?;
        self.session_clock = Some(next);
        self.revision = next_rev;
        Ok(next)
    }

    fn collect_receipts(
        &mut self,
        collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        let refused = |why| Ok(ReceiptCollectionReply::Refused(why));
        let request = collection.closure;
        let origin = request.origin;
        if collection.limit == 0 || collection.limit > MAX_COLLECTION_ROWS {
            return refused(ReceiptCollectionRefusal::LimitExceeded);
        }
        if origin.incarnation != self.ledger.incarnation() {
            return refused(ReceiptCollectionRefusal::OriginMismatch);
        }
        if origin.epoch > self.ledger.last_opened() {
            return refused(ReceiptCollectionRefusal::FutureEpoch);
        }
        if origin.epoch.get() == 0 || origin.epoch <= self.collected_through {
            return refused(ReceiptCollectionRefusal::InvalidFrontier);
        }
        let stored = self.frontier_of(origin);
        if stored.is_none() {
            if self.receipt_frontiers.len() >= MAX_RECEIPT_ORIGINS {
                return refused(ReceiptCollectionRefusal::OriginCapacity);
            }
            if !self.initial_receipt_origin_is_compatible(origin)? {
                return refused(ReceiptCollectionRefusal::InvalidFrontier);
            }
        }
        let prior = stored.unwrap_or(ReceiptClosure::empty(origin));
        let closure = if request.through <= prior.through {
            if request.publication_through > prior.publication_through
                || request.payload_through > prior.payload_through
            {
                return refused(ReceiptCollectionRefusal::InvalidFrontier);
            }
            prior
        } else {
            let span = request
                .through
                .get()
                .checked_sub(prior.through.get())
                .ok_or(ReadError::InvalidData)?;
            if span > u64::from(MAX_COLLECTION_ROWS) {
                return refused(ReceiptCollectionRefusal::LimitExceeded);
            }
            if request.publication_through < prior.publication_through
                || request.payload_through < prior.payload_through
            {
                return refused(ReceiptCollectionRefusal::InvalidFrontier);
            }
            let mut meter = read::ReadMeter::new(ReadBudget::COLLECTION);
            for seq in prior.through.get() + 1..=request.through.get() {
                let operation = OperationId::new(
                    origin.incarnation,
                    origin.epoch,
                    origin.owner,
                    OperationSeq::new(seq),
                );
                let record = self.operations.get(&operation);
                let fence = !self.fences.is_empty() && self.fences.contains_key(&operation);
                if record.is_some() && fence {
                    return Err(ReadError::InvalidData);
                }
                let Some(record) = record else {
                    if !fence {
                        return refused(ReceiptCollectionRefusal::Gap);
                    }
                    meter.charge(32)?;
                    continue;
                };
                let rlen = record.canonical_len as usize;
                meter.field(rlen, ReadBudget::COLLECTION.max_field_bytes)?;
                meter.charge(128usize.checked_add(rlen).ok_or(ReadError::LimitExceeded)?)?;
                let admit = match record.cached_bounds.resolve(operation.scope()) {
                    Some(cached) => cached,
                    None => record.recipe.receipt_bounds(operation, record.decision)?,
                };
                if let Some(admit) = admit
                    && (admit.last.sequence() > request.publication_through
                        || admit
                            .payload
                            .is_some_and(|p| p.sequence() > request.payload_through))
                {
                    return refused(ReceiptCollectionRefusal::InvalidFrontier);
                }
            }
            request
        };
        let first = OperationId::new(
            origin.incarnation,
            origin.epoch,
            origin.owner,
            OperationSeq::new(0),
        );
        let last = OperationId::new(
            origin.incarnation,
            origin.epoch,
            origin.owner,
            closure.through,
        );
        let mut keys = Vec::new();
        let ceiling = usize::from(collection.limit) + 1;
        keys.try_reserve_exact(ceiling * 2)
            .map_err(|_| ReadError::AllocationFailed)?;
        let scope = (origin.incarnation, origin.epoch, origin.owner);
        let _ = self.operations.for_each_in_scope_range(
            scope,
            OperationSeq::new(0),
            closure.through,
            |id, _| -> Result<(), ()> {
                if keys.len() < ceiling {
                    keys.push((id, false));
                }
                Ok(())
            },
        );
        if !self.fences.is_empty() {
            keys.extend(
                self.fences
                    .between(first, last)
                    .take(ceiling)
                    .map(|(id, ())| (id, true)),
            );
            keys.sort_unstable();
            if keys.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(ReadError::InvalidData);
            }
        }
        let more = keys.len() > usize::from(collection.limit);
        keys.truncate(usize::from(collection.limit));
        let removed = u16::try_from(keys.len()).map_err(|_| ReadError::LimitExceeded)?;
        let retained = self
            .accounts
            .receipt_slots
            .get()
            .checked_sub(u64::from(removed))
            .ok_or(ReadError::InvalidData)?;
        if stored == Some(closure) && removed == 0 {
            return Ok(ReceiptCollectionReply::Applied {
                closure,
                removed,
                retained,
                more,
            });
        }
        let Some(revision) = self.revision.checked_add(1) else {
            return refused(ReceiptCollectionRefusal::Exhausted);
        };
        if self.durability == Durability::Failing {
            return Ok(ReceiptCollectionReply::PendingOrUnknown);
        }
        self.set_frontier(origin, closure);
        for (operation, fence) in keys {
            if fence {
                self.fences.change(&operation).remove(&operation);
            } else {
                self.remove_operation(&operation);
            }
        }
        if let Some(w) = self.witness_of_mut(origin) {
            w.trim_through(
                closure.publication_through.get(),
                closure.payload_through.get(),
            );
        }
        self.accounts.receipt_slots = ReceiptSlots::new(retained);
        self.revision = revision;
        Ok(ReceiptCollectionReply::Applied {
            closure,
            removed,
            retained,
            more,
        })
    }

    fn receipt_frontier(&self, origin: ReceiptOrigin) -> Result<Option<ReceiptClosure>, ReadError> {
        if origin.incarnation != self.ledger.incarnation() {
            return Err(ReadError::InvalidData);
        }
        Ok(self.frontier_of(origin))
    }

    fn collect_closed_receipts(
        &mut self,
        collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        let refused = |why| Ok(ClosedReceiptReply::Refused(why));
        if collection.limit == 0 || collection.limit > MAX_COLLECTION_ROWS {
            return refused(ReceiptCollectionRefusal::LimitExceeded);
        }
        if self.ledger.phase_of(collection.through) != EpochPhase::Closed {
            return refused(ReceiptCollectionRefusal::FutureEpoch);
        }
        let through = collection.through.max(self.collected_through);
        let incarnation = self.ledger.incarnation();
        let start = OperationId::new(
            incarnation,
            RunEpoch::new(1),
            LogicalOwnerId::new(0),
            OperationSeq::new(0),
        );
        let end = OperationId::new(
            incarnation,
            through,
            LogicalOwnerId::new(u64::MAX),
            OperationSeq::new(u64::MAX),
        );
        let mut keys = Vec::new();
        let ceiling = usize::from(collection.limit) + 1;
        keys.try_reserve_exact(ceiling * 2)
            .map_err(|_| ReadError::AllocationFailed)?;
        keys.extend(
            self.operations
                .iter_ordered()
                .into_iter()
                .skip_while(|(id, _)| *id < start)
                .take_while(|(id, _)| *id <= end)
                .take(ceiling)
                .map(|(id, _)| (id, false)),
        );
        keys.extend(
            self.fences
                .between(start, end)
                .take(ceiling)
                .map(|(id, ())| (id, true)),
        );
        keys.sort_unstable();
        if keys.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(ReadError::InvalidData);
        }
        let origin_start = ReceiptOrigin {
            incarnation,
            epoch: RunEpoch::new(1),
            owner: LogicalOwnerId::new(0),
        };
        let origin_end = ReceiptOrigin {
            incarnation,
            epoch: through,
            owner: LogicalOwnerId::new(u64::MAX),
        };
        let mut origins = Vec::new();
        origins
            .try_reserve_exact(ceiling)
            .map_err(|_| ReadError::AllocationFailed)?;
        origins.extend(
            self.receipt_frontiers
                .range(origin_start..=origin_end)
                .take(ceiling)
                .map(|(origin, _)| *origin),
        );
        let more = keys
            .len()
            .checked_add(origins.len())
            .ok_or(ReadError::LimitExceeded)?
            > usize::from(collection.limit);
        keys.truncate(usize::from(collection.limit));
        origins.truncate(usize::from(collection.limit) - keys.len());
        let removed = u16::try_from(keys.len()).map_err(|_| ReadError::LimitExceeded)?;
        let removed_origins = u16::try_from(origins.len()).map_err(|_| ReadError::LimitExceeded)?;
        let retained = self
            .accounts
            .receipt_slots
            .get()
            .checked_sub(u64::from(removed))
            .ok_or(ReadError::InvalidData)?;
        if through == self.collected_through && removed == 0 && removed_origins == 0 {
            return Ok(ClosedReceiptReply::Applied {
                through,
                removed,
                removed_origins,
                retained,
                more,
            });
        }
        let Some(revision) = self.revision.checked_add(1) else {
            return refused(ReceiptCollectionRefusal::Exhausted);
        };
        if self.durability == Durability::Failing {
            return Ok(ClosedReceiptReply::PendingOrUnknown);
        }
        self.collected_through = through;
        for (id, fence) in keys {
            if fence {
                self.fences.change(&id).remove(&id);
            } else {
                self.remove_operation(&id);
            }
        }
        for origin in origins {
            self.remove_frontier(&origin);
            self.remove_witness(&origin);
        }
        self.accounts.receipt_slots = ReceiptSlots::new(retained);
        self.revision = revision;
        Ok(ClosedReceiptReply::Applied {
            through,
            removed,
            removed_origins,
            retained,
            more,
        })
    }

    fn ledger(&self) -> Result<EpochLedger, ReadError> {
        Ok(self.ledger)
    }

    fn limits(&self) -> Result<Limits, ReadError> {
        Ok(self.limits)
    }

    fn open_epoch(&mut self, command: &OpenEpoch) -> Result<OpeningOutcome, ReadError> {
        if let LedgerOpening::Opens { ledger } = self.ledger.open(command) {
            if !self.validated {
                read::check_inventory_bound(&self.tables())?;
            }
            let now = self.session_clock.map(|anchor| anchor.logical);
            let mut expired = Vec::new();
            expired
                .try_reserve_exact(self.sessions.len())
                .map_err(|_| ReadError::AllocationFailed)?;
            let mut to_detach: Vec<(SessionId, SessionDetachment)> = Vec::new();
            for (&id, row) in self.sessions.iter() {
                match row.expiry {
                    SessionExpiry::OnDisconnect => expired.push(id),
                    SessionExpiry::Never => {}
                    SessionExpiry::After(_) => {
                        let now = now.ok_or(ReadError::InvalidData)?;
                        if let Some(detached) = row.detached() {
                            if detached.deadline.is_some_and(|deadline| deadline <= now) {
                                expired.push(id);
                            }
                        } else {
                            let detach = SessionDetachment {
                                operation: self
                                    .sessions
                                    .opened_by(id, row)
                                    .ok_or(ReadError::InvalidData)?,
                                deadline: Some(
                                    row.expiry
                                        .deadline(now)
                                        .flatten()
                                        .ok_or(ReadError::InvalidData)?,
                                ),
                            };
                            to_detach.push((id, detach));
                        }
                    }
                }
            }
            // Preflight all session cancellations before mutating.
            let mut cancel_plans = Vec::with_capacity(expired.len());
            for session in expired {
                // Counted only: a stop is heard at the step that follows.
                let _ = mqttiumd_store_api::progress::advance();
                let plan = self
                    .preflight_cancel_session(session)
                    .map_err(|_| ReadError::InvalidData)?;
                cancel_plans.push((session, plan));
            }
            if let Ok(next_rev) = self.next_revision() {
                self.ledger = ledger;
                // No identity of the epoch just opened exists in any table:
                // the core mints them only in an open epoch, and a command of
                // an epoch not yet open was rejected without executing. Its
                // scopes are therefore as clean as those of a created store,
                // whatever this store was reopened from; the first admission
                // of the epoch sets the high-water marks again.
                self.hot_scope_clean = true;
                self.hot_scope = None;
                self.hot_max_pub_seq = 0;
                self.hot_max_payload_seq = 0;
                // The connections are lost at the first instant of the start.
                let now = now.unwrap_or(AT_ONCE);
                for will in self.wills.armed() {
                    let due = (self.wills.get(will)).and_then(|intent| {
                        let session = self.sessions.get(&intent.session)?;
                        Some(intent.spec.due(now, session.expiry))
                    });
                    let wills = self.wills.change(&will);
                    wills.set_due(will, due.unwrap_or(AT_ONCE), now);
                }
                for (id, detach) in to_detach {
                    if let Some(row) = self.sessions.change(&id).get_mut(&id) {
                        row.detached = Some(Box::new(detach));
                    }
                }
                for (session, plan) in cancel_plans {
                    let _ = mqttiumd_store_api::progress::advance();
                    self.cancel_session_in_place(session, plan);
                }
                self.revision = next_rev;
            }
        }
        Ok(OpeningOutcome::read(&self.ledger, command))
    }

    fn apply(&mut self, command: &Command) -> Applied {
        self.trim_kept();
        self.run(command)
    }

    fn established(&self, operation: OperationId) -> Result<Option<StoreOutcome>, ReadError> {
        Ok(match self.established_inner(operation) {
            Established::Outcome(settled) => Some(settled.outcome()),
            Established::Absent => None,
        })
    }

    fn resolve_and_fence(&mut self, operation: OperationId) -> Resolved {
        let settled = |outcome| Resolved {
            outcome,
            fenced_now: false,
        };
        match self.established_inner(operation) {
            Established::Outcome(established) => settled(established.outcome()),
            Established::Absent => {
                if !self.receipt_capacity(operation, None) {
                    return settled(StoreOutcome::PendingOrUnknown);
                }
                let Ok(next_accounts) = self.charged(self.accounts, Accounts::RECEIPT) else {
                    return settled(StoreOutcome::PendingOrUnknown);
                };
                let Ok(next_rev) = self.next_revision() else {
                    return settled(StoreOutcome::PendingOrUnknown);
                };
                self.accounts = next_accounts;
                self.fences.change(&operation).insert(operation, ());
                self.revision = next_rev;
                Resolved {
                    outcome: StoreOutcome::RejectedCertain(RejectReason::Fenced),
                    fenced_now: true,
                }
            }
        }
    }

    fn admin(&mut self, command: AdminCommand) -> Result<AdminDone, AdminRefused> {
        match command {
            AdminCommand::CreateSession { client_id } => {
                if client_id.len() > MAX_CLIENT_ID_BYTES {
                    return Err(AdminRefused::ClientIdTooLong);
                }
                if self.active_by_client.contains_key(client_id.as_slice()) {
                    return Err(AdminRefused::DuplicateClientId);
                }
                if self.active_sessions >= self.limits.max_sessions {
                    return Err(AdminRefused::TableFull);
                }
                if !self.owners.have(&client_id) {
                    return Err(AdminRefused::WriteFailed);
                }
                let session = self.next_session;
                let next_session = session
                    .checked_next()
                    .map_err(|_| AdminRefused::Exhausted)?;
                let next_rev = self
                    .next_revision()
                    .map_err(|_| AdminRefused::WriteFailed)?;
                let revision = Revision::new(1);
                let cid = SharedBytes::copy_from(&client_id, MAX_CLIENT_ID_BYTES)
                    .map_err(|_| AdminRefused::ClientIdTooLong)?;
                self.next_session = next_session;
                self.sessions.change(&session).insert(
                    session,
                    VSession::new(
                        cid.clone(),
                        None,
                        revision,
                        SessionState::Active,
                        SessionExpiry::Never,
                        None,
                    ),
                    None,
                );
                self.active_sessions += 1;
                self.active_by_client.insert(cid, session);
                self.revision = next_rev;
                Ok(AdminDone::SessionCreated { session, revision })
            }
            AdminCommand::AddRoute {
                topic,
                session,
                qos,
            } => {
                if topic.len() > self.limits.max_topic_bytes {
                    return Err(AdminRefused::TopicTooLong);
                }
                if !mqttiumd_contract::topic::valid_filter(&topic) {
                    return Err(AdminRefused::Inconsistent);
                }
                match self.sessions.get(&session) {
                    Some(record) if record.state == SessionState::Active => {}
                    _ => return Err(AdminRefused::UnknownSession),
                }
                if let Some(targets) = self.routes.get(topic.as_slice()) {
                    if targets.get(session).is_some() {
                        return Err(AdminRefused::DuplicateTarget);
                    }
                    if targets.len() >= self.limits.max_route_targets {
                        return Err(AdminRefused::TableFull);
                    }
                }
                if self.total_routes >= self.limits.max_subscriptions
                    || self.subscriptions_of(session) >= self.limits.max_subscriptions_per_session
                {
                    return Err(AdminRefused::TableFull);
                }
                let next_route_rev = self
                    .route_revision
                    .checked_next()
                    .map_err(|_| AdminRefused::Exhausted)?;
                let next_rev = self
                    .next_revision()
                    .map_err(|_| AdminRefused::WriteFailed)?;
                let filter = text_of(&self.routes, &topic);
                self.routes
                    .change(&filter)
                    .get_or_insert_default(filter.clone())
                    .push(RouteTarget {
                        session,
                        qos,
                        options: SubscriptionOptions::DEFAULT,
                        identifier: None,
                    });
                self.total_routes += 1;
                self.routes_by_session
                    .entry(session)
                    .or_default()
                    .insert(filter);
                self.route_revision = next_route_rev;
                self.revision = next_rev;
                Ok(AdminDone::RouteAdded {
                    route_revision: self.route_revision,
                })
            }
            AdminCommand::DeleteSession { session } => {
                let plan = self.preflight_cancel_session(session)?;
                let next_rev = self
                    .next_revision()
                    .map_err(|_| AdminRefused::WriteFailed)?;
                self.cancel_session_in_place(session, plan);
                self.revision = next_rev;
                Ok(AdminDone::SessionDeleted)
            }
            AdminCommand::CollectClosedEpochs { through } => {
                if self.ledger.phase_of(through) != EpochPhase::Closed {
                    return Err(AdminRefused::EpochNotClosed);
                }
                let collected = through.max(self.collected_through);
                let retired = |operation: &OperationId| {
                    operation.epoch() <= collected && operation.epoch().get() != 0
                };
                let op_keys = self.operations.keys();
                let mut freed = 0u64;
                for operation in op_keys.iter().chain(self.fences.keys()) {
                    if retired(operation) {
                        freed = freed.checked_add(1).ok_or(AdminRefused::Exhausted)?;
                    }
                }
                let next_receipts = self
                    .accounts
                    .receipt_slots
                    .checked_sub(ReceiptSlots::new(freed))
                    .ok_or(AdminRefused::Inconsistent)?;
                let next_rev = self
                    .next_revision()
                    .map_err(|_| AdminRefused::WriteFailed)?;
                self.collected_through = collected;
                self.accounts.receipt_slots = next_receipts;
                for op in op_keys {
                    if retired(&op) {
                        self.remove_operation(&op);
                    }
                }
                let fences = self.fences.keys().filter(|op| retired(op)).copied();
                for op in fences.collect::<Vec<_>>() {
                    self.fences.change(&op).remove(&op);
                }
                if self
                    .hot_witness
                    .as_ref()
                    .is_some_and(|(o, _)| o.epoch <= collected && o.epoch.get() != 0)
                {
                    self.hot_witness = None;
                }
                self.witnesses
                    .retain(|origin, _| !(origin.epoch <= collected && origin.epoch.get() != 0));
                self.revision = next_rev;
                Ok(AdminDone::Collected)
            }
        }
    }

    fn recover_with_budget(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        read::recover_page(self, cursor, limit, budget)
    }

    fn read_work_within(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        until: Option<DeliveryId>,
        limit: usize,
        bytes: u64,
    ) -> Result<WorkPage, ReadError> {
        read::work_page(self, session, after, until, limit, bytes)
    }

    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError> {
        read::build_snapshot(self, budget)
    }
}
