//! High-throughput indexed in-memory store (`VolatileStore`, ADR 0052) with
//! optional periodic atomic Schema-18 / Schema-19 SQLite snapshots.
//!
//! Preserves 100% of the `DurableStore` contract (including exact guards,
//! accounting, receipt retirement, retained replay, message expiry, and Will
//! semantics) while eliminating per-command disk fsyncs and full-state clones.
//! Every write command executes check-then-mutate atomically in O(1)/O(log N)
//! time using maintained secondary indices and zero-copy `SharedBytes` blobs.

#![forbid(unsafe_code)]

pub mod log;
mod order;
mod policy_purge;
mod read;
#[cfg(test)]
mod session_end_size;
mod snapshot;
mod tables;
mod witness;

use std::collections::{BTreeMap, BTreeSet};

use mqttiumd_contract::capacity::{
    BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References, Resource,
};
use mqttiumd_contract::command::{
    AdmitPublication, ChangeSubscriptions, ClaimDelivery, Command, ConsumeDelivery, Costs,
    DeliveryCause, EpochLedger, EpochPhase, FinishDelivery, InlineClaim, LedgerOpening, OpenEpoch,
    Recipe, ReleaseInbound,
};
use mqttiumd_contract::effects::InboundPhase;
use mqttiumd_contract::flat_map::{ScopedSeqMap, SegmentedMap, SegmentedSet};
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, LogicalOwnerId, OperationId, OperationSeq, OutboundPacketId,
    PayloadId, PayloadSeq, PublicationId, PublicationSeq, Revision, RunEpoch, SessionId,
    StoreIncarnation,
};
use mqttiumd_contract::message_expiry::{
    ExpireDelivery, ExpiringAdmission, ExpiryState, MarkDeliveryStarted, MessageExpiry, MessageTime,
};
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
use mqttiumd_contract::replay_page;
use mqttiumd_contract::retained::RetainMask;
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_contract::session::{
    SessionAction, SessionCancellations, SessionChange, SessionDetachment, SessionEndReason,
    SessionExpiry, SessionGuard, SessionLifecycle,
};
use mqttiumd_contract::will::{WillIntent, WillPublication, WillState};
use mqttiumd_store_api::{
    Accounts, AdminCommand, AdminDone, AdminRefused, Applied, Decision, Durability, DurableState,
    DurableStore, ExpiredDelivery, ExpiryCursor, Held, InboundRecord, InventoryRows, Kept, Limits,
    MAX_CLIENT_ID_BYTES, MESSAGE_EXPIRY_SWEEP_DELIVERIES, MESSAGE_EXPIRY_SWEEP_PUBLICATIONS,
    MessageExpirySweep, ObligationPhase, ObligationRecord, OpenReceipts, OutboundRecord,
    ReadBudget, ReadError, RecoveryCursor, RecoveryPage, RecoveryRefused, Resolved, RetainedRecord,
    RouteTarget, RunLimits, SessionClockAnchor, SessionClockReading, SessionState, Settled,
    UnknownCause, WillPage, WorkPage, exceeds, publication_bytes, will_content,
};

pub use log::{LOG_MAX_GROUP, LogStore};
pub use mqttiumd_store_sqlite::{GroupRefused, MAX_GROUP, OpenError, StoragePolicy};
pub use snapshot::VolatileHandle;

use order::{NumberSet, PublicationOrder};
use tables::{OriginOpTable, RouteTargets, SessionObligations, SessionTable, VRecipe, VSession};
use witness::{CachedBounds, IdentityBounds, OriginWitness};

#[derive(Clone, Debug)]
pub(crate) struct VPublication {
    pub expiry: Option<Box<MessageExpiry>>,
    pub properties: Option<std::sync::Arc<mqttiumd_contract::properties::PublishProperties>>,
    pub retained_version: Option<PublicationId>,
    pub operation: OperationId,
    pub source: SessionId,
    pub topic: SharedBytes,
    pub qos: Qos,
    pub retain: bool,
    pub payload: PayloadId,
}

impl VPublication {
    #[inline]
    pub(crate) fn expiry(&self) -> Option<MessageExpiry> {
        self.expiry.as_deref().copied()
    }

    /// What it holds beside its payload (`publication_bytes`).
    #[inline]
    pub(crate) fn own_bytes(&self) -> u64 {
        publication_bytes(self.topic.as_slice(), self.properties.as_deref())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct VPayload {
    pub bytes: SharedBytes,
    pub references: u64,
}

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

/// One live one-to-one QoS 1 inline claim held as a single row.
///
/// A strictly fresh QoS 1 admission (no inbound exchange, no retain, no
/// expiry, no properties, no Will) with exactly one exact live target that
/// it claims inline is stored here instead of in `publications`,
/// `publications_by_payload`, `payloads`, `obligations`, `obligations_by_pub`
/// and `outbound`; `obligations_by_target` and `outbound_by_target_pi` still
/// index it. The row stands for exactly the general rows of `publication`,
/// `payload_row`, `obligation` and `outbound` (delivery index 0, one payload
/// reference): every reader merges it, and every command other than the
/// admission and its finish first moves it to the general tables
/// (`spill_inline_live`), which changes nothing observable.
#[derive(Clone, Debug)]
pub(crate) struct InlineLive {
    /// The admission's operation, which is also the claim of its delivery.
    pub operation: OperationId,
    pub payload_id: PayloadId,
    pub source: SessionId,
    pub target: SessionId,
    pub target_revision: Revision,
    pub packet_id: OutboundPacketId,
    pub order_rev: Revision,
    pub topic: SharedBytes,
    pub payload: SharedBytes,
}

impl InlineLive {
    pub(crate) fn publication(&self) -> VPublication {
        VPublication {
            expiry: None,
            properties: None,
            retained_version: None,
            operation: self.operation,
            source: self.source,
            topic: self.topic.clone(),
            qos: Qos::AtLeastOnce,
            retain: false,
            payload: self.payload_id,
        }
    }

    /// Its publication and payload rows, by value: what
    /// `VolatileStore::materialize_inline` writes once the row is gone.
    fn into_rows(self) -> (VPublication, VPayload) {
        let payload = VPayload {
            bytes: self.payload,
            references: 1,
        };
        let publication = VPublication {
            expiry: None,
            properties: None,
            retained_version: None,
            operation: self.operation,
            source: self.source,
            topic: self.topic,
            qos: Qos::AtLeastOnce,
            retain: false,
            payload: self.payload_id,
        };
        (publication, payload)
    }

    pub(crate) fn payload_row(&self) -> VPayload {
        VPayload {
            bytes: self.payload.clone(),
            references: 1,
        }
    }

    pub(crate) const fn obligation(&self) -> ObligationRecord {
        ObligationRecord {
            retain: false,
            target: self.target,
            target_revision: self.target_revision,
            qos: Qos::AtLeastOnce,
            cause: DeliveryCause::LiveExact,
            phase: ObligationPhase::Pending,
            order_rev: self.order_rev,
        }
    }

    pub(crate) const fn outbound(&self) -> OutboundRecord {
        OutboundRecord {
            started: false,
            target: self.target,
            target_revision: self.target_revision,
            packet_id: self.packet_id,
            claim: self.operation,
        }
    }
}

#[derive(Clone, Copy)]
struct Admission<'a> {
    expiry: Option<MessageExpiry>,
    properties: Option<&'a std::sync::Arc<mqttiumd_contract::properties::PublishProperties>>,
    operation: OperationId,
    request: Option<mqttiumd_contract::ids::RequestId>,
    /// A Will's frozen ClientID and owner; None for a client's PUBLISH.
    will_source: Option<(&'a [u8], Option<&'a SharedBytes>)>,
    publication: PublicationId,
    source_session: SessionId,
    source_revision: Revision,
    inbound: Option<(InboundPacketId, mqttiumd_contract::ids::ExchangeId)>,
    route_revision: Revision,
    qos: Qos,
    retain: bool,
    topic: &'a SharedBytes,
    payload: mqttiumd_contract::command::PayloadRef,
    costs: mqttiumd_contract::command::Costs,
    targets: &'a [mqttiumd_contract::command::Target],
    kept: Kept,
}

impl<'a> From<&'a AdmitPublication> for Admission<'a> {
    fn from(a: &'a AdmitPublication) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: a.operation,
            request: Some(a.request),
            will_source: None,
            publication: a.publication,
            source_session: a.source.session,
            source_revision: a.source.session_revision,
            inbound: Some((a.source.packet_id, a.source.exchange)),
            route_revision: a.route_revision,
            qos: a.qos,
            retain: a.retain,
            topic: &a.topic,
            payload: a.payload,
            costs: a.costs,
            targets: a.targets.as_slice(),
            kept: Kept::Whole,
        }
    }
}

impl<'a> From<&'a mqttiumd_contract::retained::RetainedQos0> for Admission<'a> {
    fn from(a: &'a mqttiumd_contract::retained::RetainedQos0) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: a.operation,
            request: Some(a.request),
            will_source: None,
            publication: a.publication,
            source_session: a.session,
            source_revision: a.session_revision,
            inbound: None,
            route_revision: a.route_revision,
            qos: Qos::AtMostOnce,
            retain: true,
            topic: &a.topic,
            payload: a.payload,
            costs: a.costs,
            targets: a.targets.as_slice(),
            kept: Kept::Whole,
        }
    }
}

impl Admission<'_> {
    /// The same message at QoS 0, of which `kept` is kept: no copy.
    fn keeping(self, kept: Kept) -> Self {
        let value = self.payload.length.get() > 0;
        Self {
            targets: &[],
            costs: Costs {
                references: References::new(u64::from(value)),
                ..self.costs
            },
            kept,
            ..self
        }
    }
}

enum Established {
    Outcome(Settled),
    Absent,
}

#[derive(Clone, Copy)]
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
    pub(crate) limits: Limits,
    pub(crate) accounts: Accounts,
    pub(crate) next_session: SessionId,
    pub(crate) session_clock: Option<SessionClockAnchor>,
    pub(crate) route_revision: Revision,
    pub(crate) sessions: SessionTable,
    pub(crate) routes: BTreeMap<Vec<u8>, RouteTargets>,
    pub(crate) operations: OriginOpTable<VOperation>,
    pub(crate) fences: BTreeSet<OperationId>,
    pub(crate) receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    pub(crate) hot_frontier: Option<(ReceiptOrigin, ReceiptClosure)>,
    pub(crate) retained: BTreeMap<Vec<u8>, RetainedRecord>,
    pub(crate) wills: BTreeMap<OperationId, WillIntent>,
    pub(crate) publications: ScopedSeqMap<PublicationId, VPublication>,
    pub(crate) payloads: ScopedSeqMap<PayloadId, VPayload>,
    pub(crate) obligations: ScopedSeqMap<DeliveryId, ObligationRecord>,
    pub(crate) inbound: BTreeMap<(SessionId, InboundPacketId), InboundRecord>,
    pub(crate) outbound: ScopedSeqMap<DeliveryId, OutboundRecord>,
    /// Live one-to-one QoS 1 inline claims, by publication (`InlineLive`).
    pub(crate) inline_live: ScopedSeqMap<PublicationId, InlineLive>,
    // Maintained secondary indices for O(1)/O(log N) operations:
    pub(crate) active_sessions: usize,
    pub(crate) active_by_client: BTreeMap<SharedBytes, SessionId>,
    pub(crate) total_routes: usize,
    pub(crate) routes_by_session: BTreeMap<SessionId, BTreeSet<Vec<u8>>>,
    pub(crate) obligations_by_target: SegmentedMap<SessionId, SessionObligations>,
    /// The indexes of the live deliveries of each publication.
    pub(crate) obligations_by_pub: ScopedSeqMap<PublicationId, NumberSet>,
    /// The publications of `publications`, and any other a delivery names.
    pub(crate) publication_order: PublicationOrder,
    pub(crate) inbound_by_pub: ScopedSeqMap<PublicationId, u32>,
    pub(crate) outbound_by_target_pi: SegmentedSet<(SessionId, OutboundPacketId)>,
    pub(crate) publications_by_payload: ScopedSeqMap<PayloadId, u32>,
    pub(crate) retained_by_pub: ScopedSeqMap<PublicationId, Vec<u8>>,
    pub(crate) wills_by_client: BTreeMap<Vec<u8>, usize>,
    pub(crate) hot_witness: Option<(ReceiptOrigin, OriginWitness)>,
    pub(crate) witnesses: BTreeMap<ReceiptOrigin, OriginWitness>,
    pub(crate) open_receipts: OpenReceipts,
    pub(crate) expiring_publications: usize,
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
    /// Test observability (`admission_paths`), never part of durable state.
    pub(crate) paths: AdmissionPaths,
    /// The access policy the retained replay serves under, installed by
    /// `DurableStore::set_access_policy`; never part of durable state.
    pub(crate) access: ReplayAccess,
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

/// The retained publications a replay serves, in the order it numbers its
/// copies, each with the QoS its filter grants.
pub(crate) type Replays = Vec<(PublicationId, Qos)>;

/// What the access policy decides of a command.
pub(crate) enum Ruling {
    /// Nothing the command does not say.
    AsIs,
    /// The fence of a purge refuses it.
    Fenced,
    /// Its retained replay serves `chosen`; `withheld`: the filters matched
    /// another value, which the policy kept from it.
    Replays { chosen: Replays, withheld: bool },
}

/// When a retained replay was observed, if it carries it.
fn observed(recipe: &Recipe) -> Option<MessageTime> {
    match recipe {
        Recipe::TimedReplaySubscriptions(value) => Some(value.observed),
        _ => None,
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

/// How committed admissions were held, and how many inline rows were moved
/// to the general tables. Counted since the store was created or reopened.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AdmissionPaths {
    /// Committed admissions (`PublicationAdmitted` or `RetainedQos0Stored`).
    pub admitted: u64,
    /// Of those, the ones held as one inline row.
    pub compact: u64,
    /// Inline rows moved to the general tables (spilled or finished there).
    pub spilled: u64,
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

    /// Whether any publication in memory carries a message expiry interval or
    /// the store still requires full validation scans.
    #[inline]
    #[must_use]
    pub fn has_expiring_publications(&self) -> bool {
        self.expiring_publications != 0 || !self.validated
    }

    #[inline]
    fn insert_publication(&mut self, id: PublicationId, publication: VPublication) {
        self.note_identities(id, publication.payload);
        if publication.expiry.is_some() {
            self.expiring_publications += 1;
        }
        self.publication_order.insert(id);
        if let Some(prev) = self.publications.insert(id, publication)
            && prev.expiry.is_some()
        {
            self.expiring_publications = self.expiring_publications.saturating_sub(1);
        }
    }

    /// The publication leaves, and the account with it.
    #[inline]
    fn remove_publication(&mut self, id: &PublicationId) -> Option<VPublication> {
        let removed = self.publications.remove(id)?;
        self.accounts.publication_bytes -= removed.own_bytes();
        self.publication_order.remove(*id);
        if removed.expiry.is_some() {
            self.expiring_publications = self.expiring_publications.saturating_sub(1);
        }
        Some(removed)
    }

    /// Number of live one-to-one QoS 1 inline claims held as single rows.
    ///
    /// Test observability, not API: the parity tests use it to prove the
    /// compact representation was reached. It says nothing about durable
    /// state, and no cargo feature gates it.
    #[doc(hidden)]
    #[must_use]
    pub fn compact_live_rows(&self) -> usize {
        self.inline_live.len()
    }

    /// Admissions committed and held compact, and inline rows spilled, since
    /// this store was created or reopened.
    ///
    /// Test and measurement observability, not API (see `compact_live_rows`).
    #[doc(hidden)]
    #[must_use]
    pub const fn admission_paths(&self) -> AdmissionPaths {
        self.paths
    }

    /// The publication row of `id`, general or inline.
    pub(crate) fn publication_view(
        &self,
        id: &PublicationId,
    ) -> Option<std::borrow::Cow<'_, VPublication>> {
        match self.publications.get(id) {
            Some(row) => Some(std::borrow::Cow::Borrowed(row)),
            None => self
                .inline_live
                .get(id)
                .map(|row| std::borrow::Cow::Owned(row.publication())),
        }
    }

    /// The payload row `payload` of publication `publication`, general or
    /// inline.
    pub(crate) fn payload_view(
        &self,
        publication: &PublicationId,
        payload: &PayloadId,
    ) -> Option<std::borrow::Cow<'_, VPayload>> {
        match self.payloads.get(payload) {
            Some(row) => Some(std::borrow::Cow::Borrowed(row)),
            None => self
                .inline_live
                .get(publication)
                .filter(|row| row.payload_id == *payload)
                .map(|row| std::borrow::Cow::Owned(row.payload_row())),
        }
    }

    /// The obligation of `delivery`, general or inline.
    pub(crate) fn obligation_view(&self, delivery: &DeliveryId) -> Option<ObligationRecord> {
        match self.obligations.get(delivery) {
            Some(row) => Some(*row),
            None if delivery.index == 0 => self
                .inline_live
                .get(&delivery.publication)
                .map(InlineLive::obligation),
            None => None,
        }
    }

    /// The outbound claim of `delivery`, general or inline.
    pub(crate) fn outbound_view(&self, delivery: &DeliveryId) -> Option<OutboundRecord> {
        match self.outbound.get(delivery) {
            Some(row) => Some(*row),
            None if delivery.index == 0 => self
                .inline_live
                .get(&delivery.publication)
                .map(InlineLive::outbound),
            None => None,
        }
    }

    /// Writes the general rows an inline row stands for; the indexes it
    /// shares with them (`obligations_by_target`, `outbound_by_target_pi`)
    /// and the accounts already hold it.
    fn materialize_inline(&mut self, publication: PublicationId, row: InlineLive) {
        let delivery = DeliveryId {
            publication,
            index: 0,
        };
        let (obligation, outbound, payload_id) = (row.obligation(), row.outbound(), row.payload_id);
        let (record, payload) = row.into_rows();
        self.publication_order.insert(publication);
        self.publications.insert(publication, record);
        *self
            .publications_by_payload
            .get_or_insert_default(payload_id) += 1;
        self.obligations.insert(delivery, obligation);
        self.obligations_by_pub
            .get_or_insert_default(publication)
            .insert(u64::from(delivery.index));
        self.outbound.insert(delivery, outbound);
        self.payloads.insert(payload_id, payload);
    }

    /// The inline rows, taken: an empty map for as many replaces them.
    fn take_inline_live(&mut self) -> ScopedSeqMap<PublicationId, InlineLive> {
        let emptied = ScopedSeqMap::with_limit(max_rows(self.limits));
        core::mem::replace(&mut self.inline_live, emptied)
    }

    /// Moves every inline row to the general tables. Representation only:
    /// every reader returns the same before and after.
    fn spill_inline_live(&mut self) {
        if self.inline_live.is_empty() {
            return;
        }
        let rows = self.take_inline_live();
        for (publication, row) in rows.into_entries() {
            self.paths.spilled += 1;
            self.materialize_inline(publication, row);
        }
    }

    /// Moves the inline rows `moves` selects to the general tables and keeps
    /// the others inline. Representation only, like `spill_inline_live`.
    fn spill_inline_where(&mut self, mut moves: impl FnMut(PublicationId, &InlineLive) -> bool) {
        if self.inline_live.is_empty() {
            return;
        }
        let mut rows = self.take_inline_live();
        rows.retain(|publication, row| {
            if moves(publication, row) {
                self.paths.spilled += 1;
                self.materialize_inline(publication, row.clone());
                false
            } else {
                true
            }
        });
        self.inline_live = rows;
    }

    /// Moves the inline rows a session lifecycle command can observe: those
    /// whose target is the session it opens, takes over, detaches, expires or
    /// closes. Such a command reads and ends only that session's deliveries
    /// (`preflight_cancel_session`, `cancel_session_in_place`) and its Will;
    /// it reads no other session's delivery, no publication source and no
    /// payload. A Will that is published, or a store that is not validated
    /// (where the current session is found by a scan), moves every row.
    fn spill_inline_for_session(&mut self, command: &SessionLifecycle) {
        if !self.validated || matches!(command.action, SessionAction::EndWill { publish: true, .. })
        {
            return self.spill_inline_live();
        }
        if let Some(session) = self.session_of(command) {
            self.spill_inline_where(|_, row| row.target == session);
        }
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

    /// Moves the inline row of `publication`, if any, to the general tables.
    fn spill_inline_one(&mut self, publication: &PublicationId) {
        if let Some(row) = self.inline_live.remove(publication) {
            self.paths.spilled += 1;
            self.materialize_inline(*publication, row);
        }
    }

    /// Whether `recipe` is answered without first moving the inline rows to
    /// the general tables: admissions (which move them themselves when they
    /// are not strictly fresh), finishes (which finish an inline row in place
    /// or move it), inbound releases (which only reach QoS 2 rows) and
    /// subscription changes. A subscription change reads and writes routes,
    /// the session and the accounts; with a replay it also reads retained
    /// publications (never inline) and inserts new publications whose
    /// identities `identity_was_used` checked, having moved any inline row
    /// in that identity range first.
    fn handles_inline_rows(recipe: &Recipe) -> bool {
        matches!(
            recipe,
            Recipe::AnnotatedPublication(_)
                | Recipe::AdmitPublication(_)
                | Recipe::ClaimedPublication(_)
                | Recipe::MultiClaimedPublication(_)
                | Recipe::RetainedPublication(_)
                | Recipe::RetainedQos0(_)
                | Recipe::ExpiringPublication(_)
                | Recipe::FinishDelivery(_)
                | Recipe::ReleaseInbound(_)
                | Recipe::ChangeSubscriptions(_)
                | Recipe::UpdateSubscriptions(_)
                | Recipe::ReplaySubscriptions(_)
                | Recipe::TimedReplaySubscriptions(_)
        )
    }

    /// Creates an empty volatile store. No epoch is open in it.
    #[must_use]
    pub fn create(incarnation: StoreIncarnation, limits: Limits) -> Self {
        let rows = max_rows(limits);
        Self {
            ledger: EpochLedger::fresh(incarnation),
            collected_through: RunEpoch::new(0),
            revision: 0,
            limits,
            accounts: Accounts::NONE,
            next_session: SessionId::new(1),
            session_clock: None,
            route_revision: Revision::new(0),
            sessions: SessionTable::new(limits.max_sessions),
            routes: BTreeMap::new(),
            operations: OriginOpTable::new(),
            fences: BTreeSet::new(),
            receipt_frontiers: BTreeMap::new(),
            hot_frontier: None,
            retained: BTreeMap::new(),
            wills: BTreeMap::new(),
            publications: ScopedSeqMap::with_limit(rows),
            payloads: ScopedSeqMap::with_limit(rows),
            obligations: ScopedSeqMap::with_limit(rows),
            inbound: BTreeMap::new(),
            outbound: ScopedSeqMap::with_limit(rows),
            inline_live: ScopedSeqMap::with_limit(rows),
            active_sessions: 0,
            active_by_client: BTreeMap::new(),
            total_routes: 0,
            routes_by_session: BTreeMap::new(),
            obligations_by_target: SegmentedMap::with_limit(limits.max_sessions),
            obligations_by_pub: ScopedSeqMap::with_limit(rows),
            publication_order: PublicationOrder::default(),
            inbound_by_pub: ScopedSeqMap::with_limit(rows),
            outbound_by_target_pi: SegmentedSet::with_limit(rows),
            publications_by_payload: ScopedSeqMap::with_limit(rows),
            retained_by_pub: ScopedSeqMap::with_limit(limits.max_retained_topics),
            wills_by_client: BTreeMap::new(),
            hot_witness: None,
            witnesses: BTreeMap::new(),
            open_receipts: OpenReceipts::default(),
            expiring_publications: 0,
            hot_scope_clean: true,
            hot_scope: None,
            hot_max_pub_seq: 0,
            hot_max_payload_seq: 0,
            validated: true,
            durability: Durability::Available,
            paths: AdmissionPaths::default(),
            access: ReplayAccess::default(),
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

    /// `import`, for a state without retained replays under way.
    ///
    /// # Panics
    ///
    /// If there is one: it is not left out of the store without a word.
    #[must_use]
    pub fn reopen(state: DurableState) -> Self {
        Self::import(state).expect("a state without retained replays under way")
    }

    /// A store of all `state` holds (such as a SQLite snapshot), or none: it
    /// has no place for a retained replay under way.
    pub(crate) fn import(state: DurableState) -> Result<Self, OpenError> {
        if !state.replay_streams.is_empty() {
            return Err(OpenError::UnsupportedReplays);
        }
        let mut active_sessions = 0usize;
        let mut active_by_client = BTreeMap::new();
        let mut dup_active_client = false;
        let rows = max_rows(state.limits);
        let mut sessions = SessionTable::new(state.limits.max_sessions);
        for (id, row) in state.sessions {
            let active = row.state == SessionState::Active;
            sessions.insert_record(id, row);
            if active {
                active_sessions += 1;
                let cid = sessions.get(&id).expect("just inserted").client_id.clone();
                if active_by_client.insert(cid, id).is_some() {
                    dup_active_client = true;
                }
            }
        }
        let mut total_routes = 0usize;
        let mut routes_by_session: BTreeMap<SessionId, BTreeSet<Vec<u8>>> = BTreeMap::new();
        for (topic, targets) in &state.routes {
            total_routes = total_routes.saturating_add(targets.len());
            for t in targets {
                routes_by_session
                    .entry(t.session)
                    .or_default()
                    .insert(topic.clone());
            }
        }
        let mut publications = ScopedSeqMap::with_limit(rows);
        let mut publication_order = PublicationOrder::default();
        let mut publications_by_payload: ScopedSeqMap<PayloadId, u32> =
            ScopedSeqMap::with_limit(rows);
        let mut expiring_publications = 0usize;
        for (id, row) in state.publications {
            let topic = SharedBytes::copy_from(&row.topic, row.topic.len())
                .expect("in-memory topic fits its own length");
            *publications_by_payload.get_or_insert_default(row.payload) += 1;
            if row.expiry.is_some() {
                expiring_publications += 1;
            }
            publication_order.insert(id);
            publications.insert(
                id,
                VPublication {
                    expiry: row.expiry.map(Box::new),
                    properties: row.properties,
                    retained_version: row.retained_version,
                    operation: row.operation,
                    source: row.source,
                    topic,
                    qos: row.qos,
                    retain: row.retain,
                    payload: row.payload,
                },
            );
        }
        let mut payloads = ScopedSeqMap::with_limit(rows);
        for (id, row) in state.payloads {
            payloads.insert(
                id,
                VPayload {
                    bytes: row.bytes,
                    references: row.references,
                },
            );
        }
        let mut obligations = ScopedSeqMap::with_limit(rows);
        let mut obligations_by_target: SegmentedMap<SessionId, SessionObligations> =
            SegmentedMap::with_limit(state.limits.max_sessions);
        let mut obligations_by_pub: ScopedSeqMap<PublicationId, NumberSet> =
            ScopedSeqMap::with_limit(rows);
        for (delivery, row) in state.obligations {
            obligations_by_target
                .get_or_insert_default(row.target)
                .insert(row.place(delivery));
            publication_order.insert(delivery.publication);
            obligations_by_pub
                .get_or_insert_default(delivery.publication)
                .insert(u64::from(delivery.index));
            obligations.insert(delivery, row);
        }
        let mut inbound_by_pub: ScopedSeqMap<PublicationId, u32> = ScopedSeqMap::with_limit(rows);
        for row in state.inbound.values() {
            *inbound_by_pub.get_or_insert_default(row.publication) += 1;
        }
        let mut outbound_by_target_pi = SegmentedSet::with_limit(rows);
        let mut outbound = ScopedSeqMap::with_limit(rows);
        for (delivery, row) in state.outbound {
            outbound_by_target_pi.insert((row.target, row.packet_id));
            outbound.insert(delivery, row);
        }
        let mut retained_by_pub = ScopedSeqMap::with_limit(state.limits.max_retained_topics);
        let mut dup_retained_pub = false;
        for (topic, row) in &state.retained {
            if retained_by_pub
                .insert(row.publication, topic.clone())
                .is_some()
            {
                dup_retained_pub = true;
            }
        }
        let mut wills_by_client: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        for intent in state.wills.values() {
            *wills_by_client
                .entry(intent.client_id.as_slice().to_vec())
                .or_insert(0) += 1;
        }
        let mut witnesses: BTreeMap<ReceiptOrigin, OriginWitness> = BTreeMap::new();
        let mut open_receipts = OpenReceipts::default();
        let mut all_receipts_valid = true;
        let mut operations = OriginOpTable::new();
        for (op, record) in state.operations {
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
                    recipe: VRecipe::Raw(std::sync::Arc::from(record.recipe)),
                    decision: record.decision,
                    cached_bounds,
                    canonical_len,
                },
            );
        }
        let hot_frontier = state
            .receipt_frontiers
            .iter()
            .next_back()
            .map(|(o, c)| (*o, *c));
        let mut store = Self {
            ledger: state.ledger,
            collected_through: state.collected_through,
            revision: state.revision,
            limits: state.limits,
            accounts: state.accounts,
            next_session: state.next_session,
            session_clock: state.session_clock,
            route_revision: state.route_revision,
            sessions,
            routes: state
                .routes
                .into_iter()
                .map(|(topic, targets)| (topic, targets.into_iter().collect()))
                .collect(),
            operations,
            fences: state.fences,
            receipt_frontiers: state.receipt_frontiers,
            hot_frontier,
            retained: state.retained,
            wills: state.wills,
            publications,
            payloads,
            obligations,
            inbound: state.inbound,
            outbound,
            inline_live: ScopedSeqMap::with_limit(rows),
            active_sessions,
            active_by_client,
            total_routes,
            routes_by_session,
            obligations_by_target,
            obligations_by_pub,
            publication_order,
            inbound_by_pub,
            outbound_by_target_pi,
            publications_by_payload,
            retained_by_pub,
            wills_by_client,
            hot_witness: None,
            witnesses,
            open_receipts,
            expiring_publications,
            hot_scope_clean: false,
            hot_scope: None,
            hot_max_pub_seq: 0,
            hot_max_payload_seq: 0,
            validated: false,
            durability: Durability::Available,
            paths: AdmissionPaths::default(),
            access: ReplayAccess::default(),
            purging: false,
            recovery: std::cell::RefCell::default(),
            recovery_read: core::cell::Cell::new(0),
        };
        if !dup_active_client
            && !dup_retained_pub
            && all_receipts_valid
            && read::check_inventory_bound(&store).is_ok()
            && read::validate_retained(&store, ReadBudget::complete()).is_ok()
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
    /// Says whether they differ from its own.
    pub(crate) fn adopt(&mut self, run: &RunLimits) -> Result<bool, OpenError> {
        self.check(run)?;
        let limits = run.limits;
        if self.limits == limits {
            return Ok(false);
        }
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(OpenError::Read(ReadError::LimitExceeded))?;
        self.limits = limits;
        Ok(true)
    }

    /// Bounded attachment barrier, O(log N) via `wills_by_client`.
    pub fn has_will_for_client(&self, client: &[u8]) -> Result<bool, ReadError> {
        if !self.validated {
            read::validate_wills(self)?;
        }
        Ok(self.wills_by_client.get(client).copied().unwrap_or(0) > 0)
    }

    /// Applies up to `MAX_GROUP` commands in order with exact parity to
    /// `SqliteStore::apply_group`.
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
        // committed, as `SqliteStore::apply_group` answers it. A group that
        // needed no write keeps the answers of its members.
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
        if !self.fences.is_empty() && self.fences.contains(&operation) {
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
                    || recipe.is_wide_or_paged()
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
    fn will_receipt_capacity(
        &self,
        frozen: &mqttiumd_contract::command::FrozenRecipe,
    ) -> Result<bool, ReadError> {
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
        // Inline rows only hold identities of the hot scope; an identity of
        // another scope cannot meet them. The checks below read publications
        // in [first, last] and the incoming payload only, so only the inline
        // rows holding one of those move to the general tables.
        if !self.inline_live.is_empty() {
            let hot = self.hot_scope;
            let in_hot = |scope: (StoreIncarnation, RunEpoch, LogicalOwnerId)| hot == Some(scope);
            let pub_scope = |id: PublicationId| (id.incarnation(), id.epoch(), id.owner());
            if pub_scope(incoming.first) != pub_scope(incoming.last) {
                self.spill_inline_live();
            } else if in_hot(pub_scope(incoming.first))
                || incoming
                    .payload
                    .is_some_and(|p| in_hot((p.incarnation(), p.epoch(), p.owner())))
            {
                let (first, last, payload) = (incoming.first, incoming.last, incoming.payload);
                self.spill_inline_where(|publication, row| {
                    (publication >= first && publication <= last) || payload == Some(row.payload_id)
                });
            }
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
        let pub_used = if incoming.first == incoming.last {
            self.publications.contains_key(&incoming.first)
        } else {
            !self.publications.is_empty()
                && self
                    .publications
                    .keys()
                    .any(|id| id >= incoming.first && id <= incoming.last)
        };
        if pub_used
            || incoming.payload.is_some_and(|p| {
                self.payloads.contains_key(&p) || self.publications_by_payload.contains_key(&p)
            })
        {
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
        self.operations.insert(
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
        self.operations.discard_with(operation, |record| {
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
        recipe: &Recipe,
        operation: OperationId,
        stored_recipe: VRecipe,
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
        let witness_bounds = if recipe.replay_subscriptions().is_some() {
            witness::bounds(recipe).ok().flatten()
        } else {
            None
        };
        self.accounts = next_accounts;
        self.record_operation(
            operation,
            stored_recipe,
            Decision::Rejected(reason),
            witness_bounds,
        );
        self.revision = next_rev;
        Applied::rejection_recorded(reason)
    }

    #[inline]
    fn discard_completed_publication_known(
        &mut self,
        publication: PublicationId,
        no_more_obligations: bool,
    ) {
        let has_inbound =
            !self.inbound_by_pub.is_empty() && self.inbound_by_pub.contains_key(&publication);
        let has_obligation = !no_more_obligations
            && !self.obligations_by_pub.is_empty()
            && self.obligations_by_pub.contains_key(&publication);
        let has_retained =
            !self.retained_by_pub.is_empty() && self.retained_by_pub.contains_key(&publication);
        if !has_inbound
            && !has_obligation
            && !has_retained
            && let Some(removed) = self.remove_publication(&publication)
            && let Some(count) = self.publications_by_payload.get_mut(&removed.payload)
        {
            if *count <= 1 {
                self.publications_by_payload.remove(&removed.payload);
            } else {
                *count -= 1;
            }
        }
    }

    fn discard_completed_publication(&mut self, publication: PublicationId) {
        self.discard_completed_publication_known(publication, false);
    }

    /// Takes `delivery` out of the live deliveries of its publication,
    /// returning `true` when none remains.
    #[inline]
    fn end_delivery_of_pub(&mut self, delivery: DeliveryId) -> bool {
        if let Some(indexes) = self.obligations_by_pub.get_mut(&delivery.publication) {
            indexes.remove(u64::from(delivery.index));
            if !indexes.is_empty() {
                return false;
            }
            self.obligations_by_pub.remove(&delivery.publication);
        }
        true
    }

    fn dec_inbound_pub(&mut self, publication: PublicationId) {
        if let Some(count) = self.inbound_by_pub.get_mut(&publication) {
            *count -= 1;
            if *count == 0 {
                self.inbound_by_pub.remove(&publication);
            }
        }
    }

    fn release_retained_in_place(&mut self, topic: &[u8]) {
        if let Some(old) = self.retained.remove(topic) {
            self.retained_by_pub.remove(&old.publication);
            let publication = self
                .publications
                .get(&old.publication)
                .expect("validated retained publication");
            let (payload_id, own_bytes) = (publication.payload, publication.own_bytes());
            let (payload_len, free_payload) = {
                let payload = self
                    .payloads
                    .get_mut(&payload_id)
                    .expect("validated retained payload");
                payload.references -= 1;
                (payload.bytes.len() as u64, payload.references == 0)
            };
            self.accounts.retained -= 1;
            self.accounts.retained_bytes -= payload_len + own_bytes;
            self.release_reference(payload_len, free_payload);
            if free_payload {
                self.payloads.remove(&payload_id);
            }
            self.discard_completed_publication(old.publication);
        }
    }

    /// One of those who hold a payload of `length` bytes leaves it; the
    /// `last` one takes it from the account too.
    #[inline]
    fn release_reference(&mut self, length: u64, last: bool) {
        self.accounts.references = References::new(self.accounts.references.get() - 1);
        if last {
            self.accounts.payloads -= 1;
            self.accounts.payload_bytes =
                PayloadBytes::new(self.accounts.payload_bytes.get() - length);
        }
    }

    fn end_obligation_in_place(&mut self, delivery: DeliveryId) {
        let record = self
            .obligations
            .remove(&delivery)
            .expect("preflighted obligation");
        if let Some(set) = self.obligations_by_target.get_mut(&record.target) {
            set.remove(&record.place(delivery));
        }
        let no_more_obligations = self.end_delivery_of_pub(delivery);
        if let Some(claim) = self.outbound.remove(&delivery) {
            self.outbound_by_target_pi
                .remove(&(claim.target, claim.packet_id));
            self.accounts.exchange_slots =
                ExchangeSlots::new(self.accounts.exchange_slots.get() - 1);
        }
        let payload_id = self
            .publications
            .get(&delivery.publication)
            .expect("preflighted publication")
            .payload;
        let (length, free_payload) = {
            let payload = self
                .payloads
                .get_mut(&payload_id)
                .expect("preflighted payload");
            payload.references -= 1;
            (payload.bytes.len() as u64, payload.references == 0)
        };
        self.release_reference(length, free_payload);
        if free_payload {
            self.payloads.remove(&payload_id);
        }
        if no_more_obligations {
            self.discard_completed_publication_known(delivery.publication, true);
        }
    }

    fn preflight_end_obligation(&self, delivery: DeliveryId) -> Result<(), AdminRefused> {
        let broken = AdminRefused::Inconsistent;
        if !self.obligations.contains_key(&delivery) {
            return Err(broken);
        }
        let payload_id = self
            .publications
            .get(&delivery.publication)
            .ok_or(broken)?
            .payload;
        let payload = self.payloads.get(&payload_id).ok_or(broken)?;
        let next_refs = payload.references.checked_sub(1).ok_or(broken)?;
        let length = u64::try_from(payload.bytes.len()).map_err(|_| broken)?;
        let holds = Accounts {
            exchange_slots: ExchangeSlots::new(u64::from(self.outbound.contains_key(&delivery))),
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
            .range(
                (session, InboundPacketId::new(1).unwrap())
                    ..=(session, InboundPacketId::new(u16::MAX).unwrap()),
            )
            .map(|(k, _)| *k)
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
        let mut payload_drops: BTreeMap<PayloadId, u64> = BTreeMap::new();
        // The holders each publication loses: exchanges and deliveries.
        let mut left: BTreeMap<PublicationId, (u32, usize)> = BTreeMap::new();
        for key in &marker_keys {
            left.entry(self.inbound[key].publication).or_default().0 += 1;
        }
        for delivery in &delivery_keys {
            if !self.obligations.contains_key(delivery) {
                return Err(broken);
            }
            if self.outbound.contains_key(delivery) {
                ex_sub = ex_sub.checked_add(1).ok_or(broken)?;
            }
            ref_sub = ref_sub.checked_add(1).ok_or(broken)?;
            left.entry(delivery.publication).or_default().1 += 1;
            let pid = self
                .publications
                .get(&delivery.publication)
                .ok_or(broken)?
                .payload;
            *payload_drops.entry(pid).or_insert(0) += 1;
        }
        let (mut payloads_sub, mut bytes_sub) = (0u64, 0u64);
        for (pid, drops) in payload_drops {
            let payload = self.payloads.get(&pid).ok_or(broken)?;
            if payload.references < drops {
                return Err(broken);
            }
            if payload.references == drops {
                payloads_sub += 1;
                bytes_sub = bytes_sub
                    .checked_add(payload.bytes.len() as u64)
                    .ok_or(broken)?;
            }
        }
        // Those that lose their last one leave with it.
        let mut own_sub = 0u64;
        for (id, (markers, deliveries)) in left {
            let exchanges = self.inbound_by_pub.get(&id).copied().unwrap_or(0);
            let obligations = self.obligations_by_pub.get(&id).map_or(0, NumberSet::len);
            if markers == exchanges
                && deliveries == obligations
                && !self.retained_by_pub.contains_key(&id)
            {
                own_sub += self.publications.get(&id).ok_or(broken)?.own_bytes();
            }
        }
        let holds = Accounts {
            payloads: payloads_sub,
            payload_bytes: PayloadBytes::new(bytes_sub),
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
    fn leave_route(&mut self, topic: &[u8], session: SessionId) -> bool {
        let Some(targets) = self.routes.get_mut(topic) else {
            return false;
        };
        let left = targets.remove(session);
        if targets.is_empty() {
            self.routes.remove(topic);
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
        // The Will of a session still armed, one at most, is that of the
        // operation that opened it (`read::validate_wills`).
        let opened_by = self
            .sessions
            .get(&session)
            .and_then(|row| self.sessions.opened_by(session, row));
        if let Some(intent) = opened_by.and_then(|id| self.wills.get_mut(&id))
            && intent.session == session
        {
            note_end_visited(1);
            intent.state = WillState::Pending;
        }
        let markers = marker_keys.len() as u32;
        let deliveries = delivery_keys.len() as u32;
        for key in marker_keys {
            let marker = self.inbound.remove(&key).expect("preflighted inbound");
            self.dec_inbound_pub(marker.publication);
            self.accounts.exchange_slots =
                ExchangeSlots::new(self.accounts.exchange_slots.get() - 1);
            self.discard_completed_publication(marker.publication);
        }
        for delivery in delivery_keys {
            self.end_obligation_in_place(delivery);
        }
        self.obligations_by_target.remove(&session);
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
        if let Some(removed) = self.sessions.remove(&session)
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
            && let Some(value) = recipe.retained_qos0()
        {
            kept = less;
            let mut admit = Admission::from(value).keeping(kept);
            admit.expiry = recipe.expiry();
            admit.properties = recipe.properties();
            match self.exec_publication(admit, Some(&value.retain_targets), payload, None) {
                Err(CommitErr::Refused(again)) => reason = again,
                done => return done,
            }
        }
        Err(CommitErr::Refused(reason))
    }

    fn exec_publication(
        &mut self,
        admit: Admission<'_>,
        retained_mask: Option<&RetainMask>,
        payload: &mut Option<SharedBytes>,
        remove_will: Option<OperationId>,
    ) -> Step<CommitFacts> {
        self.exec_publication_with_claim(admit, retained_mask, payload, remove_will, &[])
    }

    fn exec_publication_with_claim(
        &mut self,
        admit: Admission<'_>,
        retained_mask: Option<&RetainMask>,
        payload: &mut Option<SharedBytes>,
        remove_will: Option<OperationId>,
        inline_claims: &[InlineClaim],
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
            read::check_message_observation(self, expiry.observed).map_err(|_| failed)?;
            expiry.deadline().map_err(|_| failed)?;
            let anchor = self.session_clock.ok_or(failed)?.reading;
            expiry.interval == 0
                || (anchor.tick >= expiry.observed.tick
                    && matches!(
                        expiry.state(MessageTime {
                            domain: anchor.domain,
                            tick: anchor.tick,
                        }),
                        Ok(ExpiryState::Expired)
                    ))
        } else {
            false
        };
        // Nothing is kept either of a message there is no room for.
        let expired = expired || admit.kept == Kept::Nothing;
        let targets = admit.targets;
        if targets.len() > self.limits.max_targets_per_admission
            || (admit.will_source.is_none() && admit.topic.len() > self.limits.max_topic_bytes)
            || admit.route_revision != self.route_revision
        {
            return Err(failed);
        }
        let bytes = payload.as_ref().ok_or(failed)?;
        let length = u64::try_from(bytes.len()).map_err(|_| failed)?;
        if length != admit.payload.length.get()
            || (admit.will_source.is_none() && bytes.len() > self.limits.max_payload_bytes)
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
            + u64::from(retained_mask.is_some() && length > 0);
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
        // The guards below read the general tables for identities that are
        // not strictly fresh or deliveries of another publication: this
        // admission's publication and payload, and each target's delivery
        // (obligations, outbound). Only the inline rows holding one of those
        // move to the general tables; another owner's admission or a
        // non-fresh retry leaves the other rows inline.
        if !self.inline_live.is_empty()
            && (!strictly_fresh
                || targets
                    .iter()
                    .any(|target| target.delivery.publication != admit.publication))
        {
            let (own, payload) = (admit.publication, admit.payload.id);
            self.spill_inline_where(|publication, row| {
                publication == own
                    || row.payload_id == payload
                    || targets
                        .iter()
                        .any(|target| target.delivery.publication == publication)
            });
        }
        if !strictly_fresh
            && (self.publications.contains_key(&admit.publication)
                || self.payloads.contains_key(&admit.payload.id)
                || self.publications_by_payload.contains_key(&admit.payload.id))
        {
            return Err(failed);
        }
        // What the admission replaces leaves first: the Will it publishes,
        // whose place the message takes, and the retained value of its topic.
        let mut accounts_after_release = self.accounts;
        if let Some(will) = remove_will {
            let will = self.wills.get(&will).ok_or(failed)?;
            accounts_after_release = accounts_after_release
                .released(Accounts::will(will_content(&will.spec)))
                .ok_or(failed)?;
        }
        let mut release_old_retained = false;
        let own_bytes = publication_bytes(
            admit.topic.as_slice(),
            admit.properties.map(std::sync::Arc::as_ref),
        );
        if retained_mask.is_some() {
            if !self.validated {
                read::validate_retained(self, ReadBudget::complete()).map_err(|_| failed)?;
            }
            let new = (length > 0 && !expired).then_some(length + own_bytes);
            let existing = self.retained.get(admit.topic.as_slice());
            if let Some(old) = existing {
                let old_pub = self.publications.get(&old.publication).ok_or(failed)?;
                let old_payload = self.payloads.get(&old_pub.payload).ok_or(failed)?;
                if old_payload.references == 0 {
                    return Err(failed);
                }
                let (length, own_bytes) = (old_payload.bytes.len() as u64, old_pub.own_bytes());
                let mut old_holds = Accounts {
                    retained: 1,
                    retained_bytes: length + own_bytes,
                    ..delivery_holds(length, old_payload.references == 1)
                };
                // Its deliveries, or its exchange, may keep the publication.
                if !self.obligations_by_pub.contains_key(&old.publication)
                    && !self.inbound_by_pub.contains_key(&old.publication)
                {
                    old_holds.publication_bytes = own_bytes;
                }
                release_old_retained = true;
                accounts_after_release =
                    accounts_after_release.released(old_holds).ok_or(failed)?;
            }
            if let Some(new) = new {
                accounts_after_release = self
                    .charged(accounts_after_release, Accounts::retained(new))
                    .map_err(CommitErr::Refused)?;
            }
        }
        // Target preflight.
        for target in targets {
            self.active_session(target.session, target.session_revision)
                .map_err(CommitErr::Refused)?;
            if !expired
                && !(strictly_fresh && target.delivery.publication == admit.publication)
                && self.obligations.contains_key(&target.delivery)
            {
                return Err(failed);
            }
        }
        if !expired && targets.len() > 1 {
            if targets.len() <= 8 {
                for i in 0..targets.len() {
                    for j in (i + 1)..targets.len() {
                        if targets[i].delivery == targets[j].delivery {
                            return Err(failed);
                        }
                    }
                }
            } else {
                let mut seen = BTreeSet::new();
                for target in targets {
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
                let target = targets.get(usize::from(claim.target_index)).ok_or(failed)?;
                if target.effective_qos == Qos::AtMostOnce
                    || (!(strictly_fresh && target.delivery.publication == admit.publication)
                        && self.outbound.contains_key(&target.delivery))
                    || self
                        .outbound_by_target_pi
                        .contains(&(target.session, claim.packet_id))
                {
                    return Err(failed);
                }
                if inline_claims.len() <= 16
                    && inline_claims[..pos].iter().any(|earlier| {
                        targets[usize::from(earlier.target_index)].session == target.session
                    })
                {
                    return Err(failed);
                }
            }
            if inline_claims.len() > 16 {
                let mut seen = BTreeSet::new();
                for claim in inline_claims {
                    if !seen.insert(targets[usize::from(claim.target_index)].session) {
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
            Some((slot, exchange))
        } else {
            None
        };
        let reference_count = if expired { 0 } else { raw_ref_count };
        // A publication is kept while an obligation, a retained value or an
        // exchange refers to it: without any there is no row to make.
        let kept = reference_count > 0 || exactly_once;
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
                    publication_bytes: if kept { own_bytes } else { 0 },
                    ..Accounts::message(admit.costs.payload_bytes, References::new(reference_count))
                },
            )
            .map_err(CommitErr::Refused)?;
        // The producer's owner is copied here, at the retained write only.
        let retained_producer: Option<(Vec<u8>, Option<Vec<u8>>)> =
            if retained_mask.is_some() && length > 0 && !expired {
                let (client, owner) = if let Some((client, owner)) = admit.will_source {
                    (client.to_vec(), owner.map(|o| o.as_slice().to_vec()))
                } else {
                    let row = self.sessions.get(&admit.source_session).ok_or(failed)?;
                    (
                        row.client_id.as_slice().to_vec(),
                        row.owner.as_ref().map(|o| o.as_slice().to_vec()),
                    )
                };
                if client.is_empty() || client.contains(&0) || std::str::from_utf8(&client).is_err()
                {
                    return Err(failed);
                }
                Some((client, owner))
            } else {
                None
            };
        let _next_rev = self.next_revision()?;

        // The one-to-one QoS 1 inline claim is held as one row.
        let compact = strictly_fresh
            && !expired
            && targets.len() == 1
            && inline_claims.len() == 1
            && admit.qos == Qos::AtLeastOnce
            && !admit.retain
            && retained_mask.is_none()
            && admit.expiry.is_none()
            && admit.properties.is_none()
            && admit.will_source.is_none()
            && remove_will.is_none()
            && inbound_slot.is_none()
            && !release_old_retained
            && reference_count == 1
            && inline_claims[0].target_index == 0
            && targets[0].delivery
                == DeliveryId {
                    publication: admit.publication,
                    index: 0,
                }
            && targets[0].effective_qos == Qos::AtLeastOnce
            && targets[0].cause == DeliveryCause::LiveExact;
        if compact {
            // --- Infallible mutation phase (inline row) ---
            let target = &targets[0];
            let packet_id = inline_claims[0].packet_id;
            self.note_identities(admit.publication, admit.payload.id);
            self.paths.compact += 1;
            let order_rev = self.commit_revision();
            self.inline_live.insert(
                admit.publication,
                InlineLive {
                    operation,
                    payload_id: admit.payload.id,
                    source: admit.source_session,
                    target: target.session,
                    target_revision: target.session_revision,
                    packet_id,
                    order_rev,
                    topic: admit.topic.clone(),
                    payload: payload.take().expect("preflighted payload"),
                },
            );
            self.obligations_by_target
                .get_or_insert_default(target.session)
                .insert(WorkCursor {
                    order_rev,
                    delivery: target.delivery,
                });
            self.outbound_by_target_pi
                .insert((target.session, packet_id));
            self.accounts = final_accounts;
            return Ok(match admit.inbound {
                Some((_, exchange)) => CommitFacts::PublicationAdmitted {
                    publication: admit.publication,
                    exchange,
                },
                None => CommitFacts::RetainedQos0Stored {
                    publication: admit.publication,
                },
            });
        }

        // --- Infallible mutation phase ---
        if release_old_retained {
            self.release_retained_in_place(admit.topic.as_slice());
        }
        if kept {
            self.insert_publication(
                admit.publication,
                VPublication {
                    expiry: admit.expiry.map(Box::new),
                    properties: admit.properties.cloned(),
                    retained_version: None,
                    operation,
                    source: admit.source_session,
                    topic: admit.topic.clone(),
                    qos: admit.qos,
                    retain: admit.retain,
                    payload: admit.payload.id,
                },
            );
            *self
                .publications_by_payload
                .get_or_insert_default(admit.payload.id) += 1;
        } else {
            self.note_identities(admit.publication, admit.payload.id);
        }
        if reference_count > 0 {
            let owned_bytes = payload.take().expect("preflighted payload");
            self.payloads.insert(
                admit.payload.id,
                VPayload {
                    bytes: owned_bytes,
                    references: reference_count,
                },
            );
        }
        if !expired {
            for (target_index, target) in targets.iter().enumerate() {
                let obligation = ObligationRecord {
                    retain: retained_mask.is_some_and(|mask| mask.is_set(target_index)),
                    target: target.session,
                    target_revision: target.session_revision,
                    qos: target.effective_qos,
                    cause: target.cause,
                    phase: ObligationPhase::Pending,
                    order_rev: self.commit_revision(),
                };
                self.obligations.insert(target.delivery, obligation);
                self.obligations_by_target
                    .get_or_insert_default(target.session)
                    .insert(obligation.place(target.delivery));
                if target.delivery.publication != admit.publication {
                    self.publication_order.insert(target.delivery.publication);
                }
                self.obligations_by_pub
                    .get_or_insert_default(target.delivery.publication)
                    .insert(u64::from(target.delivery.index));
            }
        }
        for claim in inline_claims {
            let target = &targets[usize::from(claim.target_index)];
            self.outbound.insert(
                target.delivery,
                OutboundRecord {
                    started: false,
                    target: target.session,
                    target_revision: target.session_revision,
                    packet_id: claim.packet_id,
                    claim: operation,
                },
            );
            self.outbound_by_target_pi
                .insert((target.session, claim.packet_id));
        }
        if let Some((slot, exchange)) = inbound_slot {
            self.inbound.insert(
                slot,
                InboundRecord {
                    exchange,
                    publication: admit.publication,
                    phase: InboundPhase::AwaitPubrel,
                },
            );
            *self.inbound_by_pub.get_or_insert_default(admit.publication) += 1;
        }
        if let Some(will) = remove_will {
            self.remove_will(will);
        }
        self.accounts = final_accounts;
        if let Some((producer_client_id, producer_owner)) = retained_producer {
            let topic_vec = admit.topic.as_slice().to_vec();
            self.retained.insert(
                topic_vec.clone(),
                RetainedRecord {
                    publication: admit.publication,
                    stored_rev: self.commit_revision(),
                    producer_client_id,
                    producer_owner,
                },
            );
            self.retained_by_pub.insert(admit.publication, topic_vec);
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
        value: &WillPublication,
        payload: &mut Option<SharedBytes>,
    ) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        let intent = self.wills.get(&value.will).ok_or(failed)?;
        // A receiver gets the Will at most at the QoS its client asked for.
        if intent.state != WillState::Pending
            || value
                .targets
                .as_slice()
                .iter()
                .any(|target| target.effective_qos > intent.spec.qos)
            || (value.live_retain.is_some() && !intent.spec.retain)
            || (value.live_retain.is_none() && intent.spec.retain && !value.targets.is_empty())
            || value.topic != intent.spec.topic
            || payload.as_ref() != Some(&intent.spec.payload)
            || value.payload.length.get() != intent.spec.payload.len() as u64
        {
            return Err(failed);
        }
        let source_session = intent.session;
        let source_client = intent.client_id.clone();
        let source_owner = intent.owner.clone();
        let qos = intent.spec.qos;
        // A refused retained Will writes no retained value.
        let retain = value.live_retain.is_some();
        self.exec_publication(
            Admission {
                expiry: None,
                properties: None,
                operation: value.operation,
                request: None,
                will_source: Some((source_client.as_slice(), source_owner.as_ref())),
                publication: value.publication,
                source_session,
                source_revision: Revision::new(0),
                inbound: None,
                route_revision: value.route_revision,
                qos,
                retain,
                topic: &value.topic,
                payload: value.payload,
                costs: value.costs,
                targets: value.targets.as_slice(),
                kept: Kept::Whole,
            },
            value.live_retain.as_ref(),
            payload,
            Some(value.will),
        )
    }

    /// Whether a retained value is served to `subscriber`: it may read the
    /// topic, and the value's producer may still write it
    /// (`check_retain_source`, answered by the policy through `can_write`),
    /// under the rights in force now.
    fn may_replay(&self, subscriber: &VSession, topic: &[u8], value: &RetainedRecord) -> bool {
        self.access.0.as_deref().is_none_or(|policy| {
            policy.can_read(
                subscriber.owner.as_ref().map(SharedBytes::as_slice),
                subscriber.client_id.as_slice(),
                topic,
            ) && policy.can_write(
                value.producer_owner.as_deref(),
                &value.producer_client_id,
                topic,
            )
        })
    }

    /// The retained values `changes` replay to `session`, filter by filter
    /// and in topic order, among those the filters match and `serves`
    /// accepts.
    fn choose_replays(
        &self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
        observed: Option<MessageTime>,
        serves: &mut dyn FnMut(&VSession, &[u8], &RetainedRecord) -> bool,
    ) -> Step<Replays> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        let subscriber = self.sessions.get(&session).ok_or(failed)?;
        let client = subscriber.client_id.as_slice();
        let mut plans = Vec::new();
        let replays = replay_page::replays(changes, |filter| {
            let targets = self.routes.get(filter.as_slice());
            Step::Ok(targets.is_some_and(|targets| targets.get(session).is_some()))
        })?;
        for (change, granted) in changes.iter().zip(replays) {
            let (topic, options) = (&change.topic, change.options);
            if let Some(granted) = granted {
                for (rtopic, value) in &self.retained {
                    if mqttiumd_contract::topic::matches(topic.as_slice(), rtopic)
                        && !(options.no_local() && value.producer_client_id.as_slice() == client)
                        && serves(subscriber, rtopic, value)
                    {
                        let expiry = self
                            .publications
                            .get(&value.publication)
                            .ok_or(failed)?
                            .expiry();
                        let eligible = match (expiry, observed) {
                            (None, _) => true,
                            (Some(expiry), Some(now)) => matches!(
                                expiry.state(now).map_err(|_| failed)?,
                                ExpiryState::Fresh { .. }
                            ),
                            (Some(_), None) => false,
                        };
                        if eligible {
                            plans.push((value.publication, granted));
                        }
                    }
                }
            }
        }
        Ok(plans)
    }

    /// What the access policy decides of `recipe`, a command not settled
    /// yet. The log asks before it writes: recovery knows neither the policy
    /// nor a purge under way.
    pub(crate) fn ruling(&self, recipe: &Recipe) -> Ruling {
        if self.access.0.is_none() {
            return Ruling::AsIs;
        }
        if self.fenced_by_purge(recipe) {
            return Ruling::Fenced;
        }
        let Some(replay) = recipe.replay_subscriptions() else {
            return Ruling::AsIs;
        };
        let mut withheld = false;
        self.choose_replays(
            replay.update.session,
            replay.update.changes.as_slice(),
            observed(recipe),
            &mut |subscriber, topic, value| {
                let serves = self.may_replay(subscriber, topic, value);
                withheld |= !serves;
                serves
            },
        )
        // Refused whatever the policy serves: the command says all.
        .map_or(Ruling::AsIs, |chosen| Ruling::Replays { chosen, withheld })
    }

    /// Whether the policy rules on retained replays.
    pub(crate) fn has_policy(&self) -> bool {
        self.access.0.is_some()
    }

    /// Whether `earlier`, executed first, may change what a retained replay
    /// of `session` serves: a retained value, the session or its
    /// subscriptions.
    pub(crate) fn may_change_replay(&self, earlier: &Recipe, session: SessionId) -> bool {
        match earlier {
            Recipe::ClaimDelivery(_)
            | Recipe::FinishDelivery(_)
            | Recipe::PreparePubrel(_)
            | Recipe::ConsumeDelivery(_)
            | Recipe::MarkDeliveryStarted(_)
            | Recipe::ExpireDelivery(_)
            | Recipe::ReleaseInbound(_) => false,
            Recipe::ChangeSubscriptions(update) => update.session == session,
            Recipe::UpdateSubscriptions(update) => update.session == session,
            // It ends or replaces that session, or may create it. The current
            // session of a client is not indexed before validation.
            Recipe::SessionLifecycle(command) => {
                !self.validated
                    || self.sessions.get(&session).is_none()
                    || self.session_of(command) == Some(session)
            }
            _ => match (earlier.replay_subscriptions(), earlier.admission()) {
                (Some(replay), _) => replay.update.session == session,
                (None, Some(admission)) => admission.retain,
                // A retained QoS 0 value or a Will.
                (None, None) => true,
            },
        }
    }

    /// Executes `command` as the policy ruled on it (`ruling`), on the state
    /// it read.
    pub(crate) fn apply_ruled(&mut self, command: &Command, ruling: Ruling) -> Applied {
        let chosen = match ruling {
            Ruling::AsIs => None,
            Ruling::Fenced => return self.apply_fenced(command.recipe.operation()),
            Ruling::Replays { chosen, .. } => Some(chosen),
        };
        self.apply_owned_inner(command.recipe.clone(), command.payload.clone(), chosen)
    }

    /// Executes a replay the log records with the retained values it
    /// `served`, in order; `None` if they are not values its filters match.
    pub(crate) fn apply_served(
        &mut self,
        command: &Command,
        served: &[PublicationId],
    ) -> Option<Applied> {
        let recipe = command.recipe.get();
        let replay = recipe.replay_subscriptions()?;
        let mut left = served.iter();
        let mut next = left.next();
        let chosen = self
            .choose_replays(
                replay.update.session,
                replay.update.changes.as_slice(),
                observed(recipe),
                &mut |_, _, value| {
                    let serves = next == Some(&value.publication);
                    if serves {
                        next = left.next();
                    }
                    serves
                },
            )
            .ok()?;
        (chosen.len() == served.len())
            .then(|| self.apply_owned_inner(command.recipe.clone(), None, Some(chosen)))
    }

    fn exec_route_updates(
        &mut self,
        session: SessionId,
        revision: Revision,
        route_revision: Revision,
        changes: &[GrantedSubscriptionChange],
        replay: Option<(OperationId, PublicationId, Option<MessageTime>)>,
        chosen: Option<Replays>,
    ) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        if let Some((_, _, Some(now))) = replay {
            read::check_message_observation(self, now).map_err(|_| failed)?;
        }
        self.active_session(session, revision)
            .map_err(CommitErr::Refused)?;
        if replay.is_some() && !self.validated {
            read::validate_retained(self, ReadBudget::complete()).map_err(|_| failed)?;
        }
        // MemoryStore computes plans first (checking observation, active_session,
        // retained validate, expiry state), then calls stage_updates (checking
        // route_revision, change validity, capacity). Preserving exact order:
        let plans = match (replay, chosen) {
            (None, _) => Vec::new(),
            (Some(_), Some(chosen)) => chosen,
            (Some((_, _, observed)), None) => self.choose_replays(
                session,
                changes,
                observed,
                &mut |subscriber, topic, value| self.may_replay(subscriber, topic, value),
            )?,
        };
        if route_revision != self.route_revision {
            return Err(failed);
        }
        // What the command leaves of each filter it changes (<= 8 topics):
        // the target of this session, whether it gives up the place it had,
        // and how many others there are.
        struct Changed {
            held: Option<RouteTarget>,
            leaves: bool,
            others: usize,
        }
        let mut changed: BTreeMap<&[u8], Changed> = BTreeMap::new();
        let mut delta_total: isize = 0;
        for change in changes {
            let GrantedSubscriptionChange {
                topic,
                granted,
                options,
            } = change;
            if (granted.is_some() && topic.len() > self.limits.max_topic_bytes)
                || !mqttiumd_contract::topic::valid_filter(topic.as_slice())
                || SubscriptionOptions::from_bits(options.bits()) != Some(*options)
                || (granted.is_none() && *options != SubscriptionOptions::DEFAULT)
            {
                return Err(failed);
            }
            let entry = changed.entry(topic.as_slice()).or_insert_with(|| {
                let targets = self.routes.get(topic.as_slice());
                let held = targets.and_then(|targets| targets.get(session)).copied();
                Changed {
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
                });
            } else if entry.held.take().is_some() {
                entry.leaves = true;
                delta_total -= 1;
            }
        }
        let next_total_routes = self
            .total_routes
            .checked_add_signed(delta_total)
            .ok_or(failed)?;
        if delta_total > 0
            && (next_total_routes > self.limits.max_subscriptions
                || self
                    .subscriptions_of(session)
                    .saturating_add_signed(delta_total)
                    > self.limits.max_subscriptions_per_session)
        {
            return Err(CommitErr::Refused(RejectReason::CapacityExceeded(
                Resource::References,
            )));
        }
        let next_route_rev = self.route_revision.checked_next().map_err(|_| failed)?;
        // First charge RECEIPT (stage_updates), then what the replays hold!
        let accounts_after_receipt = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        // Each replay has a publication of its own, on the payload it shares.
        let mut replays = Accounts {
            references: References::new(plans.len() as u64),
            ..Accounts::NONE
        };
        for (version, _) in &plans {
            replays.publication_bytes += self.publications.get(version).ok_or(failed)?.own_bytes();
        }
        let final_accounts = self
            .charged(accounts_after_receipt, replays)
            .map_err(CommitErr::Refused)?;
        // Preflight replay IDs and payload refcount increments.
        let mut replay_ids: Vec<(PublicationId, PublicationId, Qos)> = Vec::new();
        let mut replayed_qos0 = 0;
        if let Some((_, first, _)) = replay {
            replay_ids.reserve(plans.len());
            let mut payload_adds: BTreeMap<PayloadId, u64> = BTreeMap::new();
            for (index, (version, granted)) in plans.into_iter().enumerate() {
                let pub_id = PublicationId::new(
                    first.incarnation(),
                    first.epoch(),
                    first.owner(),
                    PublicationSeq::new(
                        first
                            .sequence()
                            .get()
                            .checked_add(index as u64)
                            .ok_or(failed)?,
                    ),
                );
                if self.publications.contains_key(&pub_id)
                    || self.obligations.contains_key(&DeliveryId {
                        publication: pub_id,
                        index: 0,
                    })
                {
                    return Err(failed);
                }
                let src = self.publications.get(&version).ok_or(failed)?;
                *payload_adds.entry(src.payload).or_insert(0) += 1;
                replayed_qos0 += u32::from(src.qos == Qos::AtMostOnce);
                replay_ids.push((pub_id, version, src.qos.min(granted)));
            }
            for (pid, add) in payload_adds {
                let payload = self.payloads.get(&pid).ok_or(failed)?;
                payload.references.checked_add(add).ok_or(failed)?;
            }
        }
        let _next_rev = self.next_revision()?;
        // The QoS 1/2 copies the replay queues (the per-session queue bound).
        let replayed = replay_ids
            .iter()
            .filter(|(_, _, qos)| *qos != Qos::AtMostOnce)
            .count() as u32;

        // --- Infallible mutation phase ---
        for (topic, Changed { held, leaves, .. }) in changed {
            if leaves {
                self.leave_route(topic, session);
            }
            if let Some(target) = held {
                self.routes.entry(topic.to_vec()).or_default().set(target);
                self.routes_by_session
                    .entry(session)
                    .or_default()
                    .insert(topic.to_vec());
            } else if let Some(set) = self.routes_by_session.get_mut(&session) {
                set.remove(topic);
                if set.is_empty() {
                    self.routes_by_session.remove(&session);
                }
            }
        }
        self.total_routes = next_total_routes;
        self.route_revision = next_route_rev;
        self.accounts = final_accounts;
        if let Some((op, _, _)) = replay {
            for (pub_id, version, qos) in replay_ids {
                let mut source = self
                    .publications
                    .get(&version)
                    .expect("preflighted version")
                    .clone();
                source.operation = op;
                source.retained_version = Some(version);
                source.retain = true;
                let payload_id = source.payload;
                self.payloads
                    .get_mut(&payload_id)
                    .expect("preflighted payload")
                    .references += 1;
                *self
                    .publications_by_payload
                    .get_or_insert_default(payload_id) += 1;
                self.insert_publication(pub_id, source);
                let delivery = DeliveryId {
                    publication: pub_id,
                    index: 0,
                };
                let obligation = ObligationRecord {
                    retain: true,
                    target: session,
                    target_revision: revision,
                    qos,
                    cause: DeliveryCause::RetainedReplay,
                    phase: ObligationPhase::Pending,
                    order_rev: self.commit_revision(),
                };
                self.obligations.insert(delivery, obligation);
                self.obligations_by_target
                    .get_or_insert_default(session)
                    .insert(obligation.place(delivery));
                self.obligations_by_pub
                    .get_or_insert_default(pub_id)
                    .insert(u64::from(delivery.index));
            }
        }
        Ok(CommitFacts::SubscriptionsChanged {
            session,
            route_revision: self.route_revision,
            replayed,
            replayed_qos0,
            cutoff_rev: None,
        })
    }

    /// While a policy purge is under way, a copy its target may no longer
    /// read is neither claimed nor consumed: only the copies claimed before
    /// the event finish. The command is refused as fenced, so its claimant
    /// keeps the delivery and claims it again later, by when the purge has
    /// ended it.
    fn unfenced(&self, target: SessionId, delivery: DeliveryId) -> Result<(), RejectReason> {
        if self.purging
            && let Some(policy) = self.access.0.as_deref()
            && let Some(target) = self.sessions.get(&target)
            && let Some(publication) = self.publications.get(&delivery.publication)
            && !policy.can_read(
                target.owner.as_ref().map(SharedBytes::as_slice),
                target.client_id.as_slice(),
                publication.topic.as_slice(),
            )
        {
            return Err(RejectReason::Fenced);
        }
        Ok(())
    }

    /// Whether the fence of a purge refuses `recipe`, a command not settled
    /// yet, and nothing before it does. The log asks before it writes:
    /// recovery knows neither the purge nor the policy, and would execute
    /// the command. The inline rows are claimed already, and the tables
    /// read here know them.
    pub(crate) fn fenced_by_purge(&self, recipe: &Recipe) -> bool {
        let checked = match recipe {
            Recipe::ClaimDelivery(claim) if self.purging => self.check_claim(claim),
            Recipe::ConsumeDelivery(consume) if self.purging => self.check_consume(consume),
            _ => return false,
        };
        checked == Err(RejectReason::Fenced)
            && self.ledger.phase_of(recipe.operation().epoch()) == EpochPhase::Open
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
                || !self.publications.contains_key(&delivery.publication)
                || self.unfenced(target, delivery).is_err())
    }

    /// What the rows, then the fence of a purge, say of a claim.
    fn check_claim(&self, command: &ClaimDelivery) -> Result<(), RejectReason> {
        let failed = RejectReason::PreconditionFailed;
        self.active_session(command.target, command.target_revision)?;
        let record = self.obligations.get(&command.delivery).ok_or(failed)?;
        if record.target != command.target
            || record.target_revision != command.target_revision
            || record.qos == Qos::AtMostOnce
            || record.phase != ObligationPhase::Pending
            || self.outbound.contains_key(&command.delivery)
            || self
                .outbound_by_target_pi
                .contains(&(command.target, command.packet_id))
        {
            return Err(failed);
        }
        self.unfenced(command.target, command.delivery)
    }

    /// The same of a consumption.
    fn check_consume(&self, command: &ConsumeDelivery) -> Result<(), RejectReason> {
        let failed = RejectReason::PreconditionFailed;
        self.active_session(command.target, command.target_revision)?;
        let record = self.obligations.get(&command.delivery).ok_or(failed)?;
        if record.target != command.target
            || record.target_revision != command.target_revision
            || record.qos != Qos::AtMostOnce
            || self.outbound.contains_key(&command.delivery)
        {
            return Err(failed);
        }
        self.unfenced(command.target, command.delivery)
    }

    fn exec_claim(&mut self, command: &ClaimDelivery) -> Step<CommitFacts> {
        self.check_claim(command).map_err(CommitErr::Refused)?;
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
        self.outbound.insert(
            command.delivery,
            OutboundRecord {
                started: false,
                target: command.target,
                target_revision: command.target_revision,
                packet_id: command.packet_id,
                claim: command.operation,
            },
        );
        self.outbound_by_target_pi
            .insert((command.target, command.packet_id));
        Ok(CommitFacts::DeliveryClaimed {
            delivery: command.delivery,
            target: command.target,
            packet_id: command.packet_id,
            claim: command.operation,
        })
    }

    /// Finishes the inline row of `command`'s delivery in place when every
    /// guard of the general finish holds; otherwise moves the row to the
    /// general tables (where the general finish answers) and returns `None`.
    #[inline]
    fn finish_inline(&mut self, command: &FinishDelivery) -> Option<CommitFacts> {
        let row = self.inline_live.get(&command.delivery.publication)?;
        let accounts = if row.target == command.target
            && row.target_revision == command.target_revision
            && row.packet_id == command.packet_id
            && row.operation == command.claim
            && self.next_revision().is_ok()
        {
            self.accounts
                .released(Accounts {
                    exchange_slots: ExchangeSlots::new(1),
                    publication_bytes: publication_bytes(row.topic.as_slice(), None),
                    ..delivery_holds(row.payload.len() as u64, true)
                })
                .and_then(|left| self.charged(left, Accounts::RECEIPT).ok())
        } else {
            None
        };
        let Some(accounts) = accounts else {
            self.spill_inline_one(&command.delivery.publication);
            return None;
        };
        // --- Infallible mutation phase (inline row) ---
        let row = self
            .inline_live
            .remove(&command.delivery.publication)
            .expect("checked inline row");
        if let Some(set) = self.obligations_by_target.get_mut(&row.target) {
            set.remove(&WorkCursor {
                order_rev: row.order_rev,
                delivery: command.delivery,
            });
        }
        self.outbound_by_target_pi
            .remove(&(command.target, command.packet_id));
        self.accounts = accounts;
        Some(CommitFacts::DeliveryFinished {
            delivery: command.delivery,
            target: command.target,
            packet_id: command.packet_id,
            claim: command.claim,
        })
    }

    fn exec_finish(&mut self, command: &FinishDelivery) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        self.active_session(command.target, command.target_revision)
            .map_err(CommitErr::Refused)?;
        if command.delivery.index == 0
            && !self.inline_live.is_empty()
            && let Some(facts) = self.finish_inline(command)
        {
            return Ok(facts);
        }
        let slot = self.outbound.get(&command.delivery).ok_or(failed)?;
        if slot.target != command.target
            || slot.target_revision != command.target_revision
            || slot.packet_id != command.packet_id
            || slot.claim != command.claim
        {
            return Err(failed);
        }
        let obligation = *self.obligations.get(&command.delivery).ok_or(failed)?;
        let payload_id = self
            .publications
            .get(&command.delivery.publication)
            .ok_or(failed)?
            .payload;
        let payload = self.payloads.get(&payload_id).ok_or(failed)?;
        let next_payload_refs = payload.references.checked_sub(1).ok_or(failed)?;
        let free_payload = next_payload_refs == 0;
        // The delivery leaves the account, then its receipt is charged.
        let left = self
            .accounts
            .released(Accounts {
                exchange_slots: ExchangeSlots::new(1),
                ..delivery_holds(payload.bytes.len() as u64, free_payload)
            })
            .ok_or(failed)?;
        let next_accounts = self
            .charged(left, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        // --- Infallible single-pass mutation ---
        self.obligations.remove(&command.delivery);
        if let Some(set) = self.obligations_by_target.get_mut(&obligation.target) {
            set.remove(&obligation.place(command.delivery));
        }
        let no_more_obligations = self.end_delivery_of_pub(command.delivery);
        self.outbound.remove(&command.delivery);
        self.outbound_by_target_pi
            .remove(&(command.target, command.packet_id));
        if free_payload {
            self.payloads.remove(&payload_id);
        } else {
            self.payloads
                .get_mut(&payload_id)
                .expect("preflighted payload")
                .references = next_payload_refs;
        }
        self.accounts = next_accounts;
        if no_more_obligations {
            self.discard_completed_publication_known(command.delivery.publication, true);
        }
        Ok(CommitFacts::DeliveryFinished {
            delivery: command.delivery,
            target: command.target,
            packet_id: command.packet_id,
            claim: command.claim,
        })
    }

    fn exec_started(&mut self, command: &MarkDeliveryStarted) -> Step<CommitFacts> {
        let failed = CommitErr::Refused(RejectReason::PreconditionFailed);
        self.active_session(command.target, command.target_revision)
            .map_err(CommitErr::Refused)?;
        if self
            .publications
            .get(&command.delivery.publication)
            .and_then(VPublication::expiry)
            .is_none()
        {
            return Err(failed);
        }
        if self
            .obligations
            .get(&command.delivery)
            .is_none_or(|r| r.phase != ObligationPhase::Pending)
        {
            return Err(failed);
        }
        let slot = self.outbound.get(&command.delivery).ok_or(failed)?;
        if slot.target != command.target
            || slot.target_revision != command.target_revision
            || slot.packet_id != command.packet_id
            || slot.claim != command.claim
        {
            return Err(failed);
        }
        let next_accounts = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        self.outbound
            .get_mut(&command.delivery)
            .expect("preflighted")
            .started = true;
        self.accounts = next_accounts;
        Ok(CommitFacts::DeliveryStarted {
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
        let slot = self.outbound.get(&command.delivery).ok_or(failed)?;
        if slot.target != command.target
            || slot.target_revision != command.target_revision
            || slot.packet_id != command.packet_id
            || slot.claim != command.claim
        {
            return Err(failed);
        }
        let record = self.obligations.get(&command.delivery).ok_or(failed)?;
        if record.qos != Qos::ExactlyOnce || record.phase != ObligationPhase::Pending {
            return Err(failed);
        }
        let next_accounts = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        self.obligations
            .get_mut(&command.delivery)
            .expect("preflighted")
            .phase = ObligationPhase::AwaitPubcomp;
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
        read::check_message_observation(self, command.observed).map_err(|_| failed)?;
        let slot = self.outbound.get(&command.finish.delivery).ok_or(failed)?;
        let publication = self
            .publications
            .get(&command.finish.delivery.publication)
            .ok_or(failed)?;
        if slot.started
            || self
                .obligations
                .get(&command.finish.delivery)
                .is_none_or(|r| r.phase != ObligationPhase::Pending)
            || publication.expiry() != Some(command.expiry)
            || command.expiry.state(command.observed) != Ok(ExpiryState::Expired)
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
        self.check_consume(command).map_err(CommitErr::Refused)?;
        self.preflight_end_obligation(command.delivery)
            .map_err(|_| failed)?;
        let _check_receipt = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let _next_rev = self.next_revision()?;

        self.end_obligation_in_place(command.delivery);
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

        self.inbound.remove(&slot);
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
        let next_clock = if let (Some(now), Some(mut anchor)) = (observed, self.session_clock)
            && now > anchor.logical
        {
            let delta = now.checked_sub(anchor.logical).ok_or(failed)?;
            anchor.reading.tick = anchor.reading.tick.checked_add(delta).ok_or(failed)?;
            anchor.logical = now;
            Some(anchor)
        } else {
            self.session_clock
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
                if self
                    .wills_by_client
                    .get(client_id.as_slice())
                    .copied()
                    .unwrap_or(0)
                    > 0
                {
                    return Err(failed);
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
                }
                if let Some(spec) = will {
                    // The deliveries of the session this one replaces have
                    // left.
                    let left = cancel_plan
                        .as_ref()
                        .map_or(Some(self.accounts), |(_, plan)| {
                            self.accounts.released(plan.holds)
                        });
                    self.charged(left.ok_or(failed)?, Accounts::will(will_content(spec)))
                        .map_err(CommitErr::Refused)?;
                }
                let _next_rev = self.next_revision()?;

                // --- Infallible mutation phase ---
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
                        let row = self.sessions.get_mut(&id).expect("present");
                        row.expiry = *expiry;
                        row.detached = None;
                        row.revision
                    };
                    self.sessions.set_opened_by(id, Some(command.operation));
                    (id, rev, true)
                } else {
                    let session = self.next_session;
                    self.next_session = session.checked_next().expect("preflighted");
                    let revision = Revision::new(1);
                    self.sessions.insert(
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
                    self.accounts.will_bytes += will_content(spec);
                    *self
                        .wills_by_client
                        .entry(client_id.as_slice().to_vec())
                        .or_insert(0) += 1;
                    self.wills.insert(
                        command.operation,
                        WillIntent {
                            id: command.operation,
                            session,
                            client_id: client_id.clone(),
                            owner: owner.cloned(),
                            spec: spec.clone(),
                            state: WillState::Armed,
                        },
                    );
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
                    if let Some(intent) = self.wills.get(&will_id)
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
                    } else if let Some(will) = self.wills.get_mut(&will_id) {
                        will.state = WillState::Pending;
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
                    let row = self.sessions.get_mut(&guard.session).expect("present");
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
                // one goes before the cancel would make it Pending, and the
                // user's Pending ones with it.
                if let Some(owner) = revoked_owner {
                    let session = guard.session;
                    self.remove_wills(|intent| {
                        (intent.session == session && intent.state == WillState::Armed)
                            || (intent.state == WillState::Pending && intent.owner == owner)
                    });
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

    /// Removes every Will `drop` selects, with its accounting.
    fn remove_wills(&mut self, mut drop: impl FnMut(&WillIntent) -> bool) {
        let doomed: Vec<OperationId> = self
            .wills
            .iter()
            .filter(|(_, intent)| drop(intent))
            .map(|(id, _)| *id)
            .collect();
        for id in doomed {
            self.remove_will(id);
        }
    }

    /// Removes the Will `id`, if there is one, with its accounting.
    fn remove_will(&mut self, id: OperationId) {
        if let Some(removed) = self.wills.remove(&id) {
            self.accounts.wills -= 1;
            self.accounts.will_bytes -= will_content(&removed.spec);
            if let Some(count) = self.wills_by_client.get_mut(removed.client_id.as_slice()) {
                *count -= 1;
                if *count == 0 {
                    self.wills_by_client.remove(removed.client_id.as_slice());
                }
            }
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
        let zero_payload = PayloadId::new(
            origin.incarnation,
            origin.epoch,
            origin.owner,
            PayloadSeq::new(0),
        );
        if self.operations.contains_key(&id(0))
            || self.fences.contains(&id(0))
            || self.publications.contains_key(&zero_pub)
            || self.inline_live.contains_key(&zero_pub)
            // An inline row's payload is strictly fresh, never sequence 0.
            || self.payloads.contains_key(&zero_payload)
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
        self.apply_owned_inner(command.recipe, command.payload, None)
    }

    fn apply_owned_inner(
        &mut self,
        frozen: mqttiumd_contract::command::FrozenRecipe,
        mut payload: Option<SharedBytes>,
        chosen: Option<Replays>,
    ) -> Applied {
        let settled = Applied::settled;
        let operation = frozen.operation();
        // Single-pass recognition without touching canonical bytes on the live path.
        if operation.incarnation() != self.ledger.incarnation() || frozen.get().is_wide_or_paged() {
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
                    match self.payloads.get(&pid) {
                        Some(stored) => stored.bytes.as_slice() == bytes.as_slice(),
                        None => self
                            .inline_live
                            .get(&bounds.first)
                            .filter(|row| row.payload_id == pid)
                            .is_none_or(|row| row.payload.as_slice() == bytes.as_slice()),
                    }
                }
                _ => true,
            };
            if !record.recipe.matches_frozen(&frozen) || !same_payload {
                return Applied::violation(StoreViolation::RecipeMismatch);
            }
            return settled(Settled::from(record.decision));
        }
        if !self.fences.is_empty() && self.fences.contains(&operation) {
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
            let recipe_clone = frozen.clone();
            return self.commit_rejection(
                recipe_clone.get(),
                operation,
                VRecipe::Frozen(frozen),
                RejectReason::PreconditionFailed,
            );
        }
        if !self.inline_live.is_empty() && !Self::handles_inline_rows(frozen.get()) {
            match frozen.get() {
                Recipe::SessionLifecycle(command) => self.spill_inline_for_session(command),
                _ => self.spill_inline_live(),
            }
        }
        match self.identity_was_used(frozen.get()) {
            Ok(false) => {}
            Ok(true) => {
                let recipe_clone = frozen.clone();
                return self.commit_rejection(
                    recipe_clone.get(),
                    operation,
                    VRecipe::Frozen(frozen),
                    RejectReason::PreconditionFailed,
                );
            }
            Err(error) => return Applied::unknown(UnknownCause::Read(error)),
        }

        let (result, witness_bounds) = {
            let recipe = frozen.get();
            let res = match recipe {
                Recipe::AnnotatedPublication(annotated) => {
                    let props = Some(&annotated.properties);
                    match annotated.inner.as_ref() {
                        Recipe::AdmitPublication(admit) => {
                            let mut a = Admission::from(admit);
                            a.properties = props;
                            self.exec_publication(a, None, &mut payload, None)
                        }
                        Recipe::ClaimedPublication(claimed) => {
                            let mut a = Admission::from(&claimed.admission);
                            a.properties = props;
                            self.exec_publication_with_claim(
                                a,
                                None,
                                &mut payload,
                                None,
                                core::slice::from_ref(&claimed.claim),
                            )
                        }
                        Recipe::MultiClaimedPublication(claimed) => {
                            let mut a = Admission::from(&claimed.admission);
                            a.properties = props;
                            self.exec_publication_with_claim(
                                a,
                                None,
                                &mut payload,
                                None,
                                claimed.claims.as_slice(),
                            )
                        }
                        Recipe::RetainedPublication(value) => {
                            let mut a = Admission::from(&value.admission);
                            a.properties = props;
                            self.exec_publication(
                                a,
                                Some(&value.retain_targets),
                                &mut payload,
                                None,
                            )
                        }
                        Recipe::RetainedQos0(value) => {
                            let mut a = Admission::from(value);
                            a.properties = props;
                            self.exec_publication(
                                a,
                                Some(&value.retain_targets),
                                &mut payload,
                                None,
                            )
                        }
                        Recipe::ExpiringPublication(value) => {
                            let (mut admit, mask) = match &value.admission {
                                ExpiringAdmission::Qos12(v) => (
                                    Admission::from(&v.admission),
                                    v.admission.retain.then_some(&v.retain_targets),
                                ),
                                ExpiringAdmission::Qos0(v) => {
                                    (Admission::from(v), Some(&v.retain_targets))
                                }
                                ExpiringAdmission::WideQos12(_)
                                | ExpiringAdmission::WideQos0(_) => {
                                    return settled(Settled::Rejected(
                                        RejectReason::PreconditionFailed,
                                    ));
                                }
                            };
                            admit.expiry = Some(value.expiry);
                            admit.properties = props;
                            self.exec_publication(admit, mask, &mut payload, None)
                        }
                        _ => Err(CommitErr::Refused(RejectReason::PreconditionFailed)),
                    }
                }
                Recipe::WillPublication(value) => self.exec_will_publish(value, &mut payload),
                Recipe::AdmitPublication(admit) => {
                    self.exec_publication(Admission::from(admit), None, &mut payload, None)
                }
                Recipe::ClaimedPublication(claimed) => self.exec_publication_with_claim(
                    Admission::from(&claimed.admission),
                    None,
                    &mut payload,
                    None,
                    core::slice::from_ref(&claimed.claim),
                ),
                Recipe::MultiClaimedPublication(claimed) => self.exec_publication_with_claim(
                    Admission::from(&claimed.admission),
                    None,
                    &mut payload,
                    None,
                    claimed.claims.as_slice(),
                ),
                Recipe::RetainedPublication(value) => self.exec_publication(
                    Admission::from(&value.admission),
                    Some(&value.retain_targets),
                    &mut payload,
                    None,
                ),
                Recipe::RetainedQos0(value) => self.exec_publication(
                    Admission::from(value),
                    Some(&value.retain_targets),
                    &mut payload,
                    None,
                ),
                Recipe::ReplaySubscriptions(_) | Recipe::TimedReplaySubscriptions(_) => {
                    let replay = recipe.replay_subscriptions().expect("a replay");
                    let update = &replay.update;
                    self.exec_route_updates(
                        update.session,
                        update.session_revision,
                        update.route_revision,
                        update.changes.as_slice(),
                        Some((update.operation, replay.first_publication, observed(recipe))),
                        chosen,
                    )
                }
                Recipe::ExpiringPublication(value) => {
                    let (mut admit, mask) = match &value.admission {
                        ExpiringAdmission::Qos12(v) => (
                            Admission::from(&v.admission),
                            v.admission.retain.then_some(&v.retain_targets),
                        ),
                        ExpiringAdmission::Qos0(v) => (Admission::from(v), Some(&v.retain_targets)),
                        ExpiringAdmission::WideQos12(_) | ExpiringAdmission::WideQos0(_) => {
                            return settled(Settled::Rejected(RejectReason::PreconditionFailed));
                        }
                    };
                    admit.expiry = Some(value.expiry);
                    self.exec_publication(admit, mask, &mut payload, None)
                }
                Recipe::MarkDeliveryStarted(cmd) => self.exec_started(cmd),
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
                        })
                        .collect();
                    self.exec_route_updates(
                        *session,
                        *session_revision,
                        *route_revision,
                        &list,
                        None,
                        None,
                    )
                }
                Recipe::UpdateSubscriptions(update) => self.exec_route_updates(
                    update.session,
                    update.session_revision,
                    update.route_revision,
                    update.changes.as_slice(),
                    None,
                    None,
                ),
                Recipe::ClaimDelivery(cmd) => self.exec_claim(cmd),
                Recipe::FinishDelivery(cmd) => self.exec_finish(cmd),
                Recipe::PreparePubrel(cmd) => self.exec_pubrel(cmd),
                Recipe::ConsumeDelivery(cmd) => self.exec_consume(cmd),
                Recipe::SessionLifecycle(cmd) => self.exec_session(cmd),
                Recipe::WideAdmit(_)
                | Recipe::WideRetainedQos0(_)
                | Recipe::WideWill(_)
                | Recipe::ReplayPage(_) => {
                    Err(CommitErr::Refused(RejectReason::PreconditionFailed))
                }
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
                if matches!(
                    facts,
                    CommitFacts::PublicationAdmitted { .. }
                        | CommitFacts::RetainedQos0Stored { .. }
                        | CommitFacts::RetainedQos0Short { value: true, .. }
                ) {
                    self.paths.admitted += 1;
                }
                self.record_operation(
                    operation,
                    VRecipe::Frozen(frozen),
                    Decision::Committed(facts),
                    witness_bounds,
                );
                self.revision += 1;
                Applied::committed(facts)
            }
            Err(CommitErr::Refused(reason)) => {
                let recipe_clone = frozen.clone();
                self.commit_rejection(
                    recipe_clone.get(),
                    operation,
                    VRecipe::Frozen(frozen),
                    reason,
                )
            }
            Err(CommitErr::NotWritten(cause)) => Applied::unknown(cause),
        }
    }
}

impl DurableStore for VolatileStore {
    fn read_wills(
        &self,
        after: Option<OperationId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        read::will_page(self, after, limit, budget)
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
        let after = after.map(ExpiryCursor::publication).transpose()?;
        // The sweep reads and ends general rows; inline rows (never expiring)
        // keep their sweep positions there.
        self.spill_inline_live();
        read::check_message_observation(self, now)?;
        let mut result = MessageExpirySweep {
            removed: BoundedVec::with_capacity(MESSAGE_EXPIRY_SWEEP_DELIVERIES)
                .map_err(|_| ReadError::AllocationFailed)?,
            ..MessageExpirySweep::default()
        };
        let limit = limit as usize;
        let mut candidates: Vec<(PublicationId, Option<MessageExpiry>)> = Vec::new();
        candidates
            .try_reserve_exact(limit)
            .map_err(|_| ReadError::AllocationFailed)?;
        let mut following = self
            .publication_order
            .from(after)
            .filter(|id| after != Some(*id))
            .filter_map(|id| Some((id, self.publications.get(&id)?.expiry())));
        candidates.extend(following.by_ref().take(limit));
        result.more = following.next().is_some();
        drop(following);
        for (id, _) in &candidates {
            read::check_message_candidate(self, *id)?;
        }
        result.next = candidates
            .last()
            .filter(|_| result.more)
            .map(|(id, _)| ExpiryCursor::AfterPublication(*id));

        // Preflight all mutations before touching `self`.
        let mut retained_topics_to_release: Vec<Vec<u8>> = Vec::new();
        for (id, expiry) in candidates {
            let Some(expiry) = expiry else {
                continue;
            };
            if expiry.observed.domain == now.domain && expiry.observed.tick > now.tick {
                continue;
            }
            match expiry.state(now).map_err(|_| ReadError::InvalidData)? {
                ExpiryState::Fresh { .. } => (),
                ExpiryState::TemporalUncertain => {
                    result.quarantined += 1;
                }
                ExpiryState::Expired => {
                    if let Some(topic) = self.retained_by_pub.get(&id).cloned() {
                        retained_topics_to_release.push(topic);
                        result.retained_removed += 1;
                    }
                    for delivery in self.deliveries_of(id, 0) {
                        if let Some(claim) = self.outbound.get(&delivery) {
                            // A claimed copy stays; one not seen started may
                            // have been sent or not.
                            result.quarantined += u32::from(!claim.started);
                            continue;
                        }
                        let record = self
                            .obligations
                            .get(&delivery)
                            .ok_or(ReadError::InvalidData)?;
                        result
                            .removed
                            .try_push(ExpiredDelivery {
                                delivery,
                                target: record.target,
                                payload_len: 0,
                                qos: record.qos,
                            })
                            .map_err(|_| ReadError::LimitExceeded)?;
                    }
                }
            }
        }
        if result.removed.is_empty() && result.retained_removed == 0 {
            return Ok(result);
        }
        let next_rev = self.next_revision().map_err(|_| ReadError::Unavailable)?;
        for topic in retained_topics_to_release {
            self.release_retained_in_place(&topic);
        }
        for ended in result.removed.as_slice() {
            self.end_obligation_in_place(ended.delivery);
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
                let fence = !self.fences.is_empty() && self.fences.contains(&operation);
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
                    .range(first..=last)
                    .take(ceiling)
                    .map(|id| (*id, true)),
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
                self.fences.remove(&operation);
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
                .range(start..=end)
                .take(ceiling)
                .map(|id| (*id, true)),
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
                self.fences.remove(&id);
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
            self.spill_inline_live();
            if !self.validated {
                read::check_inventory_bound(self)?;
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
                for intent in self.wills.values_mut() {
                    intent.state = WillState::Pending;
                }
                for (id, detach) in to_detach {
                    if let Some(row) = self.sessions.get_mut(&id) {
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
        self.apply_owned_inner(command.recipe.clone(), command.payload.clone(), None)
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
                self.fences.insert(operation);
                self.revision = next_rev;
                Resolved {
                    outcome: StoreOutcome::RejectedCertain(RejectReason::Fenced),
                    fenced_now: true,
                }
            }
        }
    }

    fn admin(&mut self, command: AdminCommand) -> Result<AdminDone, AdminRefused> {
        self.spill_inline_live();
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
                self.sessions.insert(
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
                if let Some(targets) = self.routes.get(&topic) {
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
                self.routes
                    .entry(topic.clone())
                    .or_default()
                    .push(RouteTarget {
                        session,
                        qos,
                        options: SubscriptionOptions::DEFAULT,
                    });
                self.total_routes += 1;
                self.routes_by_session
                    .entry(session)
                    .or_default()
                    .insert(topic);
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
                for operation in op_keys.iter().copied().chain(self.fences.iter().copied()) {
                    if retired(&operation) {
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
                self.fences.retain(|op| !retired(op));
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

    fn read_work_with_budget(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WorkPage, ReadError> {
        read::work_page(self, session, after, limit, budget)
    }

    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError> {
        read::build_snapshot(self, budget)
    }
}
