//! The interface of the store: `DurableStore`, the writer every store
//! realises, and the types it speaks in.
//!
//! Every method of `DurableStore` is one step in the single order of
//! authority (DEM-011). The deterministic store (`MemoryStore`, in
//! `mqttiumd-lab`) and the SQLite store (`mqttiumd-store-sqlite`) realise
//! it, and pass the same contract tests (`mqttiumd_lab::store::conformance`).
//! It lives in a crate of its own so that the bench can depend on both
//! stores, and the SQLite store on this interface alone.

#![forbid(unsafe_code)]

pub mod progress;

use std::collections::{BTreeMap, BTreeSet};

use mqttiumd_contract::access::{AccessCheck, SharedAccess};
use mqttiumd_contract::capacity::{
    BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References,
};
use mqttiumd_contract::command::{Command, DeliveryCause, EpochLedger, OpenEpoch};
use mqttiumd_contract::effects::{InboundPhase, RecoveredFact};
use mqttiumd_contract::ids::{
    DeliveryId, ExchangeId, InboundPacketId, OperationId, OutboundPacketId, PayloadId,
    PublicationId, Revision, RunEpoch, SessionId,
};
pub use mqttiumd_contract::message_expiry::ExpiredDelivery;
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{
    CommitFacts, OpeningOutcome, RejectReason, StoreOutcome, StoreReply, StoreViolation,
};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::pubsub::WorkItem;
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, ReceiptClosure, ReceiptCollection,
    ReceiptCollectionReply, ReceiptOrigin,
};

/// The longest ClientID MQTT can carry: a UTF-8 string with a two-byte
/// length. A session never holds a longer one, and a recovered session
/// fact is built within this budget.
pub const MAX_CLIENT_ID_BYTES: usize = 65_535;

/// The rows of a data set, by the section of the recovery inventory they
/// fill: what a store holds, or the most it may hold (`admitted_by`).
///
/// Admission charges every row to a limit, so the rows a store holds and the
/// rows recovery accepts have one source: a state the limits admitted is
/// never refused for its size, and a file that holds more rows of a kind
/// than its limits admit is refused before they are read into memory.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct InventoryRows {
    /// Route memberships: a filter counts once per target.
    pub routes: usize,
    pub sessions: usize,
    pub inbound: usize,
    pub obligations: usize,
    /// Receipts and fences together: each holds one receipt slot.
    pub receipts: usize,
    pub receipt_origins: usize,
    /// Claims of deliveries. They are no facts of their own: recovery hands
    /// each over with its delivery.
    pub claims: usize,
    /// Retained values, no facts either.
    pub retained: usize,
}

impl InventoryRows {
    /// The facts every inventory starts with: the open epoch, the limits and
    /// the route table.
    pub const FIXED_FACTS: usize = 3;

    /// The most rows of each kind a data set with these limits holds.
    #[must_use]
    pub fn admitted_by(limits: Limits) -> Self {
        let count = |slots: u64| usize::try_from(slots).unwrap_or(usize::MAX);
        Self {
            routes: mqttiumd_contract::pubsub::MAX_SUBSCRIPTIONS,
            sessions: limits.max_sessions,
            inbound: count(limits.exchange_slots.get()),
            obligations: count(limits.references.get()),
            receipts: count(limits.receipt_slots.get()),
            receipt_origins: mqttiumd_contract::receipts::MAX_RECEIPT_ORIGINS,
            claims: count(limits.exchange_slots.get()),
            retained: mqttiumd_contract::retained::MAX_RETAINED_TOPICS
                .min(count(limits.references.get())),
        }
    }

    /// Whether a data set with these limits can hold these rows: no kind is
    /// above its count, and the kinds charged to one limit share it, inbound
    /// exchanges with claims and obligations with retained values.
    #[must_use]
    pub fn within(self, limits: Limits) -> bool {
        let bound = Self::admitted_by(limits);
        self.routes <= bound.routes
            && self.sessions <= bound.sessions
            && self.inbound.saturating_add(self.claims) <= bound.claims
            && self.obligations.saturating_add(self.retained) <= bound.obligations
            && self.receipts <= bound.receipts
            && self.receipt_origins <= bound.receipt_origins
            && self.retained <= bound.retained
    }

    /// The facts of an inventory of these rows, the fixed ones included.
    #[must_use]
    pub const fn facts(self) -> usize {
        Self::FIXED_FACTS
            .saturating_add(self.routes)
            .saturating_add(self.sessions)
            .saturating_add(self.inbound)
            .saturating_add(self.obligations)
            .saturating_add(self.receipts)
            .saturating_add(self.receipt_origins)
    }

    /// The publications these rows can keep: each is held by an inbound
    /// exchange, an obligation or a retained value, and a retained value is
    /// charged as an obligation is.
    #[must_use]
    pub const fn publications(self) -> usize {
        self.obligations.saturating_add(self.inbound)
    }
}

/// A sweep visits at most four publications and returns at most 4096 deliveries.
pub const MESSAGE_EXPIRY_SWEEP_PUBLICATIONS: u32 = 4;
pub const MESSAGE_EXPIRY_SWEEP_DELIVERIES: usize = 4_096;

/// A page of a policy purge visits at most this many queued deliveries.
pub const POLICY_PURGE_PAGE_ROWS: usize = 512;

/// Whose queued deliveries a policy purge examines.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PurgeScope {
    /// Every stored session: the total pass of start-up.
    All,
    /// The sessions of these principals; None is the shared anonymous one.
    Principals(Vec<Option<SharedBytes>>),
}

/// One page of the receiptless purge of a policy reconcile: the queued,
/// never-started deliveries removed because their target may no longer read
/// them. A started delivery is kept and finishes. Running a page again
/// removes nothing more; a lost answer is retried with the same cursor.
#[derive(PartialEq, Eq, Debug)]
pub struct PolicyPurgePage {
    pub removed: BoundedVec<ExpiredDelivery>,
    pub more: bool,
    pub next: Option<DeliveryId>,
}

impl Default for PolicyPurgePage {
    fn default() -> Self {
        Self {
            // Empty, with no backing storage, as `MessageExpirySweep`.
            removed: BoundedVec::with_capacity(0).expect("zero capacity does not allocate"),
            more: false,
            next: None,
        }
    }
}

/// Absolute receiptless maintenance knowledge. A lost response can be retried
/// with the same observation and key cursor without granting credits twice.
#[derive(PartialEq, Eq, Debug)]
pub struct MessageExpirySweep {
    pub removed: BoundedVec<ExpiredDelivery>,
    pub retained_removed: u32,
    pub quarantined: u32,
    pub more: bool,
    pub next: Option<PublicationId>,
}

impl Default for MessageExpirySweep {
    fn default() -> Self {
        Self {
            // This default is an empty result and allocates no backing storage.
            // Writers reserve the bounded result they need fallibly instead.
            removed: BoundedVec::with_capacity(0).expect("zero capacity does not allocate"),
            retained_removed: 0,
            quarantined: 0,
            more: false,
            next: None,
        }
    }
}

/// Stable causes of a failed durable read. A failure establishes neither
/// absence nor a rejection and never authorises executing an uncertain command.
/// Driver details and offending durable values are deliberately not carried.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReadError {
    InvalidData,
    LimitExceeded,
    Unavailable,
    Io,
    AllocationFailed,
}

impl ReadError {
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::InvalidData => "InvalidData",
            Self::LimitExceeded => "LimitExceeded",
            Self::Unavailable => "Unavailable",
            Self::Io => "Io",
            Self::AllocationFailed => "AllocationFailed",
        }
    }
}

/// The read whose result was unavailable, including failures before Started.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReadPhase {
    Open,
    Ledger,
    Opening,
    Lookup,
    Snapshot,
    Inspect,
    Recovery,
    Work,
    Maintenance,
}

impl ReadPhase {
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Open => "Open",
            Self::Ledger => "Ledger",
            Self::Opening => "Opening",
            Self::Lookup => "Lookup",
            Self::Snapshot => "Snapshot",
            Self::Inspect => "Inspect",
            Self::Recovery => "Recovery",
            Self::Work => "Work",
            Self::Maintenance => "Maintenance",
        }
    }
}

/// Independent limits on rows, copied field bytes and aggregate logical bytes.
/// `PAGE` and `COLLECTION` bound one page; `SNAPSHOT` is the limit of an
/// inspection; `complete` is that of a reader of the store itself, which must
/// read every state its limits admit.
/// Checks precede application-owned copies; field-specific limits still apply.
/// These bound the reader's work, not SQLite's internal page cache or allocator.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReadBudget {
    pub max_rows: usize,
    pub max_bytes: usize,
    pub max_field_bytes: usize,
}

impl ReadBudget {
    pub const SNAPSHOT: Self = Self {
        max_rows: 262_144,
        max_bytes: 256 * 1024 * 1024,
        max_field_bytes: 16 * 1024 * 1024,
    };

    pub const PAGE: Self = Self {
        max_rows: 4_096,
        max_bytes: 10 * 1024 * 1024,
        max_field_bytes: 2 * 1024 * 1024,
    };

    /// A closure can validate MAX_COLLECTION_ROWS canonical subscription
    /// recipes or wide-fanout admissions. Keep a separate finite budget rather
    /// than widening every page reader.
    pub const COLLECTION: Self = Self {
        max_rows: mqttiumd_contract::receipts::MAX_COLLECTION_ROWS as usize,
        max_bytes: 24 * 1024 * 1024,
        max_field_bytes: 2 * 1024 * 1024,
    };

    /// The budget of a read of the whole state of a data set with these
    /// limits: every state its admissions can build fits in it. The rows are
    /// those of `InventoryRows` and what they keep; the bytes are the widest
    /// row of each kind, the payload and Will accounts apart. It is a
    /// ceiling, not a size to reserve.
    #[must_use]
    pub fn complete(limits: Limits) -> Self {
        use mqttiumd_contract::command::Recipe;
        use mqttiumd_contract::properties::MAX_CANONICAL_PROPERTY_BYTES;
        use mqttiumd_contract::session::MAX_SESSION_OWNER_BYTES;
        use mqttiumd_contract::will::{MAX_WILL_BYTES, MAX_WILL_INTENTS, MAX_WILL_TOPIC_BYTES};
        // The fixed columns of a row and what a reader charges for it.
        const ROW: usize = 512;
        let held = InventoryRows::admitted_by(limits);
        let topic = limits.max_topic_bytes;
        let recipe = Recipe::max_canonical_len(limits.max_targets_per_admission, topic);
        // A command refused for being wider than the limits leaves its recipe
        // in the receipt of the refusal: one field has room for the widest
        // recipe of the format.
        let format = usize::from(u16::MAX);
        let field = Recipe::max_canonical_len(format, format)
            .max(limits.max_payload_bytes)
            .max(topic);
        let named = MAX_CLIENT_ID_BYTES + MAX_SESSION_OWNER_BYTES;
        let account = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
        // The header of the data set and its session clock, then each table:
        // its rows and the bytes one holds beside its fixed columns.
        let (rows, bytes) = [
            (2, 0),
            (held.sessions, named),
            (MAX_WILL_INTENTS, named + MAX_WILL_TOPIC_BYTES),
            (held.routes, topic),
            (held.receipts, recipe),
            (held.receipt_origins, 0),
            (
                held.publications(),
                topic.saturating_add(MAX_CANONICAL_PROPERTY_BYTES),
            ),
            (held.retained, topic.saturating_add(named)),
            // The payloads: each is held by an obligation or a retained value.
            (held.obligations, 0),
            (held.obligations, 0),
            (held.claims, 0),
            (held.inbound, 0),
        ]
        .into_iter()
        .fold((0usize, 0usize), |(rows, bytes), (count, variable)| {
            (
                rows.saturating_add(count),
                bytes.saturating_add(count.saturating_mul(variable.saturating_add(ROW))),
            )
        });
        Self {
            max_rows: rows,
            max_bytes: bytes
                .saturating_add(account(limits.payload_bytes.get()))
                .saturating_add(account(MAX_WILL_BYTES)),
            max_field_bytes: field,
        }
    }

    pub fn check_field(self, bytes: usize) -> Result<(), ReadError> {
        if bytes > self.max_field_bytes || bytes > self.max_bytes {
            Err(ReadError::LimitExceeded)
        } else {
            Ok(())
        }
    }

    pub fn check_totals(self, rows: usize, bytes: usize) -> Result<(), ReadError> {
        if rows > self.max_rows || bytes > self.max_bytes {
            Err(ReadError::LimitExceeded)
        } else {
            Ok(())
        }
    }
}

/// One observation in an explicitly identified monotonic boot-clock domain.
/// Ticks and logical progress are checked nanoseconds, never UTC or Instant.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SessionClockReading {
    pub domain: [u8; 32],
    pub tick: u64,
}

/// The one durable anchor. Checkpoints overwrite it, never append history.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SessionClockAnchor {
    pub reading: SessionClockReading,
    pub logical: u64,
}

impl SessionClockAnchor {
    /// Only a recognized identical domain may account uncommitted elapsed time.
    pub fn observe(self, reading: SessionClockReading) -> Result<u64, ReadError> {
        if reading.domain != self.reading.domain {
            return Err(ReadError::Unavailable);
        }
        let elapsed = reading
            .tick
            .checked_sub(self.reading.tick)
            .ok_or(ReadError::InvalidData)?;
        self.logical
            .checked_add(elapsed)
            .ok_or(ReadError::InvalidData)
    }

    pub fn advance(
        previous: Option<Self>,
        reading: SessionClockReading,
    ) -> Result<Self, ReadError> {
        let logical = match previous {
            Some(anchor) if anchor.reading.domain == reading.domain => anchor.observe(reading)?,
            Some(anchor) => anchor.logical,
            None => 0,
        };
        Ok(Self { reading, logical })
    }
}

/// The durable limits of a data set, fixed when it is created.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Limits {
    pub payload_bytes: PayloadBytes,
    pub references: References,
    pub exchange_slots: ExchangeSlots,
    pub receipt_slots: ReceiptSlots,
    pub max_targets_per_admission: usize,
    pub max_topic_bytes: usize,
    pub max_payload_bytes: usize,
    /// Active sessions at a time. Terminal ones are not counted: their
    /// identity is never used again, and they hold nothing.
    pub max_sessions: usize,
    pub max_route_targets: usize,
}

/// The receipts of the openings that may install a Will. Each holds the Will
/// it installed, so they are bounded apart from the other receipts, by number
/// and by the bytes of their recipes. Every store admits one with
/// [`has_room`](Self::has_room) and reads its own back with
/// [`within`](Self::within): what one admits, none refuses to read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct OpenReceipts {
    pub rows: usize,
    pub bytes: u64,
}

impl OpenReceipts {
    pub const MAX_ROWS: usize = 8_192;
    pub const MAX_BYTES: u64 = 8 * 1024 * 1024;

    /// With one more receipt, whose recipe takes `bytes`.
    #[must_use]
    pub const fn and(self, bytes: usize) -> Self {
        self.plus(Self {
            rows: 1,
            bytes: bytes as u64,
        })
    }

    #[must_use]
    pub const fn plus(self, more: Self) -> Self {
        Self {
            rows: self.rows.saturating_add(more.rows),
            bytes: self.bytes.saturating_add(more.bytes),
        }
    }

    /// Without one, whose recipe took `bytes`.
    #[must_use]
    pub const fn without(self, bytes: usize) -> Self {
        Self {
            rows: self.rows.saturating_sub(1),
            bytes: self.bytes.saturating_sub(bytes as u64),
        }
    }

    pub const fn within(self) -> Result<(), ReadError> {
        if self.rows > Self::MAX_ROWS || self.bytes > Self::MAX_BYTES {
            return Err(ReadError::LimitExceeded);
        }
        Ok(())
    }

    /// Whether a store that holds these has room for the receipt of a new
    /// command: `opening` is the length of its recipe when it is one of them.
    pub fn has_room(self, opening: Option<usize>) -> Result<bool, ReadError> {
        self.within()?;
        Ok(opening.is_none_or(|bytes| self.and(bytes).within().is_ok()))
    }
}

/// What the accounts currently charge. Never above the limits.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Accounts {
    pub payload_bytes: PayloadBytes,
    pub references: References,
    pub exchange_slots: ExchangeSlots,
    pub receipt_slots: ReceiptSlots,
}

impl Accounts {
    /// What one receipt or one fence holds.
    pub const RECEIPT: Self = Self::receipt();

    const fn receipt() -> Self {
        Self {
            payload_bytes: PayloadBytes::ZERO,
            references: References::ZERO,
            exchange_slots: ExchangeSlots::ZERO,
            receipt_slots: ReceiptSlots::new(1),
        }
    }
}

/// Life cycle of a session incarnation.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SessionState {
    Active,
    /// The session was deleted. Its identity is never used again.
    Terminal,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionRecord {
    pub client_id: Vec<u8>,
    pub revision: Revision,
    pub state: SessionState,
    pub expiry: mqttiumd_contract::session::SessionExpiry,
    pub opened_by: Option<OperationId>,
    pub detached: Option<mqttiumd_contract::session::SessionDetachment>,
    /// The user the session belongs to; None is the one principal shared by
    /// anonymous clients. Another user's Open of this ClientID is refused.
    pub owner: Option<Vec<u8>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RouteTarget {
    pub session: SessionId,
    pub qos: Qos,
    pub options: mqttiumd_contract::pubsub::SubscriptionOptions,
}

/// The durable decision about one operation.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Decision {
    Committed(CommitFacts),
    Rejected(RejectReason),
}

/// The receipt of an operation: its exact recipe and what was decided.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct OperationRecord {
    /// The canonical bytes of the recipe, compared byte for byte when the
    /// operation is presented again (DEM-009).
    pub recipe: Vec<u8>,
    pub decision: Decision,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PublicationRecord {
    /// Frozen retained version for a distinct replay occurrence.
    pub retained_version: Option<PublicationId>,
    pub operation: OperationId,
    pub source: SessionId,
    pub topic: Vec<u8>,
    pub qos: Qos,
    pub retain: bool,
    pub expiry: Option<MessageExpiry>,
    pub properties: Option<std::sync::Arc<mqttiumd_contract::properties::PublishProperties>>,
    pub payload: PayloadId,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PayloadRecord {
    /// Shared with the store that holds the payload in memory.
    pub bytes: SharedBytes,
    /// Live obligations plus the current retained entry. Never zero: a
    /// payload with no responsibility is not kept, and its bytes are
    /// not charged.
    pub references: u64,
}

/// Durable phase of an obligation. A guarded terminal operation removes it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ObligationPhase {
    Pending,
    /// A claimed QoS 2 delivery must send PUBREL and await PUBCOMP.
    AwaitPubcomp,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ObligationRecord {
    pub retain: bool,
    pub target: SessionId,
    pub target_revision: Revision,
    pub qos: Qos,
    pub cause: DeliveryCause,
    pub phase: ObligationPhase,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct InboundRecord {
    pub exchange: ExchangeId,
    pub publication: PublicationId,
    pub phase: InboundPhase,
}

/// A durable outgoing intent. Its claim operation also guards slot reuse.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct OutboundRecord {
    pub target: SessionId,
    pub target_revision: Revision,
    pub packet_id: OutboundPacketId,
    pub claim: OperationId,
    /// A durable positive-byte observation; an unmarked claim is uncertain.
    pub started: bool,
}

/// One coherent live key page, ordered by DeliveryId, with the admitted QoS
/// preserved independently of later subscription changes. A new scan starts
/// at None.
#[derive(PartialEq, Eq, Debug)]
pub struct WorkPage {
    pub items: BoundedVec<WorkItem>,
    pub next: Option<DeliveryId>,
}

#[derive(PartialEq, Eq, Debug)]
pub struct WillPage {
    pub items: BoundedVec<mqttiumd_contract::will::WillIntent>,
    pub next: Option<OperationId>,
}

/// Everything that survives a crash. It is also the snapshot of a store:
/// two stores in the same durable state compare equal, and every
/// collection is ordered by its key.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RetainedRecord {
    pub publication: PublicationId,
    pub producer_client_id: Vec<u8>,
    /// The user of the session (or of the Will) that produced it; None is
    /// the shared anonymous principal.
    pub producer_owner: Option<Vec<u8>>,
}

/// The durable QoS 1/2 obligations towards one session, read at recovery
/// for the per-session queue bound: how many, and their payload bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct QueuedCount {
    pub target: SessionId,
    pub messages: u64,
    pub payload_bytes: u64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DurableState {
    /// Independent intentions; Pending entries outlive their source session.
    pub wills: BTreeMap<OperationId, mqttiumd_contract::will::WillIntent>,
    pub ledger: EpochLedger,
    /// Closed epochs up to this one had their receipts collected; zero
    /// when nothing was collected.
    pub collected_through: RunEpoch,
    /// Advances at every commit. A recovery cursor names the revision it
    /// reads, and refuses to continue on another one.
    pub revision: u64,
    pub limits: Limits,
    pub accounts: Accounts,
    pub next_session: SessionId,
    pub session_clock: Option<SessionClockAnchor>,
    pub route_revision: Revision,
    pub sessions: BTreeMap<SessionId, SessionRecord>,
    pub routes: BTreeMap<Vec<u8>, Vec<RouteTarget>>,
    /// Every receipt, admitted or rejected, holds one receipt slot.
    pub operations: BTreeMap<OperationId, OperationRecord>,
    /// Identities closed by `ResolveAndFence` before any command arrived.
    /// Each holds one receipt slot, like a receipt.
    pub fences: BTreeSet<OperationId>,
    /// Compact non-execution guards, distinct from physical retained rows.
    pub receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    pub retained: BTreeMap<Vec<u8>, RetainedRecord>,
    pub publications: BTreeMap<PublicationId, PublicationRecord>,
    pub payloads: BTreeMap<PayloadId, PayloadRecord>,
    pub obligations: BTreeMap<DeliveryId, ObligationRecord>,
    pub inbound: BTreeMap<(SessionId, InboundPacketId), InboundRecord>,
    pub outbound: BTreeMap<DeliveryId, OutboundRecord>,
}

/// Commands that prepare or administer a data set. A fixture is set up
/// through these, never by writing state.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum AdminCommand {
    /// Creates a persistent session for a ClientID no active session has.
    CreateSession { client_id: Vec<u8> },
    /// Adds one destination to the exact-topic route of `topic`.
    AddRoute {
        topic: Vec<u8>,
        session: SessionId,
        qos: Qos,
    },
    /// Makes a session terminal. Its inbound markers go with it, and the
    /// obligations *towards* it end with their accounts released. The
    /// obligations of the publications it produced, towards other
    /// sessions, are not touched.
    DeleteSession { session: SessionId },
    /// Collects the receipts of closed epochs up to `through`.
    CollectClosedEpochs { through: RunEpoch },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AdminDone {
    SessionCreated {
        session: SessionId,
        revision: Revision,
    },
    RouteAdded {
        route_revision: Revision,
    },
    SessionDeleted,
    Collected,
}

/// Why an administration command changed nothing.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AdminRefused {
    DuplicateClientId,
    UnknownSession,
    DuplicateTarget,
    TableFull,
    TopicTooLong,
    /// Longer than `MAX_CLIENT_ID_BYTES`.
    ClientIdTooLong,
    /// A counter reached its end; nothing wraps.
    Exhausted,
    /// The epoch is open or was never opened: nothing to collect.
    EpochNotClosed,
    /// The durable medium refused the write.
    WriteFailed,
    /// The store found its own accounting broken. Nothing was committed.
    Inconsistent,
}

/// Why a store answered `PendingOrUnknown` to a command: a diagnosis for
/// the operator, never an input of the core. The cause is that of this
/// attempt only. It says nothing of an earlier one: an operation an earlier
/// attempt committed can be answered undecided again, for instance when the
/// read of its receipt fails, and an attempt whose `Commit` failed may have
/// been made durable all the same.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum UnknownCause {
    /// The medium is declared failing (`Durability::Failing`): nothing
    /// that had to be written was.
    FailingMedium,
    /// The write transaction could not be begun.
    Begin,
    /// A read, or a statement that stages the command, failed; the code
    /// says how. A durable value that does not decode is `InvalidData`.
    /// SQLite reports a failed statement of its staging, a write included,
    /// through the same codes.
    Read(ReadError),
    /// No room for a receipt: the command could be recorded neither as
    /// decided nor as rejected (receipt slots, or the bounded room of open
    /// Will receipts).
    NoReceiptRoom,
    /// The revision of the store reached its end; nothing wraps.
    RevisionExhausted,
    /// The commit failed: SQLite's `COMMIT`, or the write and sync of the
    /// log store's frame. The transaction may be durable all the same.
    Commit,
    /// The engine dropped the transaction of a group under a member, or a
    /// savepoint of it could not be closed: no member may be committed.
    TransactionLost,
    /// The store has stopped writing until it is reopened (the log store,
    /// after a checkpoint whose rename it could not tell took effect):
    /// nothing was written.
    Stalled,
}

impl UnknownCause {
    /// The stable name of the cause, in snake case.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::FailingMedium => "failing_medium",
            Self::Begin => "begin",
            Self::Read(ReadError::InvalidData) => "read_invalid_data",
            Self::Read(ReadError::LimitExceeded) => "read_limit_exceeded",
            Self::Read(ReadError::Unavailable) => "read_unavailable",
            Self::Read(ReadError::Io) => "read_io",
            Self::Read(ReadError::AllocationFailed) => "read_allocation_failed",
            Self::NoReceiptRoom => "no_receipt_room",
            Self::RevisionExhausted => "revision_exhausted",
            Self::Commit => "commit",
            Self::TransactionLost => "transaction_lost",
            Self::Stalled => "store_stalled",
        }
    }

    /// Whether this attempt may have made its command durable: a triage
    /// hint for the operator, never an input of the core or of a wire
    /// decision. False when the attempt wrote nothing (it failed before or
    /// without a write: `Begin`, `Read(_)`, `NoReceiptRoom`,
    /// `RevisionExhausted`, `FailingMedium`, `Stalled`); true, conservatively, when
    /// it failed at or after its commit (`Commit`, `TransactionLost`).
    /// Like the cause, it describes this attempt only: an operation an
    /// earlier attempt committed is answered `false` when, for instance,
    /// the read of its receipt fails.
    #[must_use]
    pub const fn attempt_may_have_committed(self) -> bool {
        match self {
            Self::FailingMedium
            | Self::Begin
            | Self::Read(_)
            | Self::NoReceiptRoom
            | Self::RevisionExhausted
            | Self::Stalled => false,
            Self::Commit | Self::TransactionLost => true,
        }
    }
}

/// An outcome established before an application, that the application
/// only reports: the operation was decided (a repetition, answered from its
/// receipt), retired, or certainly rejected without a receipt of this
/// application (fenced, closed epoch, another incarnation).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Settled {
    Committed(CommitFacts),
    Rejected(RejectReason),
    Retired,
}

impl Settled {
    /// The outcome as the core reads it; never `PendingOrUnknown`.
    #[must_use]
    pub const fn outcome(self) -> StoreOutcome {
        match self {
            Self::Committed(facts) => StoreOutcome::Committed(facts),
            Self::Rejected(reason) => StoreOutcome::RejectedCertain(reason),
            Self::Retired => StoreOutcome::RetiredOutcomeUnavailable,
        }
    }
}

impl From<Decision> for Settled {
    /// What a receipt records.
    fn from(decision: Decision) -> Self {
        match decision {
            Decision::Committed(facts) => Self::Committed(facts),
            Decision::Rejected(reason) => Self::Rejected(reason),
        }
    }
}

/// What applying a command did.
///
/// An undecided answer (`PendingOrUnknown`) names its cause, and only such
/// an answer does. Every field is private and set once by a constructor;
/// only [`Applied::unknown`] builds an undecided answer, and no constructor
/// takes an outcome that could be undecided. Equality compares the cause
/// too: two stores that answer the same command undecided for different
/// reasons do not give the same answer.
///
/// An answer cannot be changed after it is built,
///
/// ```compile_fail,E0616
/// use mqttiumd_contract::outcome::{StoreOutcome, StoreReply};
/// use mqttiumd_store_api::{Applied, Settled};
///
/// let mut applied = Applied::settled(Settled::Retired);
/// applied.reply = StoreReply::Outcome(StoreOutcome::PendingOrUnknown);
/// ```
///
/// nor built undecided without its cause:
///
/// ```compile_fail,E0451
/// use mqttiumd_contract::outcome::{StoreOutcome, StoreReply};
/// use mqttiumd_store_api::Applied;
///
/// let _ = Applied {
///     reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
///     committed_now: false,
///     wrote: false,
///     unknown: None,
/// };
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Applied {
    reply: StoreReply,
    committed_now: bool,
    wrote: bool,
    /// Present exactly when `reply` is `PendingOrUnknown`.
    unknown: Option<UnknownCause>,
}

impl Applied {
    /// The application that committed the effect of the operation.
    #[must_use]
    pub const fn committed(facts: CommitFacts) -> Self {
        Self {
            reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
            committed_now: true,
            wrote: true,
            unknown: None,
        }
    }

    /// The application that recorded the certain rejection of the
    /// operation, for `reason`, on a receipt.
    #[must_use]
    pub const fn rejection_recorded(reason: RejectReason) -> Self {
        Self {
            reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(reason)),
            committed_now: false,
            wrote: true,
            unknown: None,
        }
    }

    /// An outcome established before this application, which writes
    /// nothing.
    #[must_use]
    pub const fn settled(settled: Settled) -> Self {
        Self {
            reply: StoreReply::Outcome(settled.outcome()),
            committed_now: false,
            wrote: false,
            unknown: None,
        }
    }

    /// A command presented under an identity that records another recipe.
    #[must_use]
    pub const fn violation(violation: StoreViolation) -> Self {
        Self {
            reply: StoreReply::Violation(violation),
            committed_now: false,
            wrote: false,
            unknown: None,
        }
    }

    /// Nothing certain can be said, for `cause`; this call did not confirm
    /// a write (a commit may still have reached durable storage before
    /// confirmation was lost).
    #[must_use]
    pub const fn unknown(cause: UnknownCause) -> Self {
        Self {
            reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
            committed_now: false,
            wrote: false,
            unknown: Some(cause),
        }
    }

    /// The reply the core receives.
    #[inline]
    #[must_use]
    pub const fn reply(&self) -> StoreReply {
        self.reply
    }

    /// Whether this application is the one that committed the effect of
    /// the operation. False for a repetition, a rejection or a violation.
    #[inline]
    #[must_use]
    pub const fn committed_now(&self) -> bool {
        self.committed_now
    }

    /// Whether this call confirmed a new durable write: the effect, or the
    /// receipt of a rejection. False for a repetition, a violation, or an
    /// undecided answer (even when a commit actually reached durable
    /// storage before confirmation was lost). The point after a confirmed
    /// commit is passed exactly when this is true.
    #[inline]
    #[must_use]
    pub const fn wrote(&self) -> bool {
        self.wrote
    }

    /// Why the reply is `PendingOrUnknown`; `None` for any other reply.
    #[inline]
    #[must_use]
    pub const fn unknown_cause(&self) -> Option<UnknownCause> {
        self.unknown
    }
}

/// What `ResolveAndFence` established.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Resolved {
    pub outcome: StoreOutcome,
    /// Whether this call is the one that made the fence durable. False
    /// when the outcome was already established, and when no fence
    /// could be written.
    pub fenced_now: bool,
}

/// A position in the recovery inventory of one read of one store access.
///
/// A page asked without a cursor is a first page; answered, it begins a new
/// read and ends the one before it. The cursors of a read are bound to that
/// read and to the state it began in. A store continues only its current
/// read, in that state: any other cursor is refused with
/// `RecoveryRefused::FrontierMoved`, and the inventory is read again from
/// the start. A refused page, first or not, begins and ends nothing.
///
/// Reads are numbered per access, from 1 since it was opened: a cursor means
/// nothing to another access, or to the same store opened again. The number
/// never wraps: once it is exhausted a first page is refused with
/// `ReadError::LimitExceeded`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RecoveryCursor {
    read: u64,
    revision: u64,
    position: usize,
}

impl RecoveryCursor {
    /// The position `position` of the inventory that read number `read`
    /// reads at state revision `revision`. Built by a store for its next
    /// page; a cursor is only ever handed back to the store that issued it.
    #[must_use]
    pub const fn new(read: u64, revision: u64, position: usize) -> Self {
        Self {
            read,
            revision,
            position,
        }
    }

    /// The number of the read the cursor continues.
    #[must_use]
    pub const fn read(self) -> u64 {
        self.read
    }

    /// The state revision the inventory was read at.
    #[must_use]
    pub const fn revision(self) -> u64 {
        self.revision
    }

    /// The position of the next fact in that inventory.
    #[must_use]
    pub const fn position(self) -> usize {
        self.position
    }
}

#[derive(PartialEq, Eq, Debug)]
pub struct RecoveryPage {
    pub facts: BoundedVec<RecoveredFact>,
    /// Where the next page starts; `None` when this page is the last.
    pub next: Option<RecoveryCursor>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RecoveryRefused {
    /// The state changed since the cursor was issued, or another read began
    /// since (`RecoveryCursor`): the pages would not make one coherent
    /// inventory, which is read again from the start.
    FrontierMoved,
    /// A page of zero facts makes no progress.
    EmptyPage,
    /// The inventory remains incomplete. The exact durable-read cause is
    /// preserved; a size refusal is not an allocation failure.
    Read(ReadError),
}

impl RecoveryRefused {
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::FrontierMoved => "FrontierMoved",
            Self::EmptyPage => "EmptyPage",
            Self::Read(error) => error.code(),
        }
    }
}

/// The writer of a store. Each method is one step in the single order
/// of authority; a method either commits entirely or changes nothing.
pub trait DurableStore {
    /// Visit a bounded key range, removing only unclaimed expired copies.
    /// Any outbound claim preserves its copy. Unknown message domains are
    /// quarantined, never assigned an invented elapsed time or deleted here.
    /// Limits are 1..=MESSAGE_EXPIRY_SWEEP_PUBLICATIONS; result identities fit
    /// MESSAGE_EXPIRY_SWEEP_DELIVERIES. The caller advances `after` only after
    /// receiving the absolute result; no historical cursor table is stored.
    /// `ReadError::Unavailable` says that nothing was written, for a cause that
    /// can pass by itself: the same page is sent again. After any other error
    /// it is not.
    fn expire_messages(
        &mut self,
        _now: MessageTime,
        _after: Option<PublicationId>,
        _limit: u32,
    ) -> Result<MessageExpirySweep, ReadError> {
        Err(ReadError::Unavailable)
    }

    /// Compare-and-set the singleton clock anchor without creating a receipt.
    /// A repeated/lost reply is reconciled by its absolute returned anchor.
    /// A stale expectation returns the current anchor and performs no update.
    /// `ReadError::Unavailable` says what it says of a page of
    /// `expire_messages`: the checkpoint is sent again, and after any other
    /// error it is not.
    fn checkpoint_session_clock(
        &mut self,
        _expected: Option<SessionClockAnchor>,
        _reading: SessionClockReading,
    ) -> Result<SessionClockAnchor, ReadError> {
        Err(ReadError::Unavailable)
    }

    /// Confirm an origin's contiguous consumed prefix and sweep at most limit
    /// physical receipt/fence rows atomically. No receipt is created. A retry
    /// reports absolute durable knowledge, never a second credit grant.
    fn collect_receipts(
        &mut self,
        _collection: ReceiptCollection,
    ) -> Result<ReceiptCollectionReply, ReadError> {
        Err(ReadError::Unavailable)
    }

    /// Read one compact durable origin guard, including after a lost reply.
    fn receipt_frontier(
        &self,
        _origin: ReceiptOrigin,
    ) -> Result<Option<ReceiptClosure>, ReadError> {
        Err(ReadError::Unavailable)
    }

    /// Sweep old epochs only after durable startup closed their authority.
    /// Each call bounds rows and allocates no operation identity or receipt.
    fn collect_closed_receipts(
        &mut self,
        _collection: ClosedReceiptCollection,
    ) -> Result<ClosedReceiptReply, ReadError> {
        Err(ReadError::Unavailable)
    }

    /// The incarnation of the data set and the last epoch opened in it:
    /// what start-up reads before it opens anything.
    fn ledger(&self) -> Result<EpochLedger, ReadError>;

    /// The limits the data set was created with. They bound its reads.
    fn limits(&self) -> Result<Limits, ReadError>;

    /// Opens the epoch after the one the command expects and closes
    /// every older one, atomically, or changes nothing. The command
    /// that opened the last epoch, presented again, gets the same
    /// commit; see `EpochLedger::open` for every other case.
    fn open_epoch(&mut self, command: &OpenEpoch) -> Result<OpeningOutcome, ReadError>;

    /// Applies a frozen command.
    fn apply(&mut self, command: &Command) -> Applied;

    /// What is established about `operation`, read and nothing written:
    /// `None` when it is absent from a space that can still execute, the
    /// case in which `resolve_and_fence` would write a fence.
    fn established(&self, operation: OperationId) -> Result<Option<StoreOutcome>, ReadError>;

    /// Reports what is established about `operation`. When it is absent
    /// from a space that can still execute, a durable fence is
    /// established before a certain rejection is announced; when the
    /// fence cannot be established the outcome stays unknown.
    fn resolve_and_fence(&mut self, operation: OperationId) -> Resolved;

    /// Applies an administration command.
    fn admin(&mut self, command: AdminCommand) -> Result<AdminDone, AdminRefused>;

    /// Reads one bounded page of the recovery inventory, from durable
    /// state only: the first page of a new read without a cursor, the next
    /// one of the current read with its cursor (`RecoveryCursor`).
    fn recover(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage, RecoveryRefused> {
        self.recover_with_budget(cursor, limit, ReadBudget::PAGE)
    }

    fn recover_with_budget(
        &self,
        cursor: Option<RecoveryCursor>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<RecoveryPage, RecoveryRefused>;

    /// Read only QoS 1 obligations for a target, in DeliveryId order. This is
    /// a live key cursor, not a claim or a proof of global absence. Each page
    /// is coherent and copied only within its field/aggregate byte budgets.
    fn read_work(
        &self,
        session: SessionId,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<WorkPage, ReadError> {
        self.read_work_with_budget(session, after, limit, ReadBudget::PAGE)
    }

    fn read_work_with_budget(
        &self,
        _session: SessionId,
        _after: Option<DeliveryId>,
        _limit: usize,
        _budget: ReadBudget,
    ) -> Result<WorkPage, ReadError> {
        Err(ReadError::Unavailable)
    }

    /// Bounded pending Will inventory. No notification is required for discovery.
    fn read_wills(
        &self,
        after: Option<OperationId>,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        let _ = (after, limit, budget);
        Err(ReadError::Unavailable)
    }

    /// Install the access policy the store consults on the writer thread
    /// (the retained replay). Called only by the writer's swap entry point.
    /// Required, like the two below: a wrapper that forgot to forward it
    /// would otherwise compile and do nothing.
    fn set_access_policy(&mut self, policy: SharedAccess);

    /// A purge under the policy last installed begins, before its first
    /// page runs. From here until a page of `purge_unreadable` answers
    /// that none follow, a claim or a consumption of a copy its target may
    /// no longer read under that policy is refused as fenced: a page the
    /// store defers or fails leaves the fence up. Required, like the one
    /// above.
    fn begin_policy_purge(&mut self);

    /// One page of the purge of a policy reconcile, after `after` in key
    /// order, at most `limit` (1..=POLICY_PURGE_PAGE_ROWS) deliveries visited.
    /// Receiptless and idempotent; no time guard. `ReadError::Unavailable`
    /// says that nothing was written, for a cause that can pass by itself: the
    /// same page is sent again. After any other error it is not.
    fn purge_unreadable(
        &mut self,
        policy: &dyn AccessCheck,
        scope: &PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<PolicyPurgePage, ReadError>;

    /// Per target, the durable QoS 1/2 obligations and their payload bytes
    /// (one grouped read), ordered by target. Targets with none are absent.
    /// At most one entry per stored session.
    fn queued_counts(&self) -> Result<Vec<QueuedCount>, ReadError>;

    /// The whole durable state: every state the limits admit is read.
    fn snapshot(&self) -> Result<DurableState, ReadError> {
        self.snapshot_with_budget(ReadBudget::complete(self.limits()?))
    }

    fn snapshot_with_budget(&self, budget: ReadBudget) -> Result<DurableState, ReadError>;
}

/// Whether the durable medium accepts writes. Controlled by the bench:
/// it is an availability, not a decision of the store (DEM-013).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Durability {
    Available,
    /// Every commit fails. Reads still work.
    Failing,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Limits {
        Limits {
            payload_bytes: PayloadBytes::new(256 * 1024 * 1024),
            references: References::new(65_536),
            exchange_slots: ExchangeSlots::new(32_768),
            receipt_slots: ReceiptSlots::new(65_536),
            max_targets_per_admission: 1024,
            max_topic_bytes: 1024,
            max_payload_bytes: 1024 * 1024,
            max_sessions: 4096,
            max_route_targets: 1024,
        }
    }

    /// The bounds of a data set follow from its limits, each kind of row on
    /// its own: the store that is full of deliveries, of receipts and of
    /// routes at once is within them.
    #[test]
    fn the_rows_of_a_data_set_are_bounded_by_its_limits() {
        let bound = InventoryRows::admitted_by(limits());
        assert_eq!(bound.obligations, 65_536);
        assert_eq!(bound.receipts, 65_536);
        assert_eq!((bound.inbound, bound.claims), (32_768, 32_768));
        assert_eq!(bound.facts(), 184_387);
        // The two kinds of row a limit is shared by, each at its count, and
        // the limit shared between them.
        let deliveries = InventoryRows {
            inbound: 0,
            retained: 0,
            ..bound
        };
        assert!(deliveries.within(limits()));
        let shared = InventoryRows {
            inbound: 1,
            claims: bound.claims - 1,
            retained: bound.retained,
            obligations: bound.obligations - bound.retained,
            ..bound
        };
        assert!(shared.within(limits()));
        for over in [
            InventoryRows {
                routes: bound.routes + 1,
                ..deliveries
            },
            InventoryRows {
                sessions: bound.sessions + 1,
                ..deliveries
            },
            InventoryRows {
                inbound: 1,
                ..deliveries
            },
            InventoryRows {
                claims: 0,
                inbound: bound.inbound + 1,
                ..deliveries
            },
            InventoryRows {
                obligations: bound.obligations + 1,
                ..deliveries
            },
            InventoryRows {
                retained: 1,
                ..deliveries
            },
            InventoryRows {
                obligations: 0,
                retained: bound.retained + 1,
                ..deliveries
            },
            InventoryRows {
                receipts: bound.receipts + 1,
                ..deliveries
            },
            InventoryRows {
                receipt_origins: bound.receipt_origins + 1,
                ..deliveries
            },
            InventoryRows {
                claims: bound.claims + 1,
                ..deliveries
            },
        ] {
            assert!(!over.within(limits()), "{over:?}");
        }
    }

    /// A read of the whole state has room for the payload account, and for
    /// the Wills, which are not charged to it, beside every row; and for the
    /// longest value of a row.
    #[test]
    fn a_complete_read_has_room_for_every_admitted_state() {
        let limits = limits();
        let bound = InventoryRows::admitted_by(limits);
        let budget = ReadBudget::complete(limits);
        let rows = bound.sessions
            + bound.routes
            + bound.receipts
            + bound.receipt_origins
            + bound.publications()
            + 2 * bound.obligations
            + bound.claims
            + bound.inbound;
        assert!(budget.max_rows > rows);
        let payloads = usize::try_from(limits.payload_bytes.get()).unwrap();
        let wills = usize::try_from(mqttiumd_contract::will::MAX_WILL_BYTES).unwrap();
        assert!(budget.max_bytes > payloads + wills + rows * 512);
        assert!(budget.max_field_bytes >= limits.max_payload_bytes);
        // The receipts count for the recipes these limits admit: gigabytes
        // at most, not a payload each.
        let recipe = mqttiumd_contract::command::Recipe::max_canonical_len(1024, 1024);
        assert!(recipe < 64 * 1024, "{recipe}");
        assert!(budget.max_bytes < payloads + wills + bound.receipts * 2 * recipe);
        let unbounded = Limits {
            payload_bytes: PayloadBytes::new(u64::MAX),
            references: References::new(u64::MAX),
            exchange_slots: ExchangeSlots::new(u64::MAX),
            receipt_slots: ReceiptSlots::new(u64::MAX),
            max_payload_bytes: usize::MAX,
            max_topic_bytes: usize::MAX,
            max_sessions: usize::MAX,
            ..limits
        };
        assert_eq!(InventoryRows::admitted_by(unbounded).facts(), usize::MAX);
        assert_eq!(ReadBudget::complete(unbounded).max_bytes, usize::MAX);
    }

    #[test]
    fn an_undecided_answer_and_only_it_names_a_cause() {
        let unknown = Applied::unknown(UnknownCause::Commit);
        assert_eq!(
            unknown.reply(),
            StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
        );
        assert!(!unknown.committed_now() && !unknown.wrote());
        assert_eq!(unknown.unknown_cause(), Some(UnknownCause::Commit));
        assert_ne!(unknown, Applied::unknown(UnknownCause::FailingMedium));
        for decided in [
            Applied::rejection_recorded(RejectReason::Fenced),
            Applied::settled(Settled::Rejected(RejectReason::Fenced)),
            Applied::settled(Settled::Retired),
            Applied::violation(StoreViolation::RecipeMismatch),
        ] {
            assert_eq!(decided.unknown_cause(), None, "{decided:?}");
            assert_ne!(
                decided.reply(),
                StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
            );
        }
        assert!(Applied::rejection_recorded(RejectReason::Fenced).wrote());
        assert!(!Applied::settled(Settled::Retired).wrote());
    }

    /// The cause lives in the padding the answer already had.
    #[test]
    fn the_cause_adds_no_byte_to_an_answer() {
        assert_eq!(
            std::mem::size_of::<Applied>(),
            std::mem::size_of::<(StoreReply, bool, bool)>()
        );
        assert!(std::mem::size_of::<Applied>() <= 96);
    }

    #[test]
    fn every_cause_has_a_distinct_code() {
        let causes = [
            UnknownCause::FailingMedium,
            UnknownCause::Begin,
            UnknownCause::Read(ReadError::InvalidData),
            UnknownCause::Read(ReadError::LimitExceeded),
            UnknownCause::Read(ReadError::Unavailable),
            UnknownCause::Read(ReadError::Io),
            UnknownCause::Read(ReadError::AllocationFailed),
            UnknownCause::NoReceiptRoom,
            UnknownCause::RevisionExhausted,
            UnknownCause::Commit,
            UnknownCause::TransactionLost,
            UnknownCause::Stalled,
        ];
        let codes: BTreeSet<&str> = causes.iter().map(|cause| cause.code()).collect();
        assert_eq!(codes.len(), causes.len());
    }

    /// Only a failure at or after the commit may have left the attempt
    /// durable; every cause found before a write says it did not.
    #[test]
    fn only_a_failed_commit_may_have_committed_the_attempt() {
        let committed: Vec<&str> = [
            UnknownCause::FailingMedium,
            UnknownCause::Begin,
            UnknownCause::Read(ReadError::InvalidData),
            UnknownCause::Read(ReadError::LimitExceeded),
            UnknownCause::Read(ReadError::Unavailable),
            UnknownCause::Read(ReadError::Io),
            UnknownCause::Read(ReadError::AllocationFailed),
            UnknownCause::NoReceiptRoom,
            UnknownCause::RevisionExhausted,
            UnknownCause::Commit,
            UnknownCause::TransactionLost,
            UnknownCause::Stalled,
        ]
        .into_iter()
        .filter(|cause| cause.attempt_may_have_committed())
        .map(UnknownCause::code)
        .collect();
        assert_eq!(committed, ["commit", "transaction_lost"]);
    }
}
