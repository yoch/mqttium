//! The interface of the store: `DurableStore`, the writer every store
//! realises, and the types it speaks in.
//!
//! Every method of `DurableStore` is one step in the single order of
//! authority (DEM-011). The deterministic store (`MemoryStore`, in
//! `mqttiumd-lab`) and the stores of the product (`mqttiumd-store-volatile`)
//! realise it, and pass the same contract tests
//! (`mqttiumd_lab::store::conformance`). It lives in a crate of its own so
//! that the bench can depend on both, and the stores on this interface alone.

#![forbid(unsafe_code)]

pub mod changes;
pub mod log_frame;
pub mod progress;

use std::collections::{BTreeMap, BTreeSet};

pub use mqttiumd_checksum::crc32c;
use mqttiumd_contract::access::{AccessCheck, SharedAccess};
use mqttiumd_contract::capacity::{
    BoundedVec, ExchangeSlots, PayloadBytes, ReceiptSlots, References, Resource,
};
use mqttiumd_contract::command::{Command, DeliveryCause, EpochLedger, OpenEpoch};
use mqttiumd_contract::effects::{InboundPhase, RecoveredFact};
use mqttiumd_contract::ids::{
    DeliveryId, ExchangeId, InboundPacketId, OperationId, OutboundPacketId, PayloadId,
    PublicationId, Revision, RunEpoch, SessionId,
};
use mqttiumd_contract::message_digest::MessageDigest;
pub use mqttiumd_contract::message_expiry::ExpiredDelivery;
use mqttiumd_contract::message_expiry::{MessageExpiry, MessageTime};
use mqttiumd_contract::outcome::{
    CommitFacts, OpeningOutcome, RejectReason, StoreOutcome, StoreReply, StoreViolation,
};
use mqttiumd_contract::packet::Qos;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::pubsub::{SubscriptionOptions, WorkCursor, WorkItem};
use mqttiumd_contract::receipts::{
    ClosedReceiptCollection, ClosedReceiptReply, RECEIPT_CONTROL_RESERVE, ReceiptClosure,
    ReceiptCollection, ReceiptCollectionReply, ReceiptOrigin,
};
use mqttiumd_contract::subscription_id::{ReceiverIds, SubscriptionId, SubscriptionIds};
use mqttiumd_contract::will::{WillIntent, WillSpec};

/// The longest ClientID. A session never holds a longer one, and a recovered
/// session fact is built within this budget.
pub const MAX_CLIENT_ID_BYTES: usize = mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES;

/// The rows of a data set, by the section of the recovery inventory they
/// fill: what a store holds, or the most its format allows (`FORMAT`).
///
/// A reader accepts what the format allows, whatever the limits of the run:
/// those say what is admitted next, not what is stored.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct InventoryRows {
    /// Route memberships: a filter counts once per target.
    pub routes: usize,
    pub sessions: usize,
    /// Retained replays with pages left to serve.
    pub replay_streams: usize,
    pub inbound: usize,
    pub obligations: usize,
    /// Receipts and fences together: each holds one receipt slot.
    pub receipts: usize,
    pub receipt_origins: usize,
    /// Claims of deliveries. They are no facts of their own: recovery hands
    /// each over with its delivery.
    pub claims: usize,
    /// Retained values, and those before them that a replay still owes, no
    /// facts either.
    pub retained: usize,
    /// Wills, read on their own (`DurableStore::read_wills`).
    pub wills: usize,
}

impl InventoryRows {
    /// The facts every inventory starts with: the open epoch, the limits and
    /// the route table.
    pub const FIXED_FACTS: usize = 3;

    /// The most rows of each kind in the format of a store. A file with more
    /// is refused before they are read into memory.
    pub const FORMAT: Self = Self {
        routes: 10_000_000,
        sessions: 1_000_000,
        replay_streams: 10_000_000,
        inbound: STORED_ROWS,
        obligations: STORED_ROWS,
        receipts: STORED_ROWS,
        receipt_origins: mqttiumd_contract::receipts::MAX_RECEIPT_ORIGINS,
        claims: STORED_ROWS,
        retained: STORED_ROWS,
        // A client has one at most.
        wills: 1_000_000,
    };

    /// Whether the format of a store allows these rows.
    #[must_use]
    pub const fn within_format(self) -> bool {
        let most = Self::FORMAT;
        self.routes <= most.routes
            && self.sessions <= most.sessions
            && self.replay_streams <= most.replay_streams
            && self.inbound <= most.inbound
            && self.obligations <= most.obligations
            && self.receipts <= most.receipts
            && self.receipt_origins <= most.receipt_origins
            && self.claims <= most.claims
            && self.retained <= most.retained
            && self.wills <= most.wills
    }

    /// The facts of an inventory of these rows, the fixed ones included.
    #[must_use]
    pub const fn facts(self) -> usize {
        Self::FIXED_FACTS
            .saturating_add(self.routes)
            .saturating_add(self.sessions)
            .saturating_add(self.replay_streams)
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

/// A page of a sweep visits at most four publications, and at most 4,096
/// deliveries of those that have expired.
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

/// How far a sweep of the expired messages has come. It visits the
/// publications in the order of their identity, and the deliveries of each in
/// the order of their index.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ExpiryCursor {
    /// After this publication and all its deliveries.
    AfterPublication(PublicationId),
    /// After this delivery of a publication that has more of them than the
    /// page could remove. Its retained value goes with its last delivery.
    WithinPublication(DeliveryId),
}

/// Absolute receiptless maintenance knowledge. A lost response can be retried
/// with the same observation and key cursor without granting credits twice.
#[derive(PartialEq, Eq, Debug)]
pub struct MessageExpirySweep {
    pub removed: BoundedVec<ExpiredDelivery>,
    pub retained_removed: u32,
    pub more: bool,
    pub next: Option<ExpiryCursor>,
}

impl Default for MessageExpirySweep {
    fn default() -> Self {
        Self {
            // This default is an empty result and allocates no backing storage.
            removed: BoundedVec::with_capacity(0).expect("zero capacity does not allocate"),
            retained_removed: 0,
            more: false,
            next: None,
        }
    }
}

impl MessageExpirySweep {
    /// The room for the copies of a page. A store asks for it at each message
    /// that has expired: a page without one allocates nothing.
    pub fn reserve(&mut self) -> Result<(), ReadError> {
        if self.removed.capacity() == 0 {
            self.removed = BoundedVec::with_capacity(MESSAGE_EXPIRY_SWEEP_DELIVERIES)
                .map_err(|_| ReadError::AllocationFailed)?;
        }
        Ok(())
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
/// read every state of its format.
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

    /// A read of the Wills that are due. The page ends before the one that
    /// would pass its bytes, and any Will fits alone.
    pub const WILLS: Self = Self {
        max_rows: mqttiumd_contract::will::MAX_WILLS_READ as usize,
        max_bytes: 256 * 1024,
        max_field_bytes: 64 * 1024,
    };

    /// A closure reads the receipts of one run, which its owner keeps within
    /// `RECEIPT_WINDOW_MOST`: a page is never above it. Keep a separate
    /// finite budget rather than widening every page reader.
    pub const COLLECTION: Self = Self {
        max_rows: mqttiumd_contract::receipts::MAX_COLLECTION_ROWS as usize,
        max_bytes: 32 * 1024 * 1024,
        max_field_bytes: 2 * 1024 * 1024,
    };

    /// The budget of a read of the whole state of a data set. Its rows are
    /// counted first (`InventoryRows::FORMAT`), and all it holds is in its
    /// files: only the longest value of a row has a bound of its own, the
    /// content of a message or the recipe of a command, a refused one
    /// included.
    #[must_use]
    pub fn complete() -> Self {
        let recipe = mqttiumd_contract::command::Recipe::max_canonical_len(
            STORED_TARGETS,
            STORED_TOPIC_BYTES,
        );
        Self {
            max_rows: usize::MAX,
            max_bytes: usize::MAX,
            max_field_bytes: recipe.max(STORED_PAYLOAD_BYTES),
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

// Each row of a page counts 128 bytes beside what it holds.
const _: () = assert!(
    128 + mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES
        + mqttiumd_contract::will::MAX_WILL_TOPIC_BYTES
        + mqttiumd_contract::will::MAX_WILL_PAYLOAD_BYTES
        <= ReadBudget::WILLS.max_bytes
);
const _: () = assert!(
    mqttiumd_contract::receipts::RECEIPT_WINDOW_MOST + 128 * ReadBudget::COLLECTION.max_rows
        <= ReadBudget::COLLECTION.max_bytes
);

/// The clocks of the machine, read together, in nanoseconds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SessionClockReading {
    /// Which monotonic clock `tick` is of: that of one start of one machine.
    pub domain: [u8; 32],
    pub tick: u64,
    /// The civil clock, since 1970; zero, never a time that is right, says
    /// that it is not known.
    pub civil: u64,
}

impl SessionClockReading {
    /// What the monotonic clock counted since `before`, if it is proven to be
    /// the same one.
    #[must_use]
    pub fn ticks_since(self, before: Self) -> Option<u64> {
        if self.domain != before.domain {
            return None;
        }
        self.tick.checked_sub(before.tick)
    }

    /// The time since `before`: by the monotonic clock if it is proven to be
    /// the same one, else by the civil clock, which counts only between two
    /// times that are known. `None`: nothing tells it.
    #[must_use]
    pub fn since(self, before: Self) -> Option<u64> {
        self.ticks_since(before).or_else(|| {
            (self.civil != 0 && before.civil != 0).then(|| self.civil.saturating_sub(before.civil))
        })
    }
}

/// The one durable anchor: the broker's time `logical` at `reading`.
/// Checkpoints overwrite it, never append history.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SessionClockAnchor {
    pub reading: SessionClockReading,
    pub logical: u64,
}

impl SessionClockAnchor {
    /// The one rule of the broker's time. It follows the monotonic clock as
    /// long as that clock is proven to be the same one. Across a break it
    /// advances by what the civil clock did, and never goes backwards; it
    /// stays where it was when that clock is not known at both ends: what it
    /// holds then ends late, never early.
    pub fn advance(
        previous: Option<Self>,
        reading: SessionClockReading,
    ) -> Result<Self, ReadError> {
        let logical = match previous {
            None => 0,
            Some(anchor) => anchor
                .logical
                .checked_add(reading.since(anchor.reading).unwrap_or(0))
                .ok_or(ReadError::InvalidData)?,
        };
        Ok(Self { reading, logical })
    }

    /// This anchor at the instant `logical` of the same run, or itself when it
    /// is not before it: a command that decides by an instant leaves the
    /// broker's time there. The clocks advanced as much, and a civil time
    /// that is not known stays so.
    pub fn at(self, logical: u64) -> Result<Self, ReadError> {
        let passed = logical.saturating_sub(self.logical);
        let later = |clock: u64| clock.checked_add(passed).ok_or(ReadError::InvalidData);
        Ok(Self {
            reading: SessionClockReading {
                tick: later(self.reading.tick)?,
                civil: match self.reading.civil {
                    0 => 0,
                    known => later(known)?,
                },
                ..self.reading
            },
            logical: later(self.logical)?,
        })
    }
}

/// What a stored message takes beside its content, its first recipient
/// included.
pub const MESSAGE_BYTES: u64 = 1_280;
/// What each recipient of a message after the first takes. Not less for one
/// that is away: what waits for it would find no room to be sent to it, and
/// only that sending makes room.
pub const RECIPIENT_BYTES: u64 = 960;
// The whole broker, `log` store, at the number of messages where it takes most,
// all sent, none acknowledged: 1,180 at 180,000 of 16 bytes, 62 more with 1 KiB;
// 960 a recipient at 174,080. The image of the log is not in them.

/// A limit of the stored messages, of which the Wills have a part.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Shares {
    pub whole: u64,
    /// The most the Wills may take, and what the messages may not, but those
    /// that Wills become.
    pub wills: u64,
}

impl Shares {
    /// Shared as this program does: an eighth for the Wills.
    #[must_use]
    pub const fn of(whole: u64) -> Self {
        Self {
            whole,
            wills: whole / 8,
        }
    }

    /// The most the messages may take: all that the Wills may not.
    #[inline]
    #[must_use]
    pub const fn messages(self) -> u64 {
        self.whole.saturating_sub(self.wills)
    }
}

/// The receipts and fences a store may hold.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReceiptLimit {
    pub slots: u64,
    /// Those that new work may not take, once the store collects receipts:
    /// they are for what continues or ends the work it has.
    pub control: u64,
}

impl ReceiptLimit {
    /// `slots`, of which this program keeps `RECEIPT_CONTROL_RESERVE`.
    #[must_use]
    pub const fn of(slots: u64) -> Self {
        Self {
            slots,
            control: RECEIPT_CONTROL_RESERVE,
        }
    }

    /// Whether a store that holds `held` has a receipt for new work.
    #[inline]
    #[must_use]
    pub const fn has_room_for_new_work(&self, held: ReceiptSlots) -> bool {
        held.get() < self.slots.saturating_sub(self.control)
    }
}

/// The memory of the stored messages, content and what surrounds it: how it
/// is shared, and what each message takes of it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Budget {
    /// `Accounts::stored_bytes` never goes above it.
    pub stored: u64,
    /// The most the retained messages may take.
    pub retained: u64,
    /// The most the Wills may take, and what the messages may not, but those
    /// that Wills become.
    pub wills: u64,
    /// What a message takes beside its content, its first recipient included.
    pub message: u64,
    /// What each recipient of a message after the first takes.
    pub recipient: u64,
}

impl Budget {
    /// `stored` bytes, shared and counted as this program does: half for the
    /// retained messages, an eighth for the Wills.
    #[must_use]
    pub const fn of(stored: u64) -> Self {
        Self {
            stored,
            retained: stored / 2,
            wills: Shares::of(stored).wills,
            message: MESSAGE_BYTES,
            recipient: RECIPIENT_BYTES,
        }
    }

    #[inline]
    const fn shares(&self) -> Shares {
        Shares {
            whole: self.stored,
            wills: self.wills,
        }
    }

    /// The most the messages may take, the retained ones among them.
    #[must_use]
    pub const fn messages(&self) -> u64 {
        self.shares().messages()
    }

    /// What `messages` of `content` bytes in all take, each for one recipient.
    #[inline]
    const fn taken_by(&self, messages: u64, content: u64) -> u64 {
        content.saturating_add(messages.saturating_mul(self.message))
    }
}

/// The limits of a data set, and how they are shared: all that a program
/// chooses of what decides whether a store takes a command. The store records
/// those it was last under. A log is replayed under them, and a run compares
/// what the store holds with its own ([`RunLimits::admit`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Limits {
    pub budget: Budget,
    /// The recipients of the stored messages, a retained value counting for
    /// one, and a Will too.
    pub references: Shares,
    pub exchange_slots: ExchangeSlots,
    pub receipt_slots: ReceiptLimit,
    pub max_targets_per_admission: usize,
    pub max_topic_bytes: usize,
    pub max_payload_bytes: usize,
    /// Active sessions at a time. Terminal ones are not counted: their
    /// identity is never used again, and they hold nothing.
    pub max_sessions: usize,
    /// The subscriptions of every session, and of one.
    pub max_subscriptions: usize,
    pub max_subscriptions_per_session: usize,
    /// The subscribers of one filter.
    pub max_route_targets: usize,
    pub max_retained_topics: usize,
    pub max_wills: usize,
}

/// What the messages and the Wills take of a limit they share.
#[derive(Clone, Copy)]
struct Shared {
    messages: u64,
    wills: u64,
}

impl Shared {
    const fn whole(self) -> u64 {
        self.messages.saturating_add(self.wills)
    }

    /// Whether `limit` refuses an operation that leaves this of what was held
    /// `before` (`exceeds`). The messages stay out of the part of the Wills,
    /// and these within it. The message a Will becomes goes with its Will to
    /// where that one had its place, and is compared with the whole alone:
    /// it never waits for the room that only its own client can make. No
    /// operation that raises the whole leaves it above the limit.
    #[inline]
    const fn over(self, limit: Shares, before: Self) -> bool {
        // No other message comes with the end of a Will: a command publishes
        // it, and adds that message alone, or drops it, and adds none.
        let ends_a_will = self.wills < before.wills;
        exceeds(limit.whole, before.whole(), self.whole())
            || exceeds(limit.wills, before.wills, self.wills)
            || (!ends_a_will && exceeds(limit.messages(), before.messages, self.messages))
    }
}

/// The limits a run opens its store under.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RunLimits {
    pub limits: Limits,
    /// The budget is a part of what the machine has, not an amount
    /// someone wrote. It may be lower than at the last start with nothing
    /// changed by anyone, so it refuses no store: one that holds more opens,
    /// and only goes down (`exceeds`).
    pub calculated: bool,
    /// The same of the number of messages, those of the Wills, of the
    /// retained messages and of the exchanges included: it is what the memory
    /// has room for.
    pub calculated_count: bool,
    /// The size of the log at which a store that has one begins a checkpoint;
    /// `None`: that of the store.
    pub log_checkpoint_bytes: Option<u64>,
}

/// Amounts someone wrote.
impl From<Limits> for RunLimits {
    fn from(limits: Limits) -> Self {
        Self {
            limits,
            calculated: false,
            calculated_count: false,
            log_checkpoint_bytes: None,
        }
    }
}

impl RunLimits {
    /// Whether a store that holds `held`, last under the limits `last`, opens
    /// under these; if not, the first one it is over. A limit is compared when
    /// it is lower than the last one, and the shares of the budget when its
    /// size is. With the same or a higher one the store opens also when it
    /// holds more, as a page of a replay may leave it, a calculated budget, or
    /// a program that counted less for each message: it only goes down
    /// (`exceeds`). The bounds of one message are not compared: they are those
    /// of the next ones.
    pub fn admit(&self, last: &Limits, held: &Held) -> Result<(), OverLimit> {
        let Self {
            limits,
            calculated,
            calculated_count,
            log_checkpoint_bytes: _,
        } = self;
        let accounts = &held.accounts;
        for (limit, held, allowed, last) in [
            (
                "max_sessions",
                held.sessions,
                limits.max_sessions as u64,
                last.max_sessions as u64,
            ),
            (
                "max_subscriptions",
                held.subscriptions,
                limits.max_subscriptions as u64,
                last.max_subscriptions as u64,
            ),
            (
                "max_subscriptions_per_session",
                held.session_subscriptions,
                limits.max_subscriptions_per_session as u64,
                last.max_subscriptions_per_session as u64,
            ),
            (
                "max_route_targets",
                held.route_targets,
                limits.max_route_targets as u64,
                last.max_route_targets as u64,
            ),
            (
                "max_retained_topics",
                accounts.retained,
                limits.max_retained_topics as u64,
                last.max_retained_topics as u64,
            ),
            (
                "max_wills",
                accounts.wills,
                limits.max_wills as u64,
                last.max_wills as u64,
            ),
            (
                "references",
                accounts.recipients().whole(),
                limits.references.whole,
                last.references.whole,
            ),
            (
                "exchange_slots",
                accounts.exchange_slots.get(),
                limits.exchange_slots.get(),
                last.exchange_slots.get(),
            ),
            (
                "receipt_slots",
                accounts.receipt_slots.get(),
                limits.receipt_slots.slots,
                last.receipt_slots.slots,
            ),
        ] {
            // Each stored message may have an exchange.
            let counts_messages = matches!(
                limit,
                "references" | "max_wills" | "max_retained_topics" | "exchange_slots"
            );
            if allowed < last && held > allowed && !(counts_messages && *calculated_count) {
                return Err(OverLimit {
                    limit,
                    held,
                    allowed,
                });
            }
        }
        if *calculated || limits.budget.stored >= last.budget.stored {
            return Ok(());
        }
        let over = accounts.over_budget(&limits.budget).next();
        over.map_or(Ok(()), Err)
    }
}

/// The most deliveries, exchanges, receipts or retained values in the format
/// of a store.
const STORED_ROWS: usize = 100_000_000;
/// What one stored message may have in the format of a store: the receivers
/// of its admission, its topic, its content. What is stored is read within
/// these, whatever the bounds of the run, which are those of the next messages.
pub const STORED_TARGETS: usize = 1_000_000;
pub const STORED_TOPIC_BYTES: usize = u16::MAX as usize;
pub const STORED_PAYLOAD_BYTES: usize = 32 * 1024 * 1024;

/// What a store holds of everything a limit bounds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Held {
    pub sessions: u64,
    pub subscriptions: u64,
    /// The subscriptions of the session that has the most.
    pub session_subscriptions: u64,
    /// The subscribers of the filter that has the most.
    pub route_targets: u64,
    pub accounts: Accounts,
}

impl Held {
    /// What `state` holds.
    #[must_use]
    pub fn of<P>(state: &DurableState<P>) -> Self {
        let mut subscriptions = BTreeMap::<SessionId, u64>::new();
        for target in state.routes.values().flatten() {
            *subscriptions.entry(target.session).or_default() += 1;
        }
        Self {
            sessions: state.sessions.len() as u64,
            subscriptions: subscriptions.values().sum(),
            session_subscriptions: subscriptions.into_values().max().unwrap_or(0),
            route_targets: state.routes.values().map(Vec::len).max().unwrap_or(0) as u64,
            accounts: state.accounts,
        }
    }
}

/// A limit that is lower than what a store holds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct OverLimit {
    pub limit: &'static str,
    pub held: u64,
    pub allowed: u64,
}

/// What a publication holds beside its payload: its topic and its encoded
/// properties.
#[inline]
#[must_use]
pub fn publication_bytes(topic: &[u8], properties: Option<&PublishProperties>) -> u64 {
    (topic.len() + properties.map_or(0, PublishProperties::canonical_len)) as u64
}

/// What the Subscription Identifiers of one copy hold, until it ends: their
/// `length` bytes, and 64 for the row that has them.
#[inline]
#[must_use]
pub const fn identifiers_bytes(length: usize) -> u64 {
    64 + length as u64
}

/// What those of all the copies of a message hold (`identifiers_bytes`).
#[inline]
#[must_use]
pub fn all_identifiers_bytes(ids: Option<&ReceiverIds<u32>>) -> u64 {
    let lengths = ids.into_iter().flat_map(ReceiverIds::lengths);
    lengths.map(identifiers_bytes).sum()
}

/// What a Will and a retained message keep of the client they come from: its
/// ClientID and its user.
#[must_use]
pub fn client_bytes(client_id: &[u8], owner: Option<&[u8]>) -> u64 {
    (client_id.len() + owner.map_or(0, <[u8]>::len)) as u64
}

/// The content of a Will: its payload, its topic, the properties of its message,
/// and what it keeps of its client. A retained message without receivers has the same.
#[must_use]
pub fn will_content(spec: &WillSpec, client_id: &SharedBytes, owner: Option<&SharedBytes>) -> u64 {
    (spec.payload.len() + spec.topic.len() + spec.properties.message_len()) as u64
        + client_bytes(client_id.as_slice(), owner.map(SharedBytes::as_slice))
}

/// The one rule of all limits: one refuses an operation when the total it
/// bounds is above it after the operation, and the operation raised it. A
/// store that holds more than a limit goes on with all that ends a message,
/// and takes nothing more until there is room.
#[inline]
#[must_use]
pub const fn exceeds(limit: u64, before: u64, after: u64) -> bool {
    after > limit && after > before
}

/// The receipts of the openings that may install a Will. Each holds the Will
/// it installed, so they are bounded apart from the other receipts, by number
/// and by the bytes of their recipes. The owner keeps those of its run lower,
/// and a start sweeps what earlier runs left when it takes more than
/// [`LEFT_BYTES`](Self::LEFT_BYTES): no open meets this bound. Every store
/// admits one with [`has_room`](Self::has_room) and reads its own back with
/// [`within`](Self::within): what one admits, none refuses to read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct OpenReceipts {
    pub rows: usize,
    pub bytes: u64,
}

impl OpenReceipts {
    pub const MAX_ROWS: usize = 8_192;
    pub const MAX_BYTES: u64 = 16 * 1024 * 1024;
    /// The most that earlier runs may leave beside the receipts of a run.
    pub const LEFT_BYTES: u64 =
        Self::MAX_BYTES - mqttiumd_contract::receipts::RECEIPT_OPEN_MOST as u64;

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
    /// The stored messages, and the bytes of their payloads. A message is
    /// stored once, however many recipients it has, while one of them or
    /// the retained value of its topic holds it.
    pub payloads: u64,
    pub payload_bytes: PayloadBytes,
    /// What the messages hold beside their payloads: the topics and the
    /// encoded properties of the publications kept (`publication_bytes`), and
    /// what each retained message keeps of its client (`client_bytes`). A
    /// retained message sent again to a new subscriber has a publication of
    /// its own, on the payload it shares.
    /// With them, how far each replay has come
    /// (`ReplayStreamRecord::own_bytes`), and the Subscription Identifiers of
    /// the copies (`identifiers_bytes`).
    pub publication_bytes: u64,
    /// Those who hold them: one for each recipient and for a retained value.
    pub references: References,
    /// The Wills, armed or waiting to be published, and the bytes of their
    /// contents (`will_content`).
    pub wills: u64,
    pub will_bytes: u64,
    /// The retained messages, counted above with the others, and the bytes of
    /// their contents: payload, topic, properties and `client_bytes`.
    pub retained: u64,
    pub retained_bytes: u64,
    /// The values that retained messages no longer have and that a replay
    /// still owes, and the bytes of their contents. Nothing above counts them,
    /// and no message is refused for them (`too_many_kept`).
    pub kept: u64,
    pub kept_bytes: u64,
    pub exchange_slots: ExchangeSlots,
    pub receipt_slots: ReceiptSlots,
}

impl Accounts {
    pub const NONE: Self = Self {
        payloads: 0,
        payload_bytes: PayloadBytes::ZERO,
        publication_bytes: 0,
        references: References::ZERO,
        wills: 0,
        will_bytes: 0,
        retained: 0,
        retained_bytes: 0,
        kept: 0,
        kept_bytes: 0,
        exchange_slots: ExchangeSlots::ZERO,
        receipt_slots: ReceiptSlots::ZERO,
    };

    /// What one receipt or one fence holds.
    pub const RECEIPT: Self = Self {
        receipt_slots: ReceiptSlots::new(1),
        ..Self::NONE
    };

    /// The payload of `length` bytes of one message that `references` hold.
    /// One that nobody holds is not stored, and takes nothing.
    #[inline]
    #[must_use]
    pub const fn message(length: PayloadBytes, references: References) -> Self {
        if references.get() == 0 {
            return Self::NONE;
        }
        Self {
            payloads: 1,
            payload_bytes: length,
            references,
            ..Self::NONE
        }
    }

    /// The Will of a session, whose content takes `content` bytes.
    #[must_use]
    pub const fn will(content: u64) -> Self {
        Self {
            wills: 1,
            will_bytes: content,
            ..Self::NONE
        }
    }

    /// One message that becomes the retained value of its topic, whose
    /// payload, topic and properties take `message` bytes, and that keeps
    /// `client` bytes (`client_bytes`). The message itself is charged apart.
    #[must_use]
    pub const fn retained(message: u64, client: u64) -> Self {
        Self {
            retained: 1,
            retained_bytes: message + client,
            publication_bytes: client,
            ..Self::NONE
        }
    }

    /// Whether the values kept for the replays take more than an eighth of what
    /// the stored messages may: the oldest ones then leave.
    #[must_use]
    pub const fn too_many_kept(&self, limits: &Limits) -> bool {
        let budget = &limits.budget;
        self.kept > limits.references.whole / 8
            || budget.taken_by(self.kept, self.kept_bytes) > budget.stored / 8
    }

    /// The memory the stored messages take of `budget`, Wills included.
    #[inline]
    #[must_use]
    pub const fn stored_bytes(&self, budget: &Budget) -> u64 {
        self.bytes(budget).whole()
    }

    #[inline]
    const fn bytes(&self, budget: &Budget) -> Shared {
        Shared {
            messages: self.message_share(budget),
            wills: self.will_share(budget),
        }
    }

    /// The stored messages, one for each receiver, the Wills and the retained
    /// ones: what `Limits::references` bounds.
    #[must_use]
    pub const fn stored_messages(&self) -> u64 {
        self.recipients().whole()
    }

    #[inline]
    const fn recipients(&self) -> Shared {
        Shared {
            messages: self.references.get(),
            wills: self.wills,
        }
    }

    /// What the messages take of it: for each one its payload, its topic, its
    /// properties and the client a retained one keeps, `Budget::message`, and
    /// `Budget::recipient` for each one that holds it after the first.
    #[inline]
    #[must_use]
    pub const fn message_share(&self, budget: &Budget) -> u64 {
        let content = self
            .payload_bytes
            .get()
            .saturating_add(self.publication_bytes);
        let further = self.references.get().saturating_sub(self.payloads);
        budget
            .taken_by(self.payloads, content)
            .saturating_add(further.saturating_mul(budget.recipient))
    }

    /// What the Wills take of it: each what a message for one recipient does.
    #[inline]
    #[must_use]
    pub const fn will_share(&self, budget: &Budget) -> u64 {
        budget.taken_by(self.wills, self.will_bytes)
    }

    /// What the retained messages take of what the messages do: each what a
    /// message for one recipient does.
    #[inline]
    #[must_use]
    pub const fn retained_share(&self, budget: &Budget) -> u64 {
        budget.taken_by(self.retained, self.retained_bytes)
    }

    /// These accounts with `more`, whatever the limits, or the first resource
    /// whose count has no room for it.
    #[inline]
    pub fn with(self, more: Self) -> Result<Self, Resource> {
        let sum = |held: u64, more: u64, short| held.checked_add(more).ok_or(short);
        let bytes = Resource::PayloadBytes;
        Ok(Self {
            payloads: sum(self.payloads, more.payloads, bytes)?,
            payload_bytes: self
                .payload_bytes
                .checked_add(more.payload_bytes)
                .ok_or(bytes)?,
            publication_bytes: sum(self.publication_bytes, more.publication_bytes, bytes)?,
            references: self
                .references
                .checked_add(more.references)
                .ok_or(Resource::References)?,
            wills: sum(self.wills, more.wills, bytes)?,
            will_bytes: sum(self.will_bytes, more.will_bytes, bytes)?,
            retained: sum(self.retained, more.retained, bytes)?,
            retained_bytes: sum(self.retained_bytes, more.retained_bytes, bytes)?,
            kept: sum(self.kept, more.kept, bytes)?,
            kept_bytes: sum(self.kept_bytes, more.kept_bytes, bytes)?,
            exchange_slots: self
                .exchange_slots
                .checked_add(more.exchange_slots)
                .ok_or(Resource::ExchangeSlots)?,
            receipt_slots: self
                .receipt_slots
                .checked_add(more.receipt_slots)
                .ok_or(Resource::ReceiptSlots)?,
        })
    }

    /// These accounts with `more`, or the first resource without room for it
    /// under `limits` (`exceeds`). They are what the operation that charges
    /// left of `before`. Every store charges with this. The number of the
    /// Wills is short as their memory is, and that of the retained messages as
    /// the references are.
    #[inline]
    pub fn charged(self, more: Self, before: &Self, limits: &Limits) -> Result<Self, Resource> {
        let charged = self.with(more)?;
        let budget = &limits.budget;
        if charged
            .bytes(budget)
            .over(budget.shares(), before.bytes(budget))
            || exceeds(
                budget.retained,
                before.retained_share(budget),
                charged.retained_share(budget),
            )
            || exceeds(limits.max_wills as u64, before.wills, charged.wills)
        {
            Err(Resource::PayloadBytes)
        } else if charged
            .recipients()
            .over(limits.references, before.recipients())
            || exceeds(
                limits.max_retained_topics as u64,
                before.retained,
                charged.retained,
            )
        {
            Err(Resource::References)
        } else if exceeds(
            limits.exchange_slots.get(),
            before.exchange_slots.get(),
            charged.exchange_slots.get(),
        ) {
            Err(Resource::ExchangeSlots)
        } else if exceeds(
            limits.receipt_slots.slots,
            before.receipt_slots.get(),
            charged.receipt_slots.get(),
        ) {
            Err(Resource::ReceiptSlots)
        } else {
            Ok(charged)
        }
    }

    /// These accounts without `less`; `None` when they do not hold it.
    #[inline]
    #[must_use]
    pub fn released(self, less: Self) -> Option<Self> {
        Some(Self {
            payloads: self.payloads.checked_sub(less.payloads)?,
            payload_bytes: self.payload_bytes.checked_sub(less.payload_bytes)?,
            publication_bytes: self.publication_bytes.checked_sub(less.publication_bytes)?,
            references: self.references.checked_sub(less.references)?,
            wills: self.wills.checked_sub(less.wills)?,
            will_bytes: self.will_bytes.checked_sub(less.will_bytes)?,
            retained: self.retained.checked_sub(less.retained)?,
            retained_bytes: self.retained_bytes.checked_sub(less.retained_bytes)?,
            kept: self.kept.checked_sub(less.kept)?,
            kept_bytes: self.kept_bytes.checked_sub(less.kept_bytes)?,
            exchange_slots: self.exchange_slots.checked_sub(less.exchange_slots)?,
            receipt_slots: self.receipt_slots.checked_sub(less.receipt_slots)?,
        })
    }

    /// What this is over of `budget` and its shares. The share of the messages
    /// is not compared: those of Wills may stand above it.
    pub fn over_budget(&self, budget: &Budget) -> impl Iterator<Item = OverLimit> {
        [
            ("stored_bytes", self.stored_bytes(budget), budget.stored),
            (
                "retained_bytes",
                self.retained_share(budget),
                budget.retained,
            ),
            ("will_bytes", self.will_share(budget), budget.wills),
        ]
        .into_iter()
        .filter(|(_, held, allowed)| held > allowed)
        .map(|(limit, held, allowed)| OverLimit {
            limit,
            held,
            allowed,
        })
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
    pub options: SubscriptionOptions,
    pub identifier: Option<SubscriptionId>,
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
    /// What `FrozenRecipe::receipt` gives, compared byte for byte when the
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
    pub properties: Option<std::sync::Arc<PublishProperties>>,
    pub payload: PayloadId,
}

impl PublicationRecord {
    /// What it holds beside its payload (`publication_bytes`).
    #[must_use]
    pub fn own_bytes(&self) -> u64 {
        publication_bytes(&self.topic, self.properties.as_deref())
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PayloadRecord {
    /// Shared with the store that holds the payload in memory.
    pub bytes: SharedBytes,
    /// Live obligations plus the current retained entry. Never zero: a
    /// payload with no responsibility is not kept, and its bytes are
    /// not charged.
    pub references: u64,
    /// The CRC-32C that `bytes` had when they were stored. Whoever writes them
    /// in a file, or reads them there, holds them against it.
    pub check: u32,
}

impl PayloadRecord {
    /// That of `bytes` as they are.
    #[must_use]
    pub fn new(bytes: SharedBytes, references: u64) -> Self {
        let check = crc32c(bytes.as_slice());
        Self {
            bytes,
            references,
            check,
        }
    }

    /// Whether the bytes are those that were stored.
    #[must_use]
    pub fn is_whole(&self) -> bool {
        crc32c(self.bytes.as_slice()) == self.check
    }
}

/// A payload without its bytes: what the start of a broker reads of each one,
/// since a store on disk may hold more than the memory does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PayloadSize {
    pub length: u64,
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
    /// The revision of its commit (`WorkCursor::order_rev`).
    pub order_rev: Revision,
}

impl ObligationRecord {
    /// The place of `delivery`, whose record it is, in the work of its target.
    #[must_use]
    pub const fn place(&self, delivery: DeliveryId) -> WorkCursor {
        WorkCursor {
            order_rev: self.order_rev,
            delivery,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct InboundRecord {
    pub exchange: ExchangeId,
    pub publication: PublicationId,
    pub phase: InboundPhase,
    pub digest: MessageDigest,
}

/// A durable outgoing intent. Its claim operation also guards slot reuse.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct OutboundRecord {
    pub target: SessionId,
    pub target_revision: Revision,
    pub packet_id: OutboundPacketId,
    pub claim: OperationId,
}

/// The bytes of a work page with one more row beside the `taken` ones: the
/// message, and 256 for its record. `Err`, with what the row needs, when the
/// page of `bytes` ends before it (`WorkPage::left_out`).
pub fn work_row(
    bytes: u64,
    taken: u64,
    topic: usize,
    payload: usize,
    properties: usize,
) -> Result<u64, u64> {
    let row = 256 + (topic + payload + properties) as u64;
    let total = taken + row;
    if total > bytes { Err(row) } else { Ok(total) }
}

/// One coherent live key page, in the order of `WorkCursor`, with the admitted
/// QoS preserved independently of later subscription changes. A new scan starts
/// at None.
#[derive(PartialEq, Eq, Debug)]
pub struct WorkPage {
    pub items: BoundedVec<WorkItem>,
    /// Where the next page starts; `None` when this page is the last, or
    /// when it is empty for want of bytes (`left_out`). The place of the row
    /// that the read names as its end, when the page has met it: it shows all
    /// that comes before, and that row is not in it.
    pub next: Option<WorkCursor>,
    /// The bytes that the row after the last one of the page needs, when
    /// the page ends there because they did not fit; 0 otherwise.
    pub left_out: u64,
    /// Up to where the session is served while a retained replay of it goes
    /// page by page: the least cut-off of those that are not finished. The
    /// page then holds no delivery of a later commit, and `next` leads to
    /// none. `None` when nothing is held back.
    pub frontier: Option<Revision>,
    /// The revision of the store that the page was read on. Every row
    /// committed at this revision or an earlier one was visible to the read.
    pub read_rev: Revision,
}

/// The Wills that are due, from the oldest. The page ends at the limit asked
/// for, or before the Will that would pass the bytes of the budget: `next`,
/// the last one of the page, then says that more are due.
#[derive(PartialEq, Eq, Debug)]
pub struct WillPage {
    pub items: BoundedVec<WillIntent>,
    pub next: Option<OperationId>,
    /// When the first of those that wait is due.
    pub next_due: Option<u64>,
}

/// The retained message of a topic.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RetainedRecord {
    pub publication: PublicationId,
    /// The revision at which the store kept it, `NO_ORDER_REV` in a store that
    /// does not record it. A replay passes over what is later than its cut-off.
    pub stored_rev: Revision,
    pub producer_client_id: Vec<u8>,
    /// The user of the session (or of the Will) that produced it; None is
    /// the shared anonymous principal.
    pub producer_owner: Option<Vec<u8>>,
}

impl RetainedRecord {
    /// What it adds to its message, whose payload, topic and properties take
    /// `message` bytes (`Accounts::retained`).
    #[must_use]
    pub fn accounts(&self, message: u64) -> Accounts {
        let client = client_bytes(&self.producer_client_id, self.producer_owner.as_deref());
        Accounts::retained(message, client)
    }

    /// What it takes once it is kept for a replay, whose payload, topic and
    /// properties take `message` bytes.
    #[must_use]
    pub fn kept_accounts(&self, message: u64) -> Accounts {
        let client = client_bytes(&self.producer_client_id, self.producer_owner.as_deref());
        Accounts {
            kept: 1,
            kept_bytes: message + client,
            ..Accounts::NONE
        }
    }
}

/// A value that the retained message of `topic` had, kept for the replays whose
/// cut-off is between the commit that stored it and the one that ended it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct KeptRecord {
    pub topic: SharedBytes,
    pub value: RetainedRecord,
}

/// A retained replay under way, and how far it has come.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ReplayStreamRecord {
    pub filter: SharedBytes,
    /// What its SUBSCRIBE was granted: a later one changes nothing of it.
    pub qos: Qos,
    pub options: SubscriptionOptions,
    pub identifier: Option<SubscriptionId>,
    /// The last place of the topic tree a page has visited; None before the
    /// first page.
    pub after_topic: Option<Vec<u8>>,
}

impl ReplayStreamRecord {
    /// What it takes of the memory of the stored messages: a topic may be
    /// long, and the message it was read from may be gone.
    #[must_use]
    pub fn own_bytes(&self) -> u64 {
        self.after_topic.as_ref().map_or(0, Vec::len) as u64
    }
}

/// The obligations towards one session, read at recovery: how many are at
/// QoS 1 or 2, for the per-session queue bound, and whether some are at
/// QoS 0, which a live message waits for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct QueuedCount {
    pub target: SessionId,
    pub messages: u64,
    /// Whether it has some at QoS 0.
    pub qos0: bool,
}

/// Everything that survives a crash. It is also the snapshot of a store:
/// two stores in the same durable state compare equal, and every
/// collection is ordered by its key.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DurableState<P = PayloadRecord> {
    /// Independent intentions; Pending entries outlive their source session.
    pub wills: BTreeMap<OperationId, WillIntent>,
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
    /// The retained replays with pages left to serve: by session, the revision
    /// of the SUBSCRIBE that opened it and its change of the subscriptions.
    pub replay_streams: BTreeMap<(SessionId, Revision, u8), ReplayStreamRecord>,
    /// Every receipt, admitted or rejected, holds one receipt slot.
    pub operations: BTreeMap<OperationId, OperationRecord>,
    /// Identities closed by `ResolveAndFence` before any command arrived.
    /// Each holds one receipt slot, like a receipt.
    pub fences: BTreeSet<OperationId>,
    /// Compact non-execution guards, distinct from physical retained rows.
    pub receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    pub retained: BTreeMap<Vec<u8>, RetainedRecord>,
    /// The values before them, by the revision that ended each.
    pub kept: BTreeMap<Revision, KeptRecord>,
    pub publications: BTreeMap<PublicationId, PublicationRecord>,
    pub payloads: BTreeMap<PayloadId, P>,
    pub obligations: BTreeMap<DeliveryId, ObligationRecord>,
    /// The Subscription Identifiers of the obligations that have some.
    pub identifiers: BTreeMap<DeliveryId, SubscriptionIds>,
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
    /// Visits the publications after `after`, at most `limit` of them, and
    /// removes the copies that have expired. A claim preserves its copy,
    /// which its client is sent again. `limit` is
    /// 1..=MESSAGE_EXPIRY_SWEEP_PUBLICATIONS.
    ///
    /// The copies of a message that has not expired are not read. Of those
    /// that have, a page visits MESSAGE_EXPIRY_SWEEP_DELIVERIES copies at
    /// most, claimed ones included. It stops there: within the message, whose
    /// retained value goes with its last copies, or after it when it has no
    /// other. `after` is a place, whether what stood there is still stored or
    /// not. The caller advances it only after receiving the absolute result;
    /// no historical cursor table is stored.
    ///
    /// `ReadError::Unavailable` says that nothing was written, for a cause that
    /// can pass by itself: the same page is sent again. After any other error
    /// it is not.
    fn expire_messages(
        &mut self,
        _now: MessageTime,
        _after: Option<ExpiryCursor>,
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
    /// one of the current read with its cursor (`RecoveryCursor`). The
    /// deliveries come in the order of their identities, each once.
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

    /// Read the obligations for a target, in the order of `WorkCursor`. This is
    /// a live key cursor, not a claim or a proof of global absence. Each page
    /// is coherent and copied only within its field/aggregate byte budgets.
    fn read_work(
        &self,
        session: SessionId,
        after: Option<WorkCursor>,
        limit: usize,
    ) -> Result<WorkPage, ReadError> {
        self.read_work_within(
            session,
            after,
            None,
            limit,
            ReadBudget::PAGE.max_bytes as u64,
        )
    }

    /// `read_work`, whose page ends before the row that would pass `bytes`
    /// (`WorkPage::left_out`), and before the row `until`, whatever the number
    /// of rows and of bytes it has by then.
    fn read_work_within(
        &self,
        _session: SessionId,
        _after: Option<WorkCursor>,
        _until: Option<DeliveryId>,
        _limit: usize,
        _bytes: u64,
    ) -> Result<WorkPage, ReadError> {
        Err(ReadError::Unavailable)
    }

    /// The Wills to publish at `now`, after `after`. No notification is required for
    /// discovery. `now` is no earlier than that of the read before it.
    fn read_wills(
        &mut self,
        after: Option<OperationId>,
        now: u64,
        limit: usize,
        budget: ReadBudget,
    ) -> Result<WillPage, ReadError> {
        let _ = (after, now, limit, budget);
        Err(ReadError::Unavailable)
    }

    /// The Will of `client`; `None` when it has none. It has one at most: its
    /// next connection takes it back, or waits until it is published.
    fn read_will_of(&self, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
        let _ = client;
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

    /// Per target, a summary of its obligations (one grouped read),
    /// ordered by target. Targets with none are absent.
    /// At most one entry per stored session.
    fn queued_counts(&self) -> Result<Vec<QueuedCount>, ReadError>;

    /// The whole durable state.
    fn snapshot(&self) -> Result<DurableState, ReadError> {
        self.snapshot_with_budget(ReadBudget::complete())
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

    const SECOND: u64 = 1_000_000_000;

    /// Civil time is given in seconds since 1970, the rest in nanoseconds.
    const fn anchor(domain: u8, tick: u64, civil: u64, logical: u64) -> SessionClockAnchor {
        SessionClockAnchor {
            reading: reading(domain, tick, civil),
            logical,
        }
    }

    const fn reading(domain: u8, tick: u64, civil: u64) -> SessionClockReading {
        SessionClockReading {
            domain: [domain; 32],
            tick,
            civil: civil * SECOND,
        }
    }

    #[test]
    fn the_brokers_time_follows_its_clock_and_counts_a_break_by_the_civil_one() {
        let start = SessionClockAnchor::advance(None, reading(1, 500, 1_000)).unwrap();
        assert_eq!(start, anchor(1, 500, 1_000, 0));
        for (now, logical) in [
            // The same monotonic clock: the civil one says nothing.
            (reading(1, 500, 1_000), 7),
            (reading(1, 530, 1_000), 37),
            (reading(1, 530, 9_999), 37),
            (reading(1, 530, 0), 37),
            // Another start of the machine, however its clock stands.
            (reading(2, 0, 1_060), 7 + 60 * SECOND),
            (reading(2, u64::MAX, 1_060), 7 + 60 * SECOND),
            // A clock behind the anchor is not the same one either.
            (reading(1, 499, 1_060), 7 + 60 * SECOND),
            // A civil clock that goes back never takes time back, and one that
            // is not known counts nothing.
            (reading(2, 0, 1_000), 7),
            (reading(2, 0, 999), 7),
            (reading(2, 0, 0), 7),
        ] {
            assert_eq!(
                SessionClockAnchor::advance(Some(anchor(1, 500, 1_000, 7)), now),
                Ok(SessionClockAnchor {
                    reading: now,
                    logical
                }),
            );
        }
        // Nor does one that is known now and was not at the anchor: the
        // monotonic clock alone counts.
        let unknown = anchor(1, 500, 0, 7);
        for (now, logical) in [(reading(1, 530, 1_060), 37), (reading(2, 530, 1_060), 7)] {
            let next = SessionClockAnchor::advance(Some(unknown), now).unwrap();
            assert_eq!((next.reading, next.logical), (now, logical));
        }
        let last = SessionClockAnchor {
            logical: u64::MAX,
            ..start
        };
        assert_eq!(
            SessionClockAnchor::advance(Some(last), reading(1, 501, 1_000)),
            Err(ReadError::InvalidData)
        );
    }

    #[test]
    fn a_command_leaves_the_anchor_at_its_instant_and_never_before_it() {
        let held = anchor(1, 500, 1, 7);
        assert_eq!(held.at(7), Ok(held));
        assert_eq!(held.at(0), Ok(held));
        let later = held.at(12).unwrap();
        assert_eq!(later.logical, 12);
        assert_eq!(later.reading.tick, 505);
        assert_eq!(later.reading.civil, SECOND + 5);
        assert_eq!(anchor(1, 500, 0, 7).at(12).unwrap().reading.civil, 0);
        assert_eq!(held.at(u64::MAX), Err(ReadError::InvalidData));
    }

    /// What a message takes does not depend on the size of the budget.
    const OURS: Budget = Budget::of(0);

    fn limits() -> Limits {
        Limits {
            budget: Budget::of(256 * 1024 * 1024),
            references: Shares::of(65_536),
            exchange_slots: ExchangeSlots::new(32_768),
            receipt_slots: ReceiptLimit::of(65_536),
            max_targets_per_admission: 1024,
            max_topic_bytes: 1024,
            max_payload_bytes: 1024 * 1024,
            max_sessions: 4096,
            max_subscriptions: 16_384,
            max_subscriptions_per_session: 16_384,
            max_route_targets: 1024,
            max_retained_topics: 4_096,
            max_wills: 1_024,
        }
    }

    /// A reader has room for every row of the format and for the longest
    /// value of one, whatever the limits.
    #[test]
    fn a_reader_accepts_what_the_format_allows() {
        let most = InventoryRows::FORMAT;
        assert!(most.within_format());
        assert!(most.facts() > most.obligations);
        let one = InventoryRows {
            replay_streams: 1,
            ..InventoryRows::default()
        };
        assert_eq!(one.facts(), InventoryRows::FIXED_FACTS + 1);
        for over in [
            InventoryRows {
                sessions: most.sessions + 1,
                ..most
            },
            InventoryRows {
                replay_streams: most.replay_streams + 1,
                ..most
            },
            InventoryRows {
                obligations: most.obligations + 1,
                ..most
            },
            InventoryRows {
                receipts: most.receipts + 1,
                ..most
            },
        ] {
            assert!(!over.within_format(), "{over:?}");
        }
        let budget = ReadBudget::complete();
        assert_eq!(budget.check_field(STORED_PAYLOAD_BYTES), Ok(()));
        assert_eq!(budget.check_totals(most.facts(), usize::MAX), Ok(()));
    }

    /// A message takes its content and 1,280 bytes with its first recipient,
    /// and 960 for each other one; a Will what a message for one does.
    #[test]
    fn a_stored_message_takes_its_content_and_what_surrounds_it() {
        let message = |length, references| {
            Accounts::message(PayloadBytes::new(length), References::new(references))
                .stored_bytes(&OURS)
        };
        assert_eq!(message(0, 0), 0);
        assert_eq!(message(1_000, 0), 0, "nobody holds it: it is not stored");
        assert_eq!(message(0, 1), 1_280);
        assert_eq!(message(1_000, 1), 2_280);
        assert_eq!(message(1_000, 4), 2_280 + 3 * 960);
        assert_eq!(Accounts::will(1_000).stored_bytes(&OURS), message(1_000, 1));
        assert_eq!(Accounts::RECEIPT.stored_bytes(&OURS), 0);
        // A topic and properties count in full, with a payload or without.
        let mut described = Accounts::message(PayloadBytes::new(1), References::new(1));
        described.publication_bytes = 16_384;
        assert_eq!(described.stored_bytes(&OURS), 16_384 + 1_281);
        // The recipients of a message end one by one: the last one returns
        // what the first one took.
        let mut held = Accounts::message(PayloadBytes::new(1_000), References::new(3));
        for left in [3_240, 2_280, 0] {
            let last = held.references == References::new(1);
            held = held
                .released(if last {
                    Accounts::message(PayloadBytes::new(1_000), References::new(1))
                } else {
                    Accounts {
                        references: References::new(1),
                        ..Accounts::NONE
                    }
                })
                .unwrap();
            assert_eq!(held.stored_bytes(&OURS), left);
        }
        assert_eq!(held, Accounts::NONE);
        assert_eq!(held.released(Accounts::RECEIPT), None);
    }

    #[test]
    fn a_charge_names_the_first_resource_without_room() {
        let mut limits = limits();
        limits.budget = Budget::of(4_681);
        limits.references = Shares::of(2);
        limits.receipt_slots = ReceiptLimit::of(1);
        let one = Accounts::message(PayloadBytes::new(768), References::new(1));
        let two = one
            .charged(one, &one, &limits)
            .expect("4096 bytes are its room");
        assert_eq!(two.stored_bytes(&OURS), 4_096);
        assert_eq!(two.payloads, 2);
        assert_eq!(two.charged(one, &two, &limits), Err(Resource::PayloadBytes));
        let small = Accounts::message(PayloadBytes::ZERO, References::new(3));
        assert_eq!(
            Accounts::NONE.charged(small, &Accounts::NONE, &limits),
            Err(Resource::References)
        );
        let receipt = two
            .charged(Accounts::RECEIPT, &two, &limits)
            .expect("one slot");
        assert_eq!(
            receipt.charged(Accounts::RECEIPT, &receipt, &limits),
            Err(Resource::ReceiptSlots)
        );
        assert_eq!(
            (limits.budget.messages(), limits.budget.retained),
            (4_096, 2_340)
        );
        let over = Accounts {
            payload_bytes: PayloadBytes::new(u64::MAX),
            ..Accounts::NONE
        };
        assert_eq!(
            over.charged(one, &one, &limits),
            Err(Resource::PayloadBytes)
        );
        assert_eq!(over.stored_bytes(&OURS), u64::MAX);
    }

    /// The memory and the recipients are shared alike: seven eighths for the
    /// messages, the last one for the Wills, in whatever order they come. The
    /// message a Will becomes takes the place of that Will, and the whole is
    /// never passed.
    #[test]
    fn a_will_keeps_its_place_when_it_becomes_a_message() {
        let by_bytes = Limits {
            budget: Budget::of(16 * MESSAGE_BYTES),
            ..limits()
        };
        let by_recipients = Limits {
            references: Shares::of(16),
            ..limits()
        };
        let to = |recipients| Accounts::message(PayloadBytes::ZERO, References::new(recipients));
        let (one, will) = (to(1), Accounts::will(0));
        for (limits, short) in [
            (by_bytes, Resource::PayloadBytes),
            (by_recipients, Resource::References),
        ] {
            let fill = |mut held: Accounts, more: Accounts| {
                let mut times = 0;
                loop {
                    match held.charged(more, &held, &limits) {
                        Ok(charged) => (held, times) = (charged, times + 1),
                        Err(refused) => {
                            assert_eq!(refused, short);
                            return (held, times);
                        }
                    }
                }
            };
            let mut full = Accounts::NONE;
            for (first, second, expected) in [(one, will, (14, 2)), (will, one, (2, 14))] {
                let (held, before) = fill(Accounts::NONE, first);
                let (held, after) = fill(held, second);
                assert_eq!((before, after), expected);
                full = held;
            }
            // Both Wills are published: one recipient each, there is no room
            // for another one.
            for _ in 0..2 {
                let left = full.released(will).unwrap();
                assert_eq!(left.charged(to(2), &full, &limits), Err(short));
                full = left.charged(one, &full, &limits).expect("its own place");
                assert_eq!(full.charged(one, &full, &limits), Err(short));
                assert_eq!(full.charged(will, &full, &limits), Err(short));
            }
            assert_eq!((full.payloads, full.wills), (16, 0));
            // A message ends: a client connects again with a Will. A new
            // message waits until those of the Wills have left as many places.
            full = full.released(one).unwrap();
            assert!(full.charged(will, &full, &limits).is_ok());
            assert_eq!(fill(full, one).1, 0);
            full = full.released(one).unwrap();
            assert_eq!(fill(full, one).1, 0);
            full = full.released(one).unwrap();
            assert_eq!(fill(full, one).1, 1);
        }
    }

    /// A store over its limits refuses what takes more, and ends what it
    /// holds until there is room.
    #[test]
    fn an_account_over_its_limits_only_goes_down() {
        let mut limits = limits();
        let one = Accounts::message(PayloadBytes::new(768), References::new(1));
        let mut held = (0..3).fold(Accounts::NONE, |held, _| {
            held.charged(one, &held, &limits).unwrap()
        });
        limits.budget = Budget::of(4_681);
        limits.references = Shares::of(2);
        for _ in 0..2 {
            assert_eq!(
                held.charged(one, &held, &limits),
                Err(Resource::PayloadBytes)
            );
            held = held
                .released(one)
                .and_then(|left| left.charged(Accounts::RECEIPT, &held, &limits).ok())
                .expect("the end of a message is accepted");
            // A message in the place of another one takes nothing more.
            let left = held.released(one).unwrap();
            assert!(left.charged(one, &held, &limits).is_ok());
        }
        held = held
            .charged(one, &held, &limits)
            .expect("there is room again");
        assert_eq!(held.message_share(&OURS), limits.budget.messages());
    }

    /// The retained messages keep to one half of the memory, and one that
    /// replaces another takes its place.
    #[test]
    fn a_retained_message_takes_the_place_of_the_one_it_replaces() {
        let limits = Limits {
            budget: Budget::of(8 * MESSAGE_BYTES),
            ..limits()
        };
        let one = Accounts::retained(MESSAGE_BYTES, 0);
        let full = one.charged(one, &one, &limits).expect("a half is for two");
        assert_eq!(full.retained_share(&OURS), limits.budget.retained);
        assert_eq!(full.stored_bytes(&OURS), 0, "the message is charged apart");
        assert_eq!(
            full.charged(one, &full, &limits),
            Err(Resource::PayloadBytes)
        );
        let left = full.released(one).unwrap();
        assert_eq!(left.charged(one, &full, &limits), Ok(full));
        assert_eq!(
            left.charged(Accounts::retained(MESSAGE_BYTES, 1), &full, &limits),
            Err(Resource::PayloadBytes)
        );
        let lower = Limits {
            budget: Budget::of(limits.budget.stored / 2),
            ..limits
        };
        assert_eq!(left.charged(one, &full, &lower), Ok(full));
    }

    /// A store opens under the limits it had, or higher ones, and under a
    /// calculated budget, whatever it holds and however its messages are
    /// counted. A lower amount that someone wrote refuses one that holds more.
    #[test]
    fn a_calculated_budget_refuses_no_store() {
        let last = limits();
        let held = Held {
            sessions: u64::MAX,
            subscriptions: 0,
            session_subscriptions: 0,
            route_targets: 0,
            accounts: Accounts {
                retained: 1,
                retained_bytes: 1_000,
                ..Accounts::message(PayloadBytes::new(1_000), References::new(1))
            },
        };
        let run = |limits, calculated| RunLimits {
            limits,
            calculated,
            ..limits.into()
        };
        let higher = Limits {
            budget: Budget::of(last.budget.stored + 1),
            references: Shares::of(last.references.whole + 1),
            max_payload_bytes: 1,
            ..last
        };
        let fewer = Limits {
            max_sessions: last.max_sessions - 1,
            ..last
        };
        for calculated in [false, true] {
            assert_eq!(run(last, calculated).admit(&last, &held), Ok(()));
            assert_eq!(run(higher, calculated).admit(&last, &held), Ok(()));
            assert_eq!(
                run(fewer, calculated).admit(&last, &held),
                Err(OverLimit {
                    limit: "max_sessions",
                    held: u64::MAX,
                    allowed: fewer.max_sessions as u64,
                })
            );
        }
        // The same of the number of messages, on which four limits depend.
        let many = Held {
            sessions: 0,
            accounts: Accounts {
                retained: 9,
                wills: 9,
                exchange_slots: ExchangeSlots::new(9),
                ..Accounts::message(PayloadBytes::new(9), References::new(9))
            },
            ..held
        };
        let at_most_8 = Limits {
            max_retained_topics: 8,
            max_wills: 8,
            references: Shares::of(8),
            // Each of the messages may have one.
            exchange_slots: ExchangeSlots::new(8),
            ..last
        };
        let refused = run(at_most_8, true).admit(&last, &many).unwrap_err();
        assert_eq!(refused.limit, "max_retained_topics");
        let calculated = RunLimits {
            calculated_count: true,
            ..run(at_most_8, false)
        };
        assert_eq!(calculated.admit(&last, &many), Ok(()));
        let budget = |stored| Limits {
            budget: Budget::of(stored),
            ..last
        };
        assert_eq!(run(budget(4_560), false).admit(&last, &held), Ok(()));
        for (stored_bytes, over) in [
            (4_559, vec![("retained_bytes", 2_279)]),
            (
                2_279,
                vec![("stored_bytes", 2_279), ("retained_bytes", 1_139)],
            ),
        ] {
            let limits = budget(stored_bytes);
            let over = over.into_iter().map(|(limit, allowed)| OverLimit {
                limit,
                held: 2_280,
                allowed,
            });
            let over: Vec<_> = over.collect();
            assert_eq!(
                held.accounts
                    .over_budget(&limits.budget)
                    .collect::<Vec<_>>(),
                over
            );
            assert_eq!(run(limits, false).admit(&last, &held), Err(over[0]));
            assert_eq!(run(limits, true).admit(&last, &held), Ok(()));
            // The last run left the store over the same budget, which is then
            // raised, or counts its messages in another way.
            assert_eq!(run(limits, false).admit(&limits, &held), Ok(()));
            let raised = budget(stored_bytes + 1);
            assert_eq!(run(raised, false).admit(&limits, &held), Ok(()));
            let mut counted = limits;
            counted.budget.recipient += 1;
            for calculated in [false, true] {
                assert_eq!(run(counted, calculated).admit(&limits, &held), Ok(()));
            }
        }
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
