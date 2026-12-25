//! Bounded live receipt retirement (proposed ADR 0027).
//!
//! Confirmation consumes a command's result, not its business responsibility.
//! This control has no OperationId and never creates a receipt of its own.

use crate::command::Recipe;
use crate::ids::{
    LogicalOwnerId, OperationId, OperationSeq, PayloadSeq, PublicationSeq, RunEpoch,
    StoreIncarnation,
};

pub const RECEIPT_WINDOW: usize = 4_096;
/// Leaves 512 control positions behind an unresolved hole while widening the
/// live business receipt window for sustained high-concurrency QoS 1/2 traffic.
pub const RECEIPT_DATA_WINDOW: usize = 3_584;
/// Of the business window, what only session opens may take: a client that
/// connects does not wait for publications and deliveries to pause.
pub const RECEIPT_OPEN_PART: usize = 64;
/// Of the business window, what only the other new work may take: a client
/// that publishes or subscribes does not wait for clients to stop coming.
pub const RECEIPT_BUSINESS_PART: usize = 512;
pub const RECEIPT_CONTROL_RESERVE: u64 = 512;
/// The bytes, as `Recipe::receipt_most` counts them, that the receipts of
/// the session opens may hold; those of the other new work, the same. The
/// next command of the kind waits for a collection.
pub const RECEIPT_NEW_WORK_BYTES: usize = 8 * 1024 * 1024;
/// The bytes the receipts of the continuations may hold before the
/// publication of a Will waits for a collection. The others are short, and
/// wait for no bytes.
pub const RECEIPT_WILL_BYTES: usize = 4 * 1024 * 1024;
/// The most bytes the receipts of the session opens hold: a command is
/// admitted on what the others hold, and may be the longest of its kind.
pub const RECEIPT_OPEN_MOST: usize = RECEIPT_NEW_WORK_BYTES + Recipe::MAX_SESSION_LEN;
/// The most bytes of one window, whose receipts are of a single run. A
/// receipt lists at most 1,024 receivers: that of a wide publication, to a
/// million, holds a digest of them.
pub const RECEIPT_WINDOW_MOST: usize = RECEIPT_OPEN_MOST
    + RECEIPT_NEW_WORK_BYTES
    + Recipe::max_canonical_len(crate::retained::MAX_RETAIN_MASK_TARGETS, u16::MAX as usize)
    + RECEIPT_WILL_BYTES
    + Recipe::max_will_len(crate::retained::MAX_RETAIN_MASK_TARGETS)
    + RECEIPT_WINDOW * Recipe::FIXED;
pub const MAX_RECEIPT_ORIGINS: usize = 64;
pub const MAX_COLLECTION_ROWS: u16 = 512;
/// The receipts that nobody waits for any more, before they are collected
/// without pressure. A collection has a commit of its own, which delays the
/// commands behind it: it takes as many as one collection may.
pub const RECEIPT_COLLECTION_TRIGGER: usize = 512;
const _: () = assert!(RECEIPT_COLLECTION_TRIGGER <= MAX_COLLECTION_ROWS as usize);

/// One producer's never-reused sequence spaces.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct ReceiptOrigin {
    pub incarnation: StoreIncarnation,
    pub epoch: RunEpoch,
    pub owner: LogicalOwnerId,
}

impl ReceiptOrigin {
    #[must_use]
    pub const fn of(operation: OperationId) -> Self {
        Self {
            incarnation: operation.incarnation(),
            epoch: operation.epoch(),
            owner: operation.owner(),
        }
    }
}

/// Durable non-execution boundaries. Zero is the initial empty prefix.
/// Identity boundaries come from issuance at the consumed operation prefix,
/// never from the largest committed admission seen by a reader.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReceiptClosure {
    pub origin: ReceiptOrigin,
    pub through: OperationSeq,
    pub publication_through: PublicationSeq,
    pub payload_through: PayloadSeq,
}

impl ReceiptClosure {
    #[must_use]
    pub const fn empty(origin: ReceiptOrigin) -> Self {
        Self {
            origin,
            through: OperationSeq::new(0),
            publication_through: PublicationSeq::new(0),
            payload_through: PayloadSeq::new(0),
        }
    }
}

/// Idempotent confirmation and one bounded physical sweep in one transaction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReceiptCollection {
    pub closure: ReceiptClosure,
    pub limit: u16,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReceiptCollectionRefusal {
    OriginMismatch,
    FutureEpoch,
    InvalidFrontier,
    Gap,
    LimitExceeded,
    OriginCapacity,
    Inconsistent,
    Exhausted,
}

/// Counts describe this pass; they are never credits that a caller may add
/// again when an answer is repeated. Issuance uses the absolute known closure.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReceiptCollectionReply {
    Applied {
        closure: ReceiptClosure,
        removed: u16,
        retained: u64,
        more: bool,
    },
    PendingOrUnknown,
    Refused(ReceiptCollectionRefusal),
}

/// Startup-only bounded sweeping behind the existing closed-epoch authority.
/// It does not rotate an active producer or manufacture result consumption.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ClosedReceiptCollection {
    pub through: RunEpoch,
    pub limit: u16,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ClosedReceiptReply {
    Applied {
        through: RunEpoch,
        removed: u16,
        removed_origins: u16,
        retained: u64,
        more: bool,
    },
    PendingOrUnknown,
    Refused(ReceiptCollectionRefusal),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReceiptClass {
    /// A session open.
    Open,
    /// Other new work.
    Business,
    /// What continues or ends work already admitted.
    Control,
}

impl ReceiptClass {
    pub const ALL: [Self; 3] = [Self::Open, Self::Business, Self::Control];

    /// The class of a session open, or of any other lifecycle operation.
    #[must_use]
    pub const fn of_lifecycle(opens: bool) -> Self {
        if opens { Self::Open } else { Self::Control }
    }

    /// Whether the command starts new work, which leaves the last
    /// [`RECEIPT_CONTROL_RESERVE`] physical receipts to the rest.
    #[must_use]
    pub const fn starts_work(self) -> bool {
        matches!(self, Self::Open | Self::Business)
    }

    /// The receipts that commands of this class can still take when the
    /// window holds `span`, `opens` of them of session opens and `business`
    /// of other new work. What each of these two kinds has not taken of its
    /// part is held for it against the other and against the continuations:
    /// new work is served whatever the rest of the traffic takes, and the
    /// continuations keep what new work leaves them.
    #[must_use]
    pub const fn free(self, span: usize, opens: usize, business: usize) -> usize {
        let opens = RECEIPT_OPEN_PART.saturating_sub(opens);
        let business = RECEIPT_BUSINESS_PART.saturating_sub(business);
        let (own, others) = match self {
            Self::Open => (opens, business),
            Self::Business => (business, opens),
            Self::Control => return RECEIPT_WINDOW.saturating_sub(span + opens + business),
        };
        let shared = RECEIPT_DATA_WINDOW.saturating_sub(span + others);
        let room = RECEIPT_WINDOW.saturating_sub(span + others);
        let free = if shared > own { shared } else { own };
        if free < room { free } else { room }
    }

    /// Of `free` receipts, those that commands of this class can still take
    /// when its receipts hold `bytes`, however long the opens are.
    #[must_use]
    pub fn within(self, free: usize, bytes: usize) -> usize {
        let room = RECEIPT_NEW_WORK_BYTES.saturating_sub(bytes);
        match self {
            Self::Open => free.min(room.div_ceil(Recipe::MAX_SESSION_LEN)),
            Self::Business if room == 0 => 0,
            Self::Business | Self::Control => free,
        }
    }

    #[must_use]
    pub const fn of(recipe: &Recipe) -> Self {
        match recipe {
            Recipe::SessionLifecycle(change) => Self::of_lifecycle(change.action.opens()),
            Recipe::WithClaims(value) => match *value.inner {
                Recipe::WillPublication(_) => Self::Control,
                _ => Self::Business,
            },
            Recipe::AnnotatedPublication(_)
            | Recipe::ExpiringPublication(_)
            | Recipe::TimedReplaySubscriptions(_)
            | Recipe::RetainedPublication(_)
            | Recipe::RetainedQos0(_)
            | Recipe::ReplaySubscriptions(_)
            | Recipe::AdmitPublication(_)
            | Recipe::ClaimedPublication(_)
            | Recipe::MultiClaimedPublication(_)
            | Recipe::ChangeSubscriptions(_)
            | Recipe::UpdateSubscriptions(_)
            | Recipe::WideAdmit(_)
            | Recipe::WideRetainedQos0(_)
            | Recipe::ReplayPage(_) => Self::Business,
            Recipe::WillPublication(_)
            | Recipe::WideWill(_)
            | Recipe::ReleaseInbound(_)
            | Recipe::ExpireDelivery(_)
            | Recipe::ClaimDelivery(_)
            | Recipe::FinishDelivery(_)
            | Recipe::PreparePubrel(_)
            | Recipe::ConsumeDelivery(_) => Self::Control,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Around every limit of the windows the rules let appear (between two
    /// limits only the count changes): no command passes the window, each
    /// kind of new work finds what it has not taken of its part, and new
    /// work leaves the continuations their reserve, or takes of its part
    /// what they never had.
    #[test]
    fn the_window_is_shared_so_that_every_kind_keeps_its_part() {
        let held = |opens: usize, business: usize| {
            let opens = RECEIPT_OPEN_PART.saturating_sub(opens);
            opens + RECEIPT_BUSINESS_PART.saturating_sub(business)
        };
        let reserve = RECEIPT_WINDOW - RECEIPT_DATA_WINDOW;
        for opens in 0..=RECEIPT_OPEN_PART + 1 {
            for business in 0..=RECEIPT_BUSINESS_PART + 1 {
                let (open, both) = (held(opens, RECEIPT_WINDOW), held(opens, business));
                let limits = [
                    opens + business + 2,
                    RECEIPT_DATA_WINDOW - both,
                    RECEIPT_DATA_WINDOW - both + open,
                    RECEIPT_DATA_WINDOW - open,
                    RECEIPT_DATA_WINDOW,
                    RECEIPT_WINDOW - both,
                ];
                for span in limits.into_iter().flat_map(|limit| limit - 2..=limit + 2) {
                    if span < opens + business || span + both > RECEIPT_WINDOW {
                        continue;
                    }
                    let free = |class: ReceiptClass| class.free(span, opens, business);
                    assert!(free(ReceiptClass::Open) >= open);
                    assert!(free(ReceiptClass::Business) >= both - open);
                    let control = free(ReceiptClass::Control);
                    assert!(control == RECEIPT_WINDOW - span - both);
                    for (class, opens, business) in [
                        (ReceiptClass::Open, opens + 1, business),
                        (ReceiptClass::Business, opens, business + 1),
                    ] {
                        let left = ReceiptClass::Control.free(span + 1, opens, business);
                        if free(class) > 0 {
                            assert!(span + 1 + held(opens, business) <= RECEIPT_WINDOW);
                            assert!(left == control || left >= reserve);
                        }
                    }
                }
            }
        }
    }
}
