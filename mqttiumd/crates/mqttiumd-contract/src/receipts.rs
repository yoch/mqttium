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
pub const RECEIPT_CONTROL_RESERVE: u64 = 512;
pub const MAX_RECEIPT_ORIGINS: usize = 64;
pub const MAX_COLLECTION_ROWS: u16 = 512;
pub const RECEIPT_COLLECTION_TRIGGER: usize = 64;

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
    /// The class of a session open, or of any other lifecycle operation.
    #[must_use]
    pub const fn of_lifecycle(opens: bool) -> Self {
        if opens { Self::Open } else { Self::Control }
    }

    /// The last position past the confirmed prefix at which a store takes a
    /// command of this class. How the owner shares the window between the
    /// classes is narrower ([`Self::free`]).
    #[must_use]
    pub const fn window(self) -> usize {
        match self {
            Self::Business => RECEIPT_DATA_WINDOW,
            Self::Open | Self::Control => RECEIPT_WINDOW,
        }
    }

    /// Whether the command starts new work, which leaves the last
    /// [`RECEIPT_CONTROL_RESERVE`] physical receipts to the rest.
    #[must_use]
    pub const fn starts_work(self) -> bool {
        matches!(self, Self::Open | Self::Business)
    }

    /// The receipts that commands of this class can still take when the
    /// window holds `span`, `opens` of them of session opens. What opens
    /// have not taken of their part is held for them against both other
    /// classes, so continuations keep the [`RECEIPT_CONTROL_RESERVE`] that
    /// other new work leaves them.
    #[must_use]
    pub const fn free(self, span: usize, opens: usize) -> usize {
        let held = RECEIPT_OPEN_PART.saturating_sub(opens);
        match self {
            Self::Open => {
                let shared = RECEIPT_DATA_WINDOW.saturating_sub(span);
                let free = if shared > held { shared } else { held };
                let room = RECEIPT_WINDOW.saturating_sub(span);
                if free < room { free } else { room }
            }
            Self::Business => RECEIPT_DATA_WINDOW.saturating_sub(span + held),
            Self::Control => RECEIPT_WINDOW.saturating_sub(span + held),
        }
    }

    #[must_use]
    pub const fn of(recipe: &Recipe) -> Self {
        match recipe {
            Recipe::SessionLifecycle(change) => Self::of_lifecycle(change.action.opens()),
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
            | Recipe::UpdateSubscriptions(_) => Self::Business,
            Recipe::WillPublication(_)
            | Recipe::ReleaseInbound(_)
            | Recipe::MarkDeliveryStarted(_)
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

    /// Over every window the rules let appear: no command passes the
    /// window, the opens keep what they have not taken of their part, and
    /// other new work leaves the continuations their reserve.
    #[test]
    fn the_window_is_shared_so_that_opens_and_continuations_keep_their_parts() {
        let held = |opens: usize| RECEIPT_OPEN_PART.saturating_sub(opens);
        let allowed = |span, opens| span + held(opens) <= RECEIPT_WINDOW;
        for opens in 0..=RECEIPT_DATA_WINDOW {
            for span in (opens..=RECEIPT_WINDOW).filter(|span| allowed(*span, opens)) {
                let free = |class: ReceiptClass| class.free(span, opens);
                assert!(free(ReceiptClass::Open) >= held(opens));
                assert!(free(ReceiptClass::Open) == 0 || allowed(span + 1, opens + 1));
                assert!(free(ReceiptClass::Control) == 0 || allowed(span + 1, opens));
                let business = free(ReceiptClass::Business);
                assert!(business == 0 || span + held(opens) < RECEIPT_DATA_WINDOW);
                let reserve = RECEIPT_WINDOW - RECEIPT_DATA_WINDOW;
                assert!(business == 0 || free(ReceiptClass::Control) == business + reserve);
            }
        }
    }
}
