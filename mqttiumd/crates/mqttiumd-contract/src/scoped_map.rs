//! The scope and the local part of a composite key.
//!
//! Within a run epoch, 24 of the 32 bytes in `OperationId`, `PublicationId`,
//! `PayloadId`, and `DeliveryId` (and 16 of the 24 bytes in `EffectId`) are a
//! constant scope prefix `(incarnation, epoch, owner)`. A map that keeps the
//! rows of each scope apart holds, hashes and compares their 8-byte sequence
//! only.

use crate::ids::{
    DeliveryId, EffectId, EffectSeq, LogicalOwnerId, OperationId, OperationSeq, PayloadId,
    PayloadSeq, PublicationId, PublicationSeq, RunEpoch, StoreIncarnation,
};

/// A composite identifier made of a low-cardinality scope prefix and a compact
/// local key whose `Ord` matches the full key's `Ord` within a fixed scope.
pub trait ScopedKey: Ord + Copy {
    type Scope: Ord + Copy + core::fmt::Debug;
    type Local: Ord + Copy + core::fmt::Debug;

    fn scope(self) -> Self::Scope;
    fn local(self) -> Self::Local;
    fn from_parts(scope: Self::Scope, local: Self::Local) -> Self;
    /// Whether `scope` belongs to a later run of the broker than `than`,
    /// whatever their owners.
    fn later_run(scope: Self::Scope, than: Self::Scope) -> bool;
}

impl ScopedKey for OperationId {
    type Scope = (StoreIncarnation, RunEpoch, LogicalOwnerId);
    type Local = OperationSeq;

    fn scope(self) -> Self::Scope {
        (self.incarnation(), self.epoch(), self.owner())
    }

    fn local(self) -> Self::Local {
        self.sequence()
    }

    fn from_parts(scope: Self::Scope, local: Self::Local) -> Self {
        Self::new(scope.0, scope.1, scope.2, local)
    }

    fn later_run(scope: Self::Scope, than: Self::Scope) -> bool {
        (scope.0, scope.1) > (than.0, than.1)
    }
}

impl ScopedKey for PublicationId {
    type Scope = (StoreIncarnation, RunEpoch, LogicalOwnerId);
    type Local = PublicationSeq;

    fn scope(self) -> Self::Scope {
        (self.incarnation(), self.epoch(), self.owner())
    }

    fn local(self) -> Self::Local {
        self.sequence()
    }

    fn from_parts(scope: Self::Scope, local: Self::Local) -> Self {
        Self::new(scope.0, scope.1, scope.2, local)
    }

    fn later_run(scope: Self::Scope, than: Self::Scope) -> bool {
        (scope.0, scope.1) > (than.0, than.1)
    }
}

impl ScopedKey for PayloadId {
    type Scope = (StoreIncarnation, RunEpoch, LogicalOwnerId);
    type Local = PayloadSeq;

    fn scope(self) -> Self::Scope {
        (self.incarnation(), self.epoch(), self.owner())
    }

    fn local(self) -> Self::Local {
        self.sequence()
    }

    fn from_parts(scope: Self::Scope, local: Self::Local) -> Self {
        Self::new(scope.0, scope.1, scope.2, local)
    }

    fn later_run(scope: Self::Scope, than: Self::Scope) -> bool {
        (scope.0, scope.1) > (than.0, than.1)
    }
}

impl ScopedKey for DeliveryId {
    type Scope = (StoreIncarnation, RunEpoch, LogicalOwnerId);
    type Local = (PublicationSeq, u32);

    fn scope(self) -> Self::Scope {
        (
            self.publication.incarnation(),
            self.publication.epoch(),
            self.publication.owner(),
        )
    }

    fn local(self) -> Self::Local {
        (self.publication.sequence(), self.index)
    }

    fn from_parts(scope: Self::Scope, local: Self::Local) -> Self {
        Self {
            publication: PublicationId::new(scope.0, scope.1, scope.2, local.0),
            index: local.1,
        }
    }

    fn later_run(scope: Self::Scope, than: Self::Scope) -> bool {
        (scope.0, scope.1) > (than.0, than.1)
    }
}

impl ScopedKey for EffectId {
    type Scope = (RunEpoch, LogicalOwnerId);
    type Local = EffectSeq;

    fn scope(self) -> Self::Scope {
        (self.epoch, self.owner)
    }

    fn local(self) -> Self::Local {
        self.sequence
    }

    fn from_parts(scope: Self::Scope, local: Self::Local) -> Self {
        Self {
            epoch: scope.0,
            owner: scope.1,
            sequence: local,
        }
    }

    fn later_run(scope: Self::Scope, than: Self::Scope) -> bool {
        scope.0 > than.0
    }
}
