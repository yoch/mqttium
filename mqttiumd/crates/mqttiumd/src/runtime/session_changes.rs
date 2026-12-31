//! The order of the changes of the sessions: each is applied once, though the
//! operations of several connections end in any order.
use mqttiumd_contract::effects::Effect;
use mqttiumd_contract::ids::OperationId;
use mqttiumd_core::owner::Owner;

/// What the operation of a change is to those applied before.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Order {
    Next,
    /// Applied already.
    Repeated,
    /// Of another run, or of another owner.
    Foreign,
}

/// The latest operation applied, and the earlier ones that were not over then:
/// each of these may still come, once. Any other earlier one was applied.
#[derive(Default)]
pub(super) struct SessionChanges {
    latest: Option<OperationId>,
    earlier: Vec<OperationId>,
}

impl SessionChanges {
    /// The order of `operation`, which is then taken.
    pub(super) fn take(&mut self, operation: OperationId) -> Order {
        let Some(latest) = self.latest else {
            return Order::Next;
        };
        if latest.incarnation() != operation.incarnation()
            || latest.epoch() != operation.epoch()
            || latest.owner() != operation.owner()
        {
            return Order::Foreign;
        }
        if operation.sequence() > latest.sequence() {
            return Order::Next;
        }
        match self.earlier.iter().position(|op| *op == operation) {
            Some(at) => {
                self.earlier.swap_remove(at);
                Order::Next
            }
            None => Order::Repeated,
        }
    }

    /// The change of `operation` is applied.
    pub(super) fn applied(&mut self, operation: OperationId, owner: &Owner) {
        let latest = match self.latest {
            Some(latest) if latest.sequence() > operation.sequence() => latest,
            _ => operation,
        };
        self.latest = Some(latest);
        self.earlier.clear();
        let before = |op: &OperationId| op.sequence() < latest.sequence();
        self.earlier.extend(owner.lifecycle_ops().filter(before));
        if owner.outbox().has_session_control() {
            for effect in owner.outbox().pending() {
                if let Effect::SessionChanged { operation, .. } = effect.effect()
                    && before(operation)
                    && !self.earlier.contains(operation)
                {
                    self.earlier.push(*operation);
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn latest(&self) -> Option<OperationId> {
        self.latest
    }

    #[cfg(test)]
    pub(super) fn earlier(&self) -> usize {
        self.earlier.len()
    }
}
