//! What a test holds back from the coordinator, what it has the core refuse, and
//! what it records of the steps.
use super::*;

#[derive(Default)]
pub(super) struct TestControls {
    /// The store result a test makes the core refuse once for want of an
    /// effect slot, as a full effect box does.
    pub(super) force_result_capacity: Option<OperationId>,
    /// The connection whose every packet a test makes the core refuse for
    /// this resource (waiting for a delivered result), as a store result
    /// withheld does.
    pub(super) force_packet_capacity: Option<(ConnectionGeneration, Resource)>,
    /// The connection whose every observed acknowledgement a test makes
    /// the core refuse for want of a receipt slot, as a full receipt window
    /// does while its oldest operation's result is outstanding.
    pub(super) force_ack_capacity: Option<ConnectionGeneration>,
    /// A one-shot refusal of `force_result_capacity` fired: the release
    /// that the refusal simulated the lack of is owed (`release_for_test`).
    pub(super) forced_release_owed: bool,
    /// The PUBRECs of a connection (of one packet identifier, or all) a
    /// test makes the core refuse for want of this resource while it is
    /// set, with the resource's wake.
    pub(super) force_pubrec_capacity:
        Option<(ConnectionGeneration, Option<OutboundPacketId>, Resource)>,
    /// The inputs a test makes the core refuse for want of result slots
    /// while it is set, as a transition that needs a control receipt does
    /// while they are all taken.
    pub(super) force_result_slots: Option<fn(&Input) -> bool>,
    /// The session whose work a test makes the core refuse for want of an
    /// effect slot while it is set, as a full effect box does.
    pub(super) force_work_capacity: Option<SessionId>,
    /// A test holds the next `DeliveryClaimed` result back from the lanes
    /// (`held_results`), leaving its delivery in `ClaimPending`.
    pub(super) hold_delivery_claimed: bool,
    /// A test keeps every effect in the owner's box while it is set: no
    /// dispatch hands one on, and no step submits one inline, as a writer
    /// that takes nothing would.
    pub(super) hold_effects: bool,
    /// The answer of the next committed release of an inbound exchange
    /// (`InboundReleased`) is held back from the lanes (`held_results`),
    /// as a writer that has not answered it yet holds it.
    pub(super) hold_inbound_released: bool,
    /// A test holds every answer of a receipt collection back from the
    /// lanes (`held_results`) while it is set: the collection stays
    /// outstanding.
    pub(super) hold_receipts_collected: bool,
    /// A test holds the next page with a Will back from the lanes
    /// (`held_results`): the read stays outstanding in the owner. An empty
    /// page passes: the first read of a run may come just before the Will.
    pub(super) hold_will_page: bool,
    /// A test holds the answer of this connection's Will barrier back
    /// (`held_barrier`) and applies it itself.
    pub(super) hold_barrier_of: Option<ConnectionGeneration>,
    /// A test keeps the lifecycle queue from planning while it is set:
    /// every operation waiting there stays local to the coordinator, as
    /// behind a lifecycle that admits nothing.
    pub(super) hold_lifecycle_plan: bool,
    pub(super) held_barrier: Option<ControlResponse>,
    pub(super) held_results: Vec<Input>,
    /// Each selection of `drain_inputs` (runtime tests).
    pub(super) selection_trace: Option<Vec<String>>,
    /// Every decision of the lifecycle choice, in order (tests).
    pub(super) lifecycle_plans: Vec<lifecycle_queue::waiting::Decision>,
}

impl TestControls {
    /// The input selected goes to `held_results` in place of its step.
    pub(super) fn holds_back(&mut self, selected: &mut Option<Input>) -> bool {
        let holds = match selected {
            Some(Input::StoreResult {
                reply: StoreReply::Outcome(StoreOutcome::Committed(facts)),
                ..
            }) => match facts {
                CommitFacts::DeliveryClaimed { .. } => {
                    std::mem::take(&mut self.hold_delivery_claimed)
                }
                CommitFacts::InboundReleased { .. } => {
                    std::mem::take(&mut self.hold_inbound_released)
                }
                _ => false,
            },
            Some(Input::ReceiptsCollected { .. }) => self.hold_receipts_collected,
            Some(Input::WillPage { items, .. }) if !items.is_empty() => {
                std::mem::take(&mut self.hold_will_page)
            }
            _ => false,
        };
        if holds {
            self.held_results.extend(selected.take());
        }
        holds
    }

    /// What the core is made to lack for this input, and what would wake it.
    pub(super) fn refusal(&mut self, input: &Input) -> Option<(Resource, WakeCondition)> {
        let slots = Some((Resource::EffectSlots, WakeCondition::EffectAccepted));
        if self
            .force_result_slots
            .is_some_and(|refused| refused(input))
        {
            return Some((Resource::ResultSlots, WakeCondition::ResultDelivered));
        }
        match input {
            Input::StoreResult { operation, .. }
                if self.force_result_capacity.as_ref() == Some(operation) =>
            {
                self.force_result_capacity = None;
                self.forced_release_owed = true;
                slots
            }
            Input::Packet { connection, .. } => {
                let (refused, resource) = self.force_packet_capacity?;
                (*connection == refused).then_some((resource, WakeCondition::ResultDelivered))
            }
            Input::WorkAvailable { session } if self.force_work_capacity == Some(*session) => slots,
            Input::ObservedPuback { connection, .. }
                if self.force_ack_capacity == Some(connection.generation) =>
            {
                Some((Resource::ReceiptSlots, WakeCondition::ResultDelivered))
            }
            Input::ObservedQos2Ack {
                connection,
                packet_id,
                ..
            } => {
                let (refused, of, resource) = self.force_pubrec_capacity?;
                if connection.generation != refused || of.is_some_and(|id| id != *packet_id) {
                    return None;
                }
                let wake = match resource {
                    Resource::EffectSlots => WakeCondition::EffectAccepted,
                    Resource::Work => WakeCondition::TurnGranted,
                    Resource::ExchangeSlots | Resource::PayloadBytes | Resource::Reservations => {
                        WakeCondition::ResourceReleased
                    }
                    _ => WakeCondition::ResultDelivered,
                };
                Some((resource, wake))
            }
            _ => None,
        }
    }

    /// A member of a lifecycle set may be refused.
    pub(super) fn may_refuse_a_lifecycle_member(&self) -> bool {
        self.force_result_capacity.is_some()
            || self.force_packet_capacity.is_some()
            || self.force_result_slots.is_some()
            || self.force_work_capacity.is_some()
            || self.hold_effects
    }
}
