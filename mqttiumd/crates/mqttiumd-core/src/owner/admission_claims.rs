//! The claims that the commit of a message makes for its receivers: which ones, the
//! command that names them, and what the owner keeps until its answer.
use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) struct InlineClaimPlan {
    target_index: u16,
    target: SessionId,
    target_revision: Revision,
    qos: Qos,
    /// The RETAIN bit of its copy.
    retain: bool,
    packet_id: OutboundPacketId,
    generation: ConnectionGeneration,
}

impl InlineClaimPlan {
    /// The claim of `packet_id` on `generation` for `selected`, the target
    /// `target_index` of a publication with RETAIN set or not (`retain`).
    pub(super) fn new(
        target_index: u16,
        selected: &routing::Selected,
        retain: bool,
        (generation, packet_id): (ConnectionGeneration, OutboundPacketId),
    ) -> Self {
        Self {
            target_index,
            target: selected.session,
            target_revision: selected.revision,
            qos: selected.qos,
            retain: retain && selected.rap,
            packet_id,
            generation,
        }
    }

    fn claim(&self) -> InlineClaim {
        InlineClaim {
            target_index: self.target_index,
            packet_id: self.packet_id,
        }
    }

    /// Made with `publication`, that `operation` stores.
    pub(super) fn of(&self, publication: PublicationId, operation: OperationId) -> PlannedClaim {
        PlannedClaim {
            delivery: DeliveryId {
                publication,
                index: u32::from(self.target_index),
            },
            target: self.target,
            target_revision: self.target_revision,
            qos: self.qos,
            retain: self.retain,
            claim_operation: operation,
            packet_id: self.packet_id,
            generation: self.generation,
        }
    }
}

#[derive(Debug)]
pub(super) enum InlineClaimPlans {
    None,
    One(InlineClaimPlan),
    Many(alloc::vec::Vec<InlineClaimPlan>),
    /// Any number of them, even none beside messages that memory keeps, with the
    /// identifiers of the receivers. Rare, it adds nothing to the size of the
    /// others.
    Identified(alloc::boxed::Box<(alloc::vec::Vec<InlineClaimPlan>, ReceiverIds<SessionId>)>),
}

impl InlineClaimPlans {
    /// The same claims, whose receivers have `ids`; so have those for which memory
    /// keeps the message, if there are any (`kept`).
    pub(super) fn with_identifiers(self, ids: Option<ReceiverIds<SessionId>>, kept: bool) -> Self {
        let Some(ids) = ids.filter(|_| kept || !self.is_empty()) else {
            return self;
        };
        let plans = match self {
            Self::None => alloc::vec::Vec::new(),
            Self::One(plan) => alloc::vec![plan],
            Self::Many(plans) => plans,
            Self::Identified(of) => of.0,
        };
        Self::Identified(alloc::boxed::Box::new((plans, ids)))
    }

    pub(super) fn identifiers(&self) -> Option<&ReceiverIds<SessionId>> {
        match self {
            Self::Identified(of) => Some(&of.1),
            _ => None,
        }
    }

    fn from_vec(plans: alloc::vec::Vec<InlineClaimPlan>) -> Self {
        match plans.len() {
            0 => Self::None,
            1 => Self::One(plans[0]),
            _ => Self::Many(plans),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    pub(super) fn as_slice(&self) -> &[InlineClaimPlan] {
        match self {
            Self::None => &[],
            Self::One(plan) => core::slice::from_ref(plan),
            Self::Many(plans) => plans,
            Self::Identified(of) => &of.0,
        }
    }
}

impl Owner {
    /// The copies of `publication` for those `selected`, one by one.
    pub(super) fn listed_targets(
        publication: PublicationId,
        selected: &routing::Selection,
    ) -> Result<TargetVec, Stop> {
        let mut targets = TargetVec::with_capacity(selected.len()).map_err(Stop::from)?;
        for target in receivers::listed(publication, selected.iter()) {
            targets.try_push(target).map_err(|_| IMPOSSIBLE)?;
        }
        Ok(targets)
    }

    /// The recipe of `admission`, whose targets are those `selected`, with the
    /// claims its commit makes.
    pub(super) fn admission_recipe(
        admission: AdmitPublication,
        selected: &routing::Selection,
        expiry: Option<MessageExpiry>,
        claims: &InlineClaimPlans,
    ) -> Result<Recipe, Stop> {
        if !admission.retain && expiry.is_none() {
            return Ok(match claims.as_slice() {
                [] => Recipe::AdmitPublication(admission),
                [only] => Recipe::ClaimedPublication(ClaimedPublication {
                    admission,
                    claim: only.claim(),
                }),
                plans => Recipe::MultiClaimedPublication(MultiClaimedPublication {
                    admission,
                    claims: Self::claims_of(plans)?,
                }),
            });
        }
        let retain_targets = if admission.retain {
            receivers::flags(selected.len(), selected.iter())?
        } else {
            RetainMask::EMPTY
        };
        let retained = RetainedPublication {
            admission,
            retain_targets,
        };
        let recipe = match expiry {
            Some(expiry) => Recipe::ExpiringPublication(ExpiringPublication {
                admission: ExpiringAdmission::Qos12(retained),
                expiry,
            }),
            None => Recipe::RetainedPublication(retained),
        };
        Self::with_claims(recipe, claims)
    }

    /// The command `inner`, whose commit makes `claims`.
    pub(super) fn with_claims(inner: Recipe, claims: &InlineClaimPlans) -> Result<Recipe, Stop> {
        Ok(if claims.is_empty() {
            inner
        } else {
            Recipe::WithClaims(WithClaims {
                inner: alloc::boxed::Box::new(inner),
                claims: Self::claims_of(claims.as_slice())?,
            })
        })
    }

    /// The claims that the commit of a message for `selected` makes, and the
    /// receivers without one. The message has `retain` and expires or not, and
    /// it counts for `bytes` beside the identifiers of a receiver.
    pub(super) fn plan_claims(
        &self,
        selected: &routing::Selection,
        kept: (bool, bool),
        bytes: u64,
    ) -> Result<(InlineClaimPlans, Option<alloc::boxed::Box<Unclaimed>>), Stop> {
        // A claim names its session, which has no other copy then.
        let ids = selected.identifiers_by_session()?;
        let of_ids = ids.as_ref().map_or(0, ReceiverIds::most_of_one) as u64;
        let (claims, unclaimed) = self.local_claims(selected, kept, bytes + of_ids);
        let in_memory = unclaimed.as_ref().is_some_and(|of| !of.kept.is_empty());
        Ok((claims.with_identifiers(ids, in_memory), unclaimed))
    }

    /// The inline claims the owner plans when it keeps its deliveries:
    /// the only target when it can be claimed or, with several targets,
    /// each one that can while the delivery table has a free row and the
    /// payload budget room for it; of a session with several copies none, since
    /// an operation claims one at most for each. For the others the message is stored, and
    /// memory keeps it if it can (`Self::plan_keep`). The rest read it from the
    /// store after the commit.
    fn local_claims(
        &self,
        selected: &routing::Selection,
        (retain, expires): (bool, bool),
        bytes: u64,
    ) -> (InlineClaimPlans, Option<alloc::boxed::Box<Unclaimed>>) {
        if selected.len() == 1
            && let Some(only) = selected.iter().next().copied()
            && let Some(place) = self.plan_inline_claim(only, bytes, expires)
        {
            let plan = InlineClaimPlan::new(0, &only, retain, place);
            return (InlineClaimPlans::One(plan), None);
        }
        if selected.len() == 0 || !self.inline_claims_globally_allowed() {
            return (InlineClaimPlans::None, Self::unclaimed_of(selected));
        }
        let mut remaining_slots = self.pubsub.free_rows();
        let mut running_bytes = self.pubsub.taken_bytes();
        let several = selected.len() > 1;
        let mut plans = alloc::vec::Vec::with_capacity(if several { selected.len() } else { 0 });
        let mut read = alloc::vec::Vec::new();
        let mut kept = alloc::vec::Vec::new();
        for (idx, target) in selected.iter().enumerate() {
            let room = remaining_slots > 0
                && self.pubsub.has_room(running_bytes, bytes)
                && !selected.has_another(idx);
            // The only target was refused its claim above.
            if room
                && several
                && let Ok(target_index) = u16::try_from(idx)
                && let Some(place) =
                    self.plan_inline_claim_target(*target, (running_bytes, bytes), expires)
            {
                plans.push(InlineClaimPlan::new(target_index, target, retain, place));
            } else if room
                && remaining_slots > crate::contract::pubsub::WORK_PAGE_LIMIT as usize
                && let Ok(target_index) = u32::try_from(idx)
                && let Some(behind) = self.plan_keep(*target, (running_bytes, bytes))
            {
                kept.push(Keep {
                    target_index,
                    target: target.session,
                    target_revision: target.revision,
                    qos: target.qos,
                    retain: retain && target.rap,
                    behind,
                });
            } else {
                read.push(FromStore::from(target));
                continue;
            }
            remaining_slots -= 1;
            running_bytes = running_bytes.saturating_add(bytes);
        }
        (
            InlineClaimPlans::from_vec(plans),
            Unclaimed::boxed(read, kept),
        )
    }

    /// Every selected target, which reads the message from the store after the
    /// commit; none when nothing is selected.
    pub(super) fn unclaimed_of(
        selected: &routing::Selection,
    ) -> Option<alloc::boxed::Box<Unclaimed>> {
        let read = selected.iter().map(FromStore::from).collect();
        Unclaimed::boxed(read, alloc::vec::Vec::new())
    }

    /// The claims of a recipe that names several inline claims.
    fn claims_of(plans: &[InlineClaimPlan]) -> Result<BoundedVec<InlineClaim>, Stop> {
        let mut claims = BoundedVec::with_capacity(plans.len())?;
        for plan in plans {
            claims.try_push(plan.claim()).map_err(|_| IMPOSSIBLE)?;
        }
        Ok(claims)
    }

    /// The command `operation` is given to the store: the copies of `message`,
    /// its topic, payload, expiry and properties, wait for its answer with their
    /// `claims`, and those `kept` in memory without one.
    pub(super) fn apply_claims(
        &mut self,
        operation: OperationId,
        publication: PublicationId,
        claims: InlineClaimPlans,
        kept: &[Keep],
        message: (
            SharedBytes,
            SharedBytes,
            Option<MessageExpiry>,
            Option<alloc::sync::Arc<PublishProperties>>,
        ),
    ) -> Result<(), CoreFault> {
        let (topic, payload, expiry, properties) = message;
        let properties = CopyProperties {
            message: properties,
            identifiers: claims.identifiers().cloned(),
            of_groups: 0,
        };
        for &keep in kept {
            self.apply_keep(
                operation,
                publication,
                keep,
                topic.clone(),
                payload.clone(),
                expiry,
                properties.of(keep.target),
            )?;
            // Its claim does not wait for the answer.
            if !keep.behind {
                self.push_inline_ready_target(keep.target);
            }
        }
        if let InlineClaimPlans::One(plan) = claims {
            let claim = plan.of(publication, operation);
            return self.apply_inline_claim_insert(
                claim,
                topic,
                payload,
                expiry,
                properties.message,
            );
        }
        for plan in claims.as_slice() {
            self.apply_inline_claim_insert(
                plan.of(publication, operation),
                topic.clone(),
                payload.clone(),
                expiry,
                properties.of(plan.target),
            )?;
        }
        Ok(())
    }

    /// What the answer of `operation` does to its claims.
    pub(super) fn plan_claims_answer(
        &self,
        operation: OperationId,
        committed: bool,
        draft: &mut Draft,
    ) -> Result<(), Stop> {
        draft.inline_outcome = self.plan_inline_claim_result(operation, committed, draft)?;
        Ok(())
    }
}
