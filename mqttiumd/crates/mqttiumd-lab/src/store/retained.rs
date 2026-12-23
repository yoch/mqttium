//! Bounded retained ownership for the deterministic store.
use super::*;
use mqttiumd_contract::command::LAST_KIND;
use mqttiumd_contract::retained::MAX_REPLAYS;
use mqttiumd_contract::wide_receipt::{WideReceipt, WideSource};

#[derive(Clone, Copy)]
pub(super) struct IdentityBounds {
    pub first: PublicationId,
    pub last: PublicationId,
    pub payload: Option<PayloadId>,
}
pub(super) fn bounds(recipe: &Recipe) -> Result<Option<IdentityBounds>, ReadError> {
    let one = |p, payload| {
        Some(IdentityBounds {
            first: p,
            last: p,
            payload: Some(payload),
        })
    };
    if let Some(wide) = recipe.wide() {
        return Ok(one(wide.publication(), wide.message().payload.id));
    }
    if let Recipe::WillPublication(a) = recipe {
        return Ok(one(a.publication, a.payload.id));
    }
    if let Some(a) = recipe.admission() {
        return Ok(one(a.publication, a.payload.id));
    }
    if let Some(a) = recipe.retained_qos0() {
        return Ok(one(a.publication, a.payload.id));
    }
    // The identities a replay reserves for the copies it may make.
    let (first, count) = if let Some(a) = recipe.replay_subscriptions() {
        (a.first_publication, MAX_REPLAYS as u64)
    } else if let Recipe::ReplayPage(a) = recipe {
        (a.first_publication, u64::from(a.limit))
    } else {
        return Ok(None);
    };
    let last = first.sequence().get().checked_add(count - 1);
    Ok(Some(IdentityBounds {
        first,
        last: PublicationId::new(
            first.incarnation(),
            first.epoch(),
            first.owner(),
            PublicationSeq::new(last.ok_or(ReadError::InvalidData)?),
        ),
        payload: None,
    }))
}
pub(super) fn receipt_bounds(
    operation: OperationId,
    record: &OperationRecord,
) -> Result<Option<IdentityBounds>, ReadError> {
    // A replay burns its entire reserved causal range even when the
    // business decision is refused. Its receipt is the witness until the
    // compact publication frontier covers the range before physical deletion.
    if matches!(record.decision, Decision::Rejected(_))
        && !matches!(record.recipe.get(6), Some(12 | 14 | 29))
    {
        return Ok(None);
    }
    let unread = |error| match error {
        RecipeError::AllocationFailed => ReadError::AllocationFailed,
        RecipeError::TooManyTargets { .. } | RecipeError::TopicTooLong(_) => {
            ReadError::LimitExceeded
        }
        _ => ReadError::InvalidData,
    };
    if WideReceipt::begins(&record.recipe) {
        let receipt = WideReceipt::decode(&record.recipe, STORED_TOPIC_BYTES).map_err(unread)?;
        let (publication, source) = match record.decision {
            Decision::Committed(CommitFacts::PublicationAdmitted {
                publication,
                exchange,
            }) => (publication, WideSource::Exchange(exchange)),
            Decision::Committed(
                CommitFacts::RetainedQos0Stored { publication }
                | CommitFacts::RetainedQos0Short { publication, .. },
            ) => (publication, WideSource::RetainedQos0),
            Decision::Committed(CommitFacts::WillPublished { will, publication }) => {
                (publication, WideSource::Will(will))
            }
            _ => return Err(ReadError::InvalidData),
        };
        let bounds = IdentityBounds {
            first: receipt.publication,
            last: receipt.publication,
            payload: Some(receipt.payload),
        };
        let valid = (receipt.operation, receipt.publication, receipt.source)
            == (operation, publication, source);
        return in_the_scope_of(operation, bounds, valid);
    }
    let recipe = Recipe::decode_up_to(
        LAST_KIND,
        &record.recipe,
        STORED_TARGETS,
        STORED_TOPIC_BYTES,
    )
    .map_err(unread)?;
    // The recipe of a wide publication is not kept.
    if recipe.operation() != operation || recipe.is_wide() {
        return Err(ReadError::InvalidData);
    }
    let Some(bounds) = bounds(&recipe)? else {
        return Ok(None);
    };
    let valid = match record.decision {
        Decision::Rejected(_) => bounds.payload.is_none(),
        Decision::Committed(CommitFacts::WillPublished { will, publication }) => {
            matches!(&recipe,Recipe::WillPublication(a) if a.will==will && a.publication==publication)
        }
        Decision::Committed(CommitFacts::PublicationAdmitted {
            publication,
            exchange,
        }) => recipe
            .admission()
            .is_some_and(|a| a.publication == publication && a.source.exchange == exchange),
        Decision::Committed(
            CommitFacts::RetainedQos0Stored { publication }
            | CommitFacts::RetainedQos0Short { publication, .. },
        ) => recipe
            .retained_qos0()
            .is_some_and(|a| a.publication == publication),
        Decision::Committed(CommitFacts::SubscriptionsChanged { session, .. }) => recipe
            .replay_subscriptions()
            .is_some_and(|a| a.update.session == session),
        Decision::Committed(CommitFacts::ReplayPageServed { session, .. }) => {
            matches!(&recipe, Recipe::ReplayPage(a) if a.session == session)
        }
        _ => false,
    };
    in_the_scope_of(operation, bounds, valid)
}

/// The identities a receipt speaks of belong to the origin of its operation.
fn in_the_scope_of(
    operation: OperationId,
    bounds: IdentityBounds,
    valid: bool,
) -> Result<Option<IdentityBounds>, ReadError> {
    let scope = |p: PublicationId| {
        (p.incarnation(), p.epoch(), p.owner())
            == (
                operation.incarnation(),
                operation.epoch(),
                operation.owner(),
            )
    };
    if !valid
        || !scope(bounds.first)
        || !scope(bounds.last)
        || bounds.payload.is_some_and(|p| {
            (p.incarnation(), p.epoch(), p.owner())
                != (
                    operation.incarnation(),
                    operation.epoch(),
                    operation.owner(),
                )
        })
    {
        return Err(ReadError::InvalidData);
    }
    Ok(Some(bounds))
}
pub(super) fn identity_was_used(state: &DurableState, recipe: &Recipe) -> Result<bool, ReadError> {
    let Some(incoming) = bounds(recipe)? else {
        return Ok(false);
    };
    let operation = recipe.operation();
    if state
        .receipt_frontiers
        .get(&ReceiptOrigin::of(operation))
        .is_some_and(|c| {
            incoming.first.sequence() <= c.publication_through
                || incoming
                    .payload
                    .is_some_and(|p| p.sequence() <= c.payload_through)
        })
    {
        return Ok(true);
    }
    if state
        .publications
        .range(incoming.first..=incoming.last)
        .next()
        .is_some()
        || incoming.payload.is_some_and(|p| {
            state.payloads.contains_key(&p) || state.publications.values().any(|r| r.payload == p)
        })
    {
        return Ok(true);
    }
    let id = |seq| {
        OperationId::new(
            operation.incarnation(),
            operation.epoch(),
            operation.owner(),
            OperationSeq::new(seq),
        )
    };
    let mut meter = ReadMeter::new(ReadBudget::complete());
    for (op, record) in state.operations.range(id(0)..=id(u64::MAX)) {
        meter.field(record.recipe.len(), ReadBudget::complete().max_field_bytes)?;
        meter.charge(
            256usize
                .checked_add(record.recipe.len())
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        if let Some(old) = receipt_bounds(*op, record)?
            && (incoming.first <= old.last && old.first <= incoming.last
                || incoming.payload.is_some() && incoming.payload == old.payload)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn validate(state: &DurableState, budget: ReadBudget) -> Result<(), ReadError> {
    let mut meter = ReadMeter::new(budget);
    for (topic, record) in &state.retained {
        meter.field(topic.len(), STORED_TOPIC_BYTES)?;
        meter.field(record.producer_client_id.len(), MAX_CLIENT_ID_BYTES)?;
        meter.charge(
            256usize
                .checked_add(topic.len())
                .and_then(|n| n.checked_add(record.producer_client_id.len()))
                .and_then(|n| n.checked_add(record.producer_owner.as_ref().map_or(0, Vec::len)))
                .ok_or(ReadError::LimitExceeded)?,
        )?;
        let publication = state
            .publications
            .get(&record.publication)
            .ok_or(ReadError::InvalidData)?;
        if let Some(expiry) = publication.expiry {
            if expiry.observed.domain == [0; 32] {
                return Err(ReadError::InvalidData);
            }
            expiry.deadline().map_err(|_| ReadError::InvalidData)?;
        }
        let payload = state
            .payloads
            .get(&publication.payload)
            .ok_or(ReadError::InvalidData)?;
        if topic.is_empty()
            || topic.contains(&0)
            || std::str::from_utf8(topic).is_err()
            || topic.iter().any(|b| matches!(*b, b'+' | b'#'))
            || record.producer_client_id.is_empty()
            || record.producer_client_id.contains(&0)
            || std::str::from_utf8(&record.producer_client_id).is_err()
            || publication.topic != *topic
            || !publication.retain
            || publication.retained_version.is_some()
            || payload.bytes.is_empty()
            || payload.references == 0
        {
            return Err(ReadError::InvalidData);
        }
        if payload.bytes.len() > STORED_PAYLOAD_BYTES {
            return Err(ReadError::LimitExceeded);
        }
    }
    Ok(())
}

/// The retained value of `topic` leaves for one whose content takes `new`
/// bytes, or for none.
pub(super) fn prepare_mutation(
    state: &mut DurableState,
    before: &Accounts,
    topic: &[u8],
    new: Option<u64>,
) -> Guard<()> {
    validate(state, ReadBudget::complete()).map_err(|_| RejectReason::PreconditionFailed)?;
    if let Some(old) = state.retained.get(topic) {
        release(state, topic, old.publication)?;
    }
    new.map_or(Ok(()), |new| {
        state.charge_after(before, Accounts::retained(new))
    })
}
pub(super) fn install(
    state: &mut DurableState,
    topic: &[u8],
    publication: PublicationId,
    source: SessionId,
    will_source: Option<(&[u8], Option<&SharedBytes>)>,
) -> Guard<()> {
    // The producer's owner is copied here, at the retained write only.
    let (client, owner) = if let Some((client, owner)) = will_source {
        (
            client.to_vec(),
            owner.map(|owner| owner.as_slice().to_vec()),
        )
    } else {
        let row = state
            .sessions
            .get(&source)
            .ok_or(RejectReason::PreconditionFailed)?;
        (row.client_id.clone(), row.owner.clone())
    };
    if client.is_empty() || client.contains(&0) || std::str::from_utf8(&client).is_err() {
        return Err(RejectReason::PreconditionFailed);
    }
    state.retained.insert(
        topic.to_vec(),
        RetainedRecord {
            publication,
            stored_rev: commit_revision(state),
            producer_client_id: client,
            producer_owner: owner,
        },
    );
    Ok(())
}

pub(super) fn release(
    state: &mut DurableState,
    topic: &[u8],
    publication: PublicationId,
) -> Guard<()> {
    let failed = RejectReason::PreconditionFailed;
    if state
        .retained
        .get(topic)
        .is_none_or(|row| row.publication != publication)
    {
        return Err(failed);
    }
    if let Some(old) = state.retained.remove(topic) {
        let row = state.publications.get(&old.publication).ok_or(failed)?;
        let payload = state.payloads.get(&row.payload).ok_or(failed)?;
        let content = payload.bytes.len() as u64 + row.own_bytes();
        state.accounts = state
            .accounts
            .released(Accounts::retained(content))
            .ok_or(failed)?;
        state.release_reference(old.publication).ok_or(failed)?;
        state.discard_completed_publication(old.publication);
    }
    Ok(())
}
