//! Same bounded intent authority as the stores of the product; no source-session lifetime dependency.
use super::*;
use mqttiumd_contract::command::{Costs, InlineClaim, PayloadRef, Recipe, Target};
use mqttiumd_contract::subscription_id::ReceiverIds;
use mqttiumd_contract::wide::WideWill;
use mqttiumd_contract::will::{WillIntent, WillPublication, WillState};

pub(super) fn validate(state: &DurableState) -> Result<(), ReadError> {
    receipt_capacity(state, &[])?;
    let mut clients = BTreeSet::new();
    for (id, intent) in &state.wills {
        if intent.client_id.len() > mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES
            || intent.spec.topic.len() > mqttiumd_contract::will::MAX_WILL_TOPIC_BYTES
            || intent.spec.payload.len() > mqttiumd_contract::will::MAX_WILL_PAYLOAD_BYTES
        {
            return Err(ReadError::LimitExceeded);
        }
        if *id != intent.id
            || id.incarnation() != state.ledger.incarnation()
            || id.sequence().get() == 0
            || id.epoch().get() == 0
            || id.epoch() > state.ledger.last_opened()
            || intent.session.get() == 0
            || intent.session >= state.next_session
            || intent.client_id.is_empty()
            || intent.client_id.len() > mqttiumd_contract::session::MAX_SESSION_CLIENT_BYTES
            || intent.client_id.as_slice().contains(&0)
            || std::str::from_utf8(intent.client_id.as_slice()).is_err()
            || !clients.insert(intent.client_id.as_slice())
            || intent.spec.check().is_err()
        {
            return Err(ReadError::InvalidData);
        }
        if intent.state == WillState::Armed
            && !state.sessions.get(&intent.session).is_some_and(|s| {
                s.state == SessionState::Active
                    && s.opened_by == Some(*id)
                    && s.client_id == intent.client_id.as_slice()
                    && s.detached.is_none()
            })
        {
            return Err(ReadError::InvalidData);
        }
    }
    Ok(())
}
pub(super) fn page(
    state: &DurableState,
    after: Option<OperationId>,
    now: u64,
    limit: usize,
    budget: ReadBudget,
) -> Result<WillPage, ReadError> {
    validate(state)?;
    if limit == 0 || limit > budget.max_rows {
        return Err(ReadError::LimitExceeded);
    }
    let mut items = BoundedVec::with_capacity(limit).map_err(|_| ReadError::AllocationFailed)?;
    let mut meter = ReadMeter::new(budget);
    let mut more = false;
    for (id, intent) in &state.wills {
        if !intent.state.is_due(now) || after.is_some_and(|a| *id <= a) {
            continue;
        }
        let bytes = 128usize
            .checked_add(intent.client_id.len())
            .and_then(|n| n.checked_add(intent.spec.topic.len()))
            .and_then(|n| n.checked_add(intent.spec.payload.len()))
            .and_then(|n| n.checked_add(intent.spec.properties.message_len()))
            .ok_or(ReadError::LimitExceeded)?;
        if items.len() == limit || meter.ends_before(bytes) {
            more = true;
            break;
        }
        for field in [&intent.client_id, &intent.spec.topic, &intent.spec.payload] {
            budget.check_field(field.len())?;
        }
        meter.charge(bytes)?;
        items
            .try_push(intent.clone())
            .map_err(|_| ReadError::AllocationFailed)?;
    }
    let next = more
        .then(|| items.as_slice().last().map(|i| i.id))
        .flatten();
    let later = state
        .wills
        .values()
        .filter_map(|intent| match intent.state {
            WillState::Due(at) if at > now => Some(at),
            _ => None,
        });
    Ok(WillPage {
        items,
        next,
        next_due: later.min(),
    })
}

pub(super) fn of(state: &DurableState, client: &[u8]) -> Result<Option<WillIntent>, ReadError> {
    validate(state)?;
    let mut wills = state.wills.values();
    Ok(wills.find(|w| w.client_id.as_slice() == client).cloned())
}

pub(super) fn open(state: &mut DurableState, command: &SessionLifecycle) -> Guard<CommitFacts> {
    let failed = RejectReason::PreconditionFailed;
    let SessionAction::OpenWillAt {
        owner,
        client_id,
        expected,
        clean_start,
        expiry,
        now,
        will,
    } = &command.action
    else {
        return Err(failed);
    };
    let owner_bytes = owner.as_ref().map(SharedBytes::as_slice);
    if super::owner_mismatch(state, client_id.as_slice(), owner_bytes) {
        return Err(RejectReason::OwnerMismatch);
    }
    if let Some(spec) = will
        && (spec.topic.len() > state.limits.max_topic_bytes
            || spec.payload.len() > state.limits.max_payload_bytes)
    {
        return Err(failed);
    }
    let legacy = SessionLifecycle {
        operation: command.operation,
        action: SessionAction::OpenAt {
            client_id: client_id.clone(),
            expected: *expected,
            clean_start: *clean_start,
            expiry: *expiry,
            now: *now,
        },
    };
    let before = state.accounts;
    let facts = state.stage_session_owned(&legacy, owner_bytes)?;
    if let (Some(spec), CommitFacts::SessionLifecycle(SessionChange::Opened { session, .. })) =
        (will, facts)
    {
        // The deliveries of the session this one replaces have left.
        state.charge_after(
            &before,
            Accounts::will(will_content(spec, client_id, owner.as_ref())),
        )?;
        state.wills.insert(
            command.operation,
            WillIntent {
                id: command.operation,
                session,
                client_id: client_id.clone(),
                owner: owner.clone(),
                spec: spec.clone(),
                state: WillState::Armed,
            },
        );
    }
    Ok(facts)
}
pub(super) fn end(state: &mut DurableState, command: &SessionLifecycle) -> Guard<CommitFacts> {
    let failed = RejectReason::PreconditionFailed;
    let SessionAction::EndWill {
        guard,
        expiry,
        observed_at,
        publish,
    } = command.action
    else {
        return Err(failed);
    };
    let row = state
        .sessions
        .get(&guard.session)
        .filter(|s| s.state == SessionState::Active && s.detached.is_none())
        .ok_or(failed)?;
    if row.opened_by.is_none() || row.opened_by != guard.opened_by {
        return Err(failed);
    }
    if let Some(intent) = state.wills.get_mut(&guard.opened_by.ok_or(failed)?) {
        if intent.session != guard.session || intent.state != WillState::Armed {
            return Err(failed);
        }
        if publish {
            intent.state = WillState::Due(intent.spec.due(observed_at, expiry));
        } else {
            remove(state, guard.opened_by.ok_or(failed)?).ok_or(failed)?;
        }
    }
    state.stage_session(&SessionLifecycle {
        operation: command.operation,
        action: SessionAction::Detach {
            guard,
            expiry,
            observed_at,
        },
    })
}

/// The Will `id` leaves the state, and the account with it.
pub(super) fn remove(state: &mut DurableState, id: OperationId) -> Option<()> {
    let intent = state.wills.remove(&id)?;
    let content = will_content(&intent.spec, &intent.client_id, intent.owner.as_ref());
    state.accounts = state.accounts.released(Accounts::will(content))?;
    Some(())
}

/// The message of a Will, to however many targets.
pub(super) struct Message<'a> {
    operation: OperationId,
    will: OperationId,
    now: MessageTime,
    publication: PublicationId,
    route_revision: Revision,
    retain: bool,
    topic: &'a SharedBytes,
    payload: PayloadRef,
    costs: Costs,
    targets: Vec<(Target, bool)>,
    identifiers: Option<&'a ReceiverIds<u32>>,
    claims: &'a [InlineClaim],
}

impl<'a> Message<'a> {
    /// The Will that `recipe` publishes: None if it is not one's.
    pub(super) fn of(recipe: &'a Recipe) -> Option<Self> {
        Some(match recipe {
            Recipe::WithIdentifiers(value) => Self {
                identifiers: Some(&value.identifiers),
                ..Self::of(&value.inner)?
            },
            Recipe::WithClaims(value) => Self {
                claims: value.claims.as_slice(),
                ..Self::of(&value.inner)?
            },
            Recipe::WillPublication(value) => value.into(),
            Recipe::WideWill(value) => value.into(),
            _ => return None,
        })
    }
}

impl<'a> From<&'a WillPublication> for Message<'a> {
    fn from(value: &'a WillPublication) -> Self {
        Self {
            operation: value.operation,
            will: value.will,
            now: value.now,
            publication: value.publication,
            route_revision: value.route_revision,
            retain: value.live_retain.is_some(),
            topic: &value.topic,
            payload: value.payload,
            costs: value.costs,
            targets: admission::listed(value.targets.as_slice(), value.live_retain.as_ref()),
            identifiers: None,
            claims: &[],
        }
    }
}

impl<'a> From<&'a WideWill> for Message<'a> {
    fn from(value: &'a WideWill) -> Self {
        Self {
            operation: value.operation,
            will: value.will,
            now: value.now,
            publication: value.publication,
            route_revision: value.route_revision,
            retain: value.retain,
            topic: &value.message.topic,
            payload: value.message.payload,
            costs: value.message.costs,
            targets: admission::packed(value.publication, &value.message.targets),
            identifiers: None,
            claims: &[],
        }
    }
}

pub(super) fn publish(
    state: &mut DurableState,
    value: &Message<'_>,
    payload: Option<&SharedBytes>,
) -> Guard<CommitFacts> {
    let failed = RejectReason::PreconditionFailed;
    let intent = state.wills.get(&value.will).ok_or(failed)?;
    // A receiver gets the Will at most at the QoS its client asked for.
    if !intent.state.is_due(value.now.logical)
        || value
            .targets
            .iter()
            .any(|(target, _)| target.effective_qos > intent.spec.qos)
        || (value.retain && !intent.spec.retain)
        || (!value.retain && intent.spec.retain && !value.targets.is_empty())
        || *value.topic != intent.spec.topic
        || payload != Some(&intent.spec.payload)
        || value.payload.length.get() != intent.spec.payload.len() as u64
    {
        return Err(failed);
    }
    let source_session = intent.session;
    let source_client = intent.client_id.clone();
    let source_owner = intent.owner.clone();
    let qos = intent.spec.qos;
    let expiry = intent.lifetime(value.now);
    let properties = intent.spec.properties.message.clone();
    // The message takes the place its Will held.
    let before = Some(state.accounts);
    remove(state, value.will).ok_or(failed)?;
    state.stage_publication(
        Admission {
            expiry,
            properties: properties.as_ref(),
            operation: value.operation,
            request: None,
            will_source: Some((source_client.as_slice(), source_owner.as_ref())),
            before,
            publication: value.publication,
            source_session,
            source_revision: Revision::new(0),
            inbound: None,
            route_revision: value.route_revision,
            qos,
            // A refused retained Will writes no retained value.
            retain: value.retain,
            retained: value.retain,
            topic: value.topic,
            payload: value.payload,
            costs: value.costs,
            targets: value.targets.clone(),
            identifiers: value.identifiers,
            claims: value.claims,
            kept: Kept::Whole,
        },
        payload,
    )?;
    // It is due at its instant: the broker's time is no earlier from now on.
    if let Some(anchor) = state.session_clock.as_mut() {
        *anchor = anchor.at(value.now.logical).map_err(|_| failed)?;
    }
    Ok(CommitFacts::WillPublished {
        will: value.will,
        publication: value.publication,
    })
}

pub(super) fn receipt_capacity(state: &DurableState, receipt: &[u8]) -> Result<bool, ReadError> {
    let opening = |recipe: &[u8]| {
        (recipe.get(6) == Some(&8) && matches!(recipe.get(39), Some(5 | 7 | 8 | 9)))
            .then_some(recipe.len())
    };
    state
        .operations
        .values()
        .filter_map(|record| opening(&record.recipe))
        .fold(OpenReceipts::default(), OpenReceipts::and)
        .has_room(opening(receipt))
}
