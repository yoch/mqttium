//! The retained messages a subscription asks for, served with its SUBSCRIBE or
//! in pages. Nothing is kept beside the state: each command lists every node
//! of the topic tree that its filter reaches.
use super::*;
use mqttiumd_contract::access::AccessCheck;
use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::replay_page::{
    self, EMPTY_PAGE_NODE_BUDGET, InlineBounds, PAGE_NODE_BUDGET, ReplayPage,
};
use mqttiumd_contract::retained::ReplaySubscriptions;
use mqttiumd_contract::retained_trie::Node;

const FAILED: RejectReason = RejectReason::PreconditionFailed;

type Access<'a> = Option<&'a (dyn AccessCheck + Send + Sync)>;

/// A copy to queue: of which message, and at which QoS.
type CopyOf = (PublicationId, Qos);

fn levels(path: &[u8]) -> Vec<&[u8]> {
    path.split(|byte| *byte == b'/').collect()
}

/// Whether `filter` accepts each level of `path` and, if it does, whether the
/// whole filter matches it.
fn reaches(filter: &[u8], path: &[u8]) -> Option<bool> {
    if path.starts_with(b"$") && matches!(filter.first(), Some(b'+' | b'#')) {
        return None;
    }
    let mut accepted = levels(filter).into_iter();
    for level in levels(path) {
        match accepted.next() {
            Some(b"#") => return Some(true),
            Some(b"+") => {}
            Some(name) if name == level => {}
            _ => return None,
        }
    }
    Some(matches!(accepted.next(), None | Some(b"#")))
}

/// The nodes that `filter` reaches among the paths that begin a retained
/// topic, in the order of their levels.
fn nodes<'a>(state: &'a DurableState, filter: &[u8]) -> Vec<Node<'a, RetainedRecord>> {
    let mut paths: Vec<&[u8]> = Vec::new();
    for topic in state.retained.keys() {
        let ends = (0..=topic.len()).filter(|end| topic.get(*end).is_none_or(|b| *b == b'/'));
        paths.extend(ends.map(|end| &topic[..end]));
    }
    // The empty first level of `/x` has no path to name it.
    paths.retain(|path| !path.is_empty() && reaches(filter, path).is_some());
    paths.sort_by(|a, b| levels(a).cmp(&levels(b)));
    paths.dedup();
    let value = |path: &[u8]| {
        let matched = reaches(filter, path) == Some(true);
        state.retained.get(path).filter(|_| matched)
    };
    paths
        .into_iter()
        .map(|path| Node {
            path,
            value: value(path),
        })
        .collect()
}

/// Whether `session` gets a copy of the retained `value` of `topic`, for a
/// subscription with `options`, under the rights and the clock of the moment.
fn serves(
    state: &DurableState,
    session: SessionId,
    options: SubscriptionOptions,
    (topic, value): (&[u8], &RetainedRecord),
    observed: Option<MessageTime>,
    access: Access<'_>,
) -> Guard<bool> {
    let client = state.sessions.get(&session).ok_or(FAILED)?;
    if options.no_local() && value.producer_client_id == client.client_id {
        return Ok(false);
    }
    // The subscriber may read it and its producer may still write it
    // (`check_retain_source`, answered through `can_write`).
    if let Some(policy) = access
        && !(policy.can_read(client.owner.as_deref(), &client.client_id, topic)
            && policy.can_write(
                value.producer_owner.as_deref(),
                &value.producer_client_id,
                topic,
            ))
    {
        return Ok(false);
    }
    let publication = state.publications.get(&value.publication).ok_or(FAILED)?;
    match (publication.expiry, observed) {
        (None, _) => Ok(true),
        (Some(_), None) => Ok(false),
        (Some(expiry), Some(now)) => {
            let state = expiry.state(now).map_err(|_| FAILED)?;
            Ok(matches!(state, ExpiryState::Fresh { .. }))
        }
    }
}

/// What `copies` add to the accounts: each has a publication of its own, on
/// the payload it shares.
fn costs(state: &DurableState, copies: &[CopyOf]) -> Guard<Accounts> {
    let mut costs = Accounts {
        references: References::new(copies.len() as u64),
        ..Accounts::default()
    };
    for (version, _) in copies {
        let publication = state.publications.get(version).ok_or(FAILED)?;
        costs.publication_bytes += publication.own_bytes();
    }
    Ok(costs)
}

/// Queues `copies` for `session`, already charged, from the identity `first`
/// on; returns how many are above QoS 0.
fn queue(
    state: &mut DurableState,
    copies: &[CopyOf],
    first: PublicationId,
    operation: OperationId,
    (session, session_revision): (SessionId, Revision),
    order_rev: Revision,
) -> Guard<u32> {
    for (index, (version, qos)) in (0u64..).zip(copies) {
        let sequence = first.sequence().get().checked_add(index).ok_or(FAILED)?;
        let publication = PublicationId::new(
            first.incarnation(),
            first.epoch(),
            first.owner(),
            PublicationSeq::new(sequence),
        );
        let mut copy = state.publications.get(version).ok_or(FAILED)?.clone();
        copy.operation = operation;
        copy.retained_version = Some(*version);
        copy.retain = true;
        let payload = state.payloads.get_mut(&copy.payload).ok_or(FAILED)?;
        payload.references = payload.references.checked_add(1).ok_or(FAILED)?;
        let delivery = DeliveryId {
            publication,
            index: 0,
        };
        let obligation = ObligationRecord {
            retain: true,
            target: session,
            target_revision: session_revision,
            qos: *qos,
            cause: DeliveryCause::RetainedReplay,
            phase: ObligationPhase::Pending,
            order_rev,
        };
        if state.publications.insert(publication, copy).is_some()
            || state.obligations.insert(delivery, obligation).is_some()
        {
            return Err(FAILED);
        }
    }
    let above = copies.iter().filter(|(_, qos)| *qos != Qos::AtMostOnce);
    u32::try_from(above.count()).map_err(|_| FAILED)
}

pub(super) fn subscribe(
    state: &mut DurableState,
    command: &ReplaySubscriptions,
    observed: Option<MessageTime>,
    access: Access<'_>,
    bounds: InlineBounds,
) -> Guard<CommitFacts> {
    let update = &command.update;
    let session = update.session;
    let before = state.accounts;
    if let Some(now) = observed {
        check_message_observation(state, now).map_err(|_| FAILED)?;
    }
    state.active_session(session, update.session_revision)?;
    retained_memory::validate(state, ReadBudget::complete()).map_err(|_| FAILED)?;
    let changes = update.changes.as_slice();
    let replays = replay_page::replays(changes, |filter| {
        Guard::Ok(subscription(state, session, filter.as_slice()).is_some())
    })?;
    let asked: Vec<_> = changes
        .iter()
        .zip(&replays)
        .filter_map(|(change, granted)| granted.map(|granted| (change, granted)))
        .collect();
    let walks: Vec<_> = asked
        .iter()
        .map(|(change, _)| nodes(state, change.topic.as_slice()).into_iter())
        .collect();
    let replaying = frontier(state, session).is_some();
    let copies = match replay_page::inline(walks, bounds, replaying) {
        None if bounds == InlineBounds::UNTIL_THE_CORE_ASKS_FOR_PAGES => {
            return Err(RejectReason::CapacityExceeded(Resource::References));
        }
        None => None,
        Some(found) => {
            let mut copies = Vec::new();
            for message in found {
                let (change, granted) = asked[message.walk];
                let retained = (message.topic, message.value);
                if serves(state, session, change.options, retained, observed, access)? {
                    let version = message.value.publication;
                    let qos = state.publications.get(&version).ok_or(FAILED)?.qos;
                    copies.push((version, qos.min(granted)));
                }
            }
            Some(copies)
        }
    };
    let mut facts = state.stage_updates(update)?;
    let CommitFacts::SubscriptionsChanged {
        replayed,
        replayed_qos0,
        cutoff_rev,
        ..
    } = &mut facts
    else {
        return Err(FAILED);
    };
    let revision = commit_revision(state);
    let Some(copies) = copies else {
        for (change, replay) in changes.iter().zip(&replays) {
            let filter = change.topic.as_slice();
            if replay.is_some() || change.granted.is_none() {
                stop(state, session, filter);
            }
            if replay.is_some() {
                let stream = ReplayStreamRecord {
                    cutoff_rev: revision,
                    after_topic: None,
                };
                let key = (session, filter.to_vec());
                state.replay_streams.insert(key, stream);
            }
        }
        *cutoff_rev = Some(revision);
        return Ok(facts);
    };
    for (change, _) in asked {
        stop(state, session, change.topic.as_slice());
    }
    state.charge_after(&before, costs(state, &copies)?)?;
    *replayed = queue(
        state,
        &copies,
        command.first_publication,
        update.operation,
        (session, update.session_revision),
        revision,
    )?;
    let published_at_qos0 = copies.iter().filter(|(version, _)| {
        let source = state.publications.get(version);
        source.is_some_and(|source| source.qos == Qos::AtMostOnce)
    });
    *replayed_qos0 = u32::try_from(published_at_qos0.count()).map_err(|_| FAILED)?;
    Ok(facts)
}

/// Serves the next page of the replay of one filter: the first of its session,
/// the only one that has gone on from its beginning.
pub(super) fn page(
    state: &mut DurableState,
    command: &ReplayPage,
    access: Access<'_>,
) -> Guard<CommitFacts> {
    let session = command.session;
    let filter = command.filter.as_slice();
    check_message_observation(state, command.observed).map_err(|_| FAILED)?;
    state.active_session(session, command.session_revision)?;
    retained_memory::validate(state, ReadBudget::complete()).map_err(|_| FAILED)?;
    if first(state, session) != Some((command.expected_cutoff_rev, filter)) {
        return Err(FAILED);
    }
    let key = (session, filter.to_vec());
    let stream = state.replay_streams.get(&key).ok_or(FAILED)?.clone();
    // As the subscription is now.
    let &RouteTarget { qos, options, .. } = subscription(state, session, filter).ok_or(FAILED)?;

    let mut ahead = nodes(state, filter);
    if let Some(after) = &stream.after_topic {
        ahead.retain(|node| levels(node.path) > levels(after));
    }
    let mut copies: Vec<CopyOf> = Vec::new();
    let mut visited = 0;
    while visited < ahead.len() && copies.len() < usize::from(command.limit) {
        let most = if copies.is_empty() {
            EMPTY_PAGE_NODE_BUDGET
        } else {
            PAGE_NODE_BUDGET
        };
        if visited >= most as usize {
            break;
        }
        let node = &ahead[visited];
        visited += 1;
        let Some(value) = node.value else { continue };
        let retained = (node.path, value);
        let observed = Some(command.observed);
        if value.stored_rev <= stream.cutoff_rev
            && serves(state, session, options, retained, observed, access)?
        {
            let version = state.publications.get(&value.publication).ok_or(FAILED)?;
            copies.push((value.publication, version.qos.min(qos)));
        }
    }
    let exhausted = visited == ahead.len();
    let last = (!exhausted).then(|| ahead[visited - 1].path.to_vec());

    let before = state.accounts;
    state.accounts.publication_bytes -= stream.own_bytes();
    state.charge_after(&before, Accounts::RECEIPT)?;
    let mut costs = costs(state, &copies)?;
    costs.publication_bytes += last.as_ref().map_or(0, Vec::len) as u64;
    if let Err(full) = state.charge_after(&before, costs) {
        // The room that this session waits for may be held by what waits for
        // the end of its replay: one message goes above the limits, unless a
        // copy it has gives its place back when it leaves.
        if command.limit > 1 || has_a_copy(state, session, command.observed)? {
            return Err(full);
        }
        let held = &mut state.accounts;
        held.publication_bytes += costs.publication_bytes;
        held.references = References::new(held.references.get() + costs.references.get());
    }
    let replayed = queue(
        state,
        &copies,
        command.first_publication,
        command.operation,
        (session, command.session_revision),
        stream.cutoff_rev,
    )?;
    if exhausted {
        state.replay_streams.remove(&key);
    } else {
        let stream = state.replay_streams.get_mut(&key).ok_or(FAILED)?;
        stream.after_topic = last;
    }
    Ok(CommitFacts::ReplayPageServed {
        session,
        served: u32::try_from(copies.len()).map_err(|_| FAILED)?,
        replayed,
        exhausted,
    })
}

/// Whether `session` has a copy of a replay, expired or not. One of an unknown
/// age that is not started does not count: it stays as long as the session.
fn has_a_copy(state: &DurableState, session: SessionId, now: MessageTime) -> Guard<bool> {
    for (delivery, record) in &state.obligations {
        if record.target != session || record.cause != DeliveryCause::RetainedReplay {
            continue;
        }
        let publication = state.publications.get(&delivery.publication);
        let expiry = publication.ok_or(FAILED)?.expiry;
        let stays =
            expiry.is_some_and(|e| matches!(e.state(now), Ok(ExpiryState::TemporalUncertain)));
        if !stays || state.outbound.get(delivery).is_some_and(|c| c.started) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn subscription<'a>(
    state: &'a DurableState,
    session: SessionId,
    filter: &[u8],
) -> Option<&'a RouteTarget> {
    let targets = state.routes.get(filter)?;
    targets.iter().find(|target| target.session == session)
}

/// The cut-off and the filter of the replay of `session` that is served next.
fn first(state: &DurableState, session: SessionId) -> Option<(Revision, &[u8])> {
    let streams = state.replay_streams.iter();
    streams
        .filter(|((of, _), _)| *of == session)
        .map(|((_, filter), stream)| (stream.cutoff_rev, filter.as_slice()))
        .min()
}

/// The cut-off of the oldest replay of `session` under way: the work committed
/// after it waits for its end.
pub(super) fn frontier(state: &DurableState, session: SessionId) -> Option<Revision> {
    first(state, session).map(|(cutoff, _)| cutoff)
}

/// The replay of `filter` ends, if one is under way.
pub(super) fn stop(state: &mut DurableState, session: SessionId, filter: &[u8]) {
    if let Some(stream) = state.replay_streams.remove(&(session, filter.to_vec())) {
        state.accounts.publication_bytes -= stream.own_bytes();
    }
}

/// Every replay of `session` ends.
pub(super) fn stop_all(state: &mut DurableState, session: SessionId) {
    let accounts = &mut state.accounts;
    state.replay_streams.retain(|(of, _), stream| {
        let ends = *of == session;
        if ends {
            accounts.publication_bytes -= stream.own_bytes();
        }
        !ends
    });
}

/// A replay ends with its subscription, and started with a commit. The first
/// of its session alone has served pages.
pub(super) fn validate(state: &DurableState) -> Result<(), ReadError> {
    for ((session, filter), stream) in &state.replay_streams {
        let place = Some((stream.cutoff_rev, filter.as_slice()));
        if subscription(state, *session, filter).is_none()
            || stream.cutoff_rev.get() > state.revision
            || (stream.after_topic.is_some() && first(state, *session) != place)
        {
            return Err(ReadError::InvalidData);
        }
    }
    Ok(())
}
