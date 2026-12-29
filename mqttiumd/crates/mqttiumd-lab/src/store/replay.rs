//! The retained messages a subscription asks for, served in pages. Nothing is
//! kept beside the state: each command lists every node of the topic tree that
//! its filter reaches.
use super::*;
use mqttiumd_contract::access::AccessCheck;
use mqttiumd_contract::command::DeliveryCause;
use mqttiumd_contract::outcome::OpenedReplays;
use mqttiumd_contract::pubsub::MAX_FILTERS;
use mqttiumd_contract::replay_page::{
    self, EMPTY_PAGE_NODE_BUDGET, OPENING_NODE_BUDGET, PAGE_NODE_BUDGET, ReplayPage,
};
use mqttiumd_contract::retained_trie::Node;
use mqttiumd_contract::subscription_id::{SubscriptionId, SubscriptionIds};

const FAILED: RejectReason = RejectReason::PreconditionFailed;

type Access<'a> = Option<&'a (dyn AccessCheck + Send + Sync)>;

/// A copy to queue: of which message, at which QoS, and with the identifier of
/// the subscription that asks for it.
type CopyOf = (PublicationId, Qos, Option<SubscriptionId>);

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

/// The nodes that `filter` reaches among the paths that begin a topic of
/// `values`, in the order of their levels. A topic may have none.
fn nodes<'a>(
    values: &BTreeMap<&'a [u8], Option<&'a RetainedRecord>>,
    filter: &[u8],
) -> Vec<Node<'a, RetainedRecord>> {
    let mut paths: Vec<&[u8]> = Vec::new();
    for topic in values.keys() {
        let ends = (0..=topic.len()).filter(|end| topic.get(*end).is_none_or(|b| *b == b'/'));
        paths.extend(ends.map(|end| &topic[..end]));
    }
    // The empty first level of `/x` has no path to name it.
    paths.retain(|path| !path.is_empty() && reaches(filter, path).is_some());
    paths.sort_by(|a, b| levels(a).cmp(&levels(b)));
    paths.dedup();
    let value = |path: &[u8]| {
        let matched = reaches(filter, path) == Some(true);
        values.get(path).copied().flatten().filter(|_| matched)
    };
    paths
        .into_iter()
        .map(|path| Node {
            path,
            value: value(path),
        })
        .collect()
}

/// What each topic had at `cutoff`, those with a later value alone included.
fn retained_at(state: &DurableState, cutoff: Revision) -> BTreeMap<&[u8], Option<&RetainedRecord>> {
    let present = (state.retained.iter()).map(|(topic, value)| (topic.as_slice(), value, true));
    let before =
        (state.kept.iter()).map(|(end, row)| (row.topic.as_slice(), &row.value, *end > cutoff));
    let mut values = BTreeMap::new();
    for (topic, value, lasted) in present.chain(before) {
        let had = values.entry(topic).or_insert(None);
        if lasted && value.stored_rev <= cutoff {
            *had = Some(value);
        }
    }
    values
}

/// Whether `session` gets a copy of the retained `value` of `topic`, for a
/// subscription with `options`, under the rights and the clock of the moment.
fn serves(
    state: &DurableState,
    session: SessionId,
    options: SubscriptionOptions,
    (topic, value): (&[u8], &RetainedRecord),
    observed: MessageTime,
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
    let expiry = publication.expiry;
    Ok(expiry.is_none_or(|expiry| expiry.state(observed) != ExpiryState::Expired))
}

/// What `copies` add to the accounts: each has a publication of its own, on
/// the payload it shares. The accounts have not the payload that a kept value
/// alone holds.
fn costs(state: &DurableState, copies: &[CopyOf]) -> Guard<Accounts> {
    let mut costs = Accounts {
        references: References::new(copies.len() as u64),
        ..Accounts::default()
    };
    for (version, _, id) in copies {
        let publication = state.publications.get(version).ok_or(FAILED)?;
        let ids = id.map(SubscriptionIds::one);
        costs.publication_bytes += publication.own_bytes() + own_bytes(ids.as_ref());
        let payload = state.payloads.get(&publication.payload).ok_or(FAILED)?;
        if payload.references == u64::from(state.keeps_payload(publication.payload)) {
            costs.payloads += 1;
            let bytes = costs.payload_bytes.get() + payload.bytes.len() as u64;
            costs.payload_bytes = PayloadBytes::new(bytes);
        }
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
    for (index, (version, qos, id)) in (0u64..).zip(copies) {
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
        let ids = id.map(|id| (delivery, SubscriptionIds::one(id)));
        state.identifiers.extend(ids);
        if state.publications.insert(publication, copy).is_some()
            || state.obligations.insert(delivery, obligation).is_some()
        {
            return Err(FAILED);
        }
    }
    let above = copies.iter().filter(|(_, qos, _)| *qos != Qos::AtMostOnce);
    u32::try_from(above.count()).map_err(|_| FAILED)
}

/// The changes of the subscriptions of `session` that open a replay: those that
/// are owed the retained messages, and that one matches among the first nodes
/// their filter reaches. No more are open than there may be subscriptions.
pub(super) fn opened(
    state: &DurableState,
    session: SessionId,
    changes: &[GrantedSubscriptionChange],
) -> Guard<u8> {
    let owed = replay_page::replays(changes, |filter| {
        Guard::Ok(subscription(state, session, filter.as_slice()).is_some())
    })?;
    let mut opened = 0u8;
    let present = (state.retained.iter())
        .map(|(topic, value)| (topic.as_slice(), Some(value)))
        .collect();
    for (at, (change, owed)) in changes.iter().zip(&owed).enumerate() {
        let reached = nodes(&present, change.topic.as_slice());
        let first = &reached[..reached.len().min(OPENING_NODE_BUDGET)];
        if owed.is_some()
            && (first.len() == OPENING_NODE_BUDGET || first.iter().any(|node| node.value.is_some()))
        {
            opened |= 1 << at;
        }
    }
    let more = opened.count_ones() as usize;
    let own = (state.replay_streams.keys()).filter(|(of, ..)| *of == session);
    if more > 0
        && (state.replay_streams.len() + more > state.limits.max_subscriptions
            || own.count() + more > state.limits.max_subscriptions_per_session)
    {
        return Err(RejectReason::CapacityExceeded(Resource::References));
    }
    Ok(opened)
}

/// The change `at` of the subscriptions of `session` is made: it ends the
/// replays of a filter it removes, and opens its own if it does.
pub(super) fn change(
    state: &mut DurableState,
    session: SessionId,
    (at, change): (u8, &GrantedSubscriptionChange),
    opens: bool,
) {
    match change.granted {
        None => stop(state, session, Some(&change.topic)),
        Some(qos) if opens => {
            let stream = ReplayStreamRecord {
                filter: change.topic.clone(),
                qos,
                options: change.options,
                identifier: change.identifier,
                after_topic: None,
            };
            let key = (session, commit_revision(state), at);
            state.replay_streams.insert(key, stream);
        }
        Some(_) => {}
    }
}

/// What a commit says of the replays that it opened.
pub(super) fn opened_facts(state: &DurableState, changes: u8) -> Option<OpenedReplays> {
    let cutoff = commit_revision(state);
    (changes != 0).then_some(OpenedReplays { cutoff, changes })
}

/// Serves the next page of a replay: the first of its session, the only one
/// that has gone on from its beginning.
pub(super) fn page(
    state: &mut DurableState,
    command: &ReplayPage,
    access: Access<'_>,
) -> Guard<CommitFacts> {
    let session = command.session;
    state.active_session(session, command.session_revision)?;
    retained_memory::validate(state, ReadBudget::complete()).map_err(|_| FAILED)?;
    let key = (session, command.cutoff, command.change);
    if first(state, session) != Some(key) {
        return Err(FAILED);
    }
    let stream = state.replay_streams.get(&key).ok_or(FAILED)?.clone();

    let mut ahead = nodes(
        &retained_at(state, command.cutoff),
        stream.filter.as_slice(),
    );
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
        if serves(
            state,
            session,
            stream.options,
            retained,
            command.observed,
            access,
        )? {
            let version = state.publications.get(&value.publication).ok_or(FAILED)?;
            let qos = version.qos.min(stream.qos);
            copies.push((value.publication, qos, stream.identifier));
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
        if command.limit > 1 || has_a_copy(state, session) {
            return Err(full);
        }
        state.accounts = state.accounts.with(costs).map_err(|_| full)?;
    }
    let replayed = queue(
        state,
        &copies,
        command.first_publication,
        command.operation,
        (session, command.session_revision),
        command.cutoff,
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

/// Whether `session` has a copy of a replay, expired or not.
fn has_a_copy(state: &DurableState, session: SessionId) -> bool {
    let mut copies = state.obligations.values();
    copies.any(|copy| copy.target == session && copy.cause == DeliveryCause::RetainedReplay)
}

fn subscription<'a>(
    state: &'a DurableState,
    session: SessionId,
    filter: &[u8],
) -> Option<&'a RouteTarget> {
    let targets = state.routes.get(filter)?;
    targets.iter().find(|target| target.session == session)
}

/// The replay of `session` that is served next.
fn first(state: &DurableState, session: SessionId) -> Option<(SessionId, Revision, u8)> {
    let mut streams = state.replay_streams.keys();
    streams.find(|(of, ..)| *of == session).copied()
}

/// The cut-off of the oldest replay of `session` under way: the work committed
/// after it waits for its end.
pub(super) fn frontier(state: &DurableState, session: SessionId) -> Option<Revision> {
    first(state, session).map(|(_, cutoff, _)| cutoff)
}

/// The replays of `session` end, those of `filter` alone if there is one.
pub(super) fn stop(state: &mut DurableState, session: SessionId, filter: Option<&SharedBytes>) {
    let accounts = &mut state.accounts;
    state.replay_streams.retain(|(of, ..), stream| {
        let ends = *of == session && filter.is_none_or(|filter| stream.filter == *filter);
        if ends {
            accounts.publication_bytes -= stream.own_bytes();
        }
        !ends
    });
}

/// Whether a replay under way has its cut-off between `stored` and `end`.
fn owed(state: &DurableState, stored: Revision, end: Revision) -> bool {
    let mut cutoffs = state.replay_streams.keys().map(|(_, cutoff, _)| *cutoff);
    cutoffs.any(|cutoff| stored <= cutoff && cutoff < end)
}

/// The retained value `old` of `topic`, still among the accounts of the
/// messages, is kept if a replay under way owes it.
pub(super) fn keep(state: &mut DurableState, topic: &[u8], old: &RetainedRecord) -> Guard<()> {
    let end = commit_revision(state);
    if !owed(state, old.stored_rev, end) {
        return Ok(());
    }
    let row = state.publications.get(&old.publication).ok_or(FAILED)?;
    let payload = state.payloads.get_mut(&row.payload).ok_or(FAILED)?;
    payload.references += 1;
    let accounts = old.kept_accounts(payload.bytes.len() as u64 + row.own_bytes());
    state.accounts = state.accounts.with(accounts).map_err(|_| FAILED)?;
    let topic = SharedBytes::copy_from(topic, STORED_TOPIC_BYTES).map_err(|_| FAILED)?;
    let value = old.clone();
    state.kept.insert(end, KeptRecord { topic, value });
    Ok(())
}

/// The kept values that no replay owes leave, and the oldest ones as long as
/// they take more than their share.
pub(super) fn trim(state: &mut DurableState) {
    let unowed: Vec<_> = (state.kept.iter())
        .filter(|(end, row)| !owed(state, row.value.stored_rev, **end))
        .map(|(end, _)| *end)
        .collect();
    for end in unowed {
        let_go(state, end);
    }
    while state.accounts.too_many_kept(&state.limits)
        && let Some(end) = state.kept.keys().next().copied()
    {
        let_go(state, end);
    }
}

/// `state` once it has let go the values that no replay owes, and those over
/// their share. A store does it between its commands, each at its own moment.
#[must_use]
pub fn settled(state: &DurableState) -> DurableState {
    let mut state = state.clone();
    trim(&mut state);
    state
}

/// `state` without the values that it keeps for the replays.
#[must_use]
pub fn without_kept(state: &DurableState) -> DurableState {
    let mut state = state.clone();
    for end in state.kept.keys().copied().collect::<Vec<_>>() {
        let_go(&mut state, end);
    }
    state
}

fn let_go(state: &mut DurableState, end: Revision) {
    let KeptRecord { value, .. } = state.kept.remove(&end).expect("a kept value");
    let id = value.publication;
    let row = state.publications.get(&id).expect("a kept message");
    let payload = state.payloads.get_mut(&row.payload).expect("its content");
    let accounts = value.kept_accounts(payload.bytes.len() as u64 + row.own_bytes());
    state.accounts = state.accounts.released(accounts).expect("counted");
    payload.references -= 1;
    if payload.references == 0 {
        state.payloads.remove(&row.payload);
    }
    if !state.is_held(id) {
        state.publications.remove(&id);
    }
}

/// A replay ends with its subscription, and started with a commit. The first
/// of its session alone has served pages.
pub(super) fn validate(state: &DurableState) -> Result<(), ReadError> {
    for (key, stream) in &state.replay_streams {
        let &(session, cutoff, change) = key;
        if subscription(state, session, stream.filter.as_slice()).is_none()
            || cutoff.get() > state.revision
            || usize::from(change) >= MAX_FILTERS
            || (stream.after_topic.is_some() && first(state, session) != Some(*key))
        {
            return Err(ReadError::InvalidData);
        }
    }
    let ended = |(end, row): (&Revision, &KeptRecord)| {
        row.value.stored_rev < *end && end.get() <= state.revision
    };
    if !state.kept.iter().all(ended) {
        return Err(ReadError::InvalidData);
    }
    Ok(())
}
