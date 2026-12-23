//! The retained messages served to new subscriptions: with the SUBSCRIBE that
//! asks for them, or in pages (`replay_streams`).
use super::*;
use mqttiumd_contract::access::AccessCheck;
use mqttiumd_contract::ids::PublicationSeq;
use mqttiumd_contract::pubsub::SubscriptionOptions;
use mqttiumd_contract::replay_page::{self, InlineBounds, ReplayPage};
use mqttiumd_contract::retained::{MAX_REPLAYS, ReplaySubscriptions};
use mqttiumd_contract::retained_trie::{Node, RetainedTrie};
use retained::RetainedEntry;

#[cfg(test)]
thread_local! {
    static NODES_VISITED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The nodes of the topic tree the replays of this thread have visited since
/// the last call.
#[cfg(test)]
pub(crate) fn take_nodes_visited() -> usize {
    NODES_VISITED.with(std::cell::Cell::take)
}

fn walk<'a>(
    topics: &'a RetainedTrie<RetainedEntry>,
    filter: &'a [u8],
    after: Option<&'a [u8]>,
) -> impl Iterator<Item = Node<'a, RetainedEntry>> {
    let walk = topics.walk(filter, after);
    #[cfg(test)]
    let walk = walk.inspect(|_| NODES_VISITED.with(|nodes| nodes.set(nodes.get() + 1)));
    walk
}

/// The identities `first` and the `count - 1` after it.
fn identities(first: PublicationId, count: u64) -> Option<impl Fn(u64) -> PublicationId> {
    let start = first.sequence().get();
    start.checked_add(count.checked_sub(1)?)?;
    Some(move |index| {
        PublicationId::new(
            first.incarnation(),
            first.epoch(),
            first.owner(),
            PublicationSeq::new(start + index),
        )
    })
}

/// Who a replay is for, and when.
struct Reader<'a> {
    client: SessionIdentity,
    access: Option<&'a (dyn AccessCheck + Send + Sync)>,
    observed: Option<MessageTime>,
}

impl Reader<'_> {
    /// Whether the replay serves the message `entry` of `topic` to a
    /// subscription with `options`.
    ///
    /// It is served only if the subscriber may read it and its producer may
    /// still write it (`check_retain_source`, which the writer's policy answers
    /// through `can_write`), under the rights in force at the replay.
    fn reads(
        &self,
        topic: &[u8],
        entry: &RetainedEntry,
        options: SubscriptionOptions,
    ) -> Guard<bool> {
        let client = &self.client;
        let own = entry.producer_client_id.as_ref() == client.client_id.as_ref();
        let allowed = || {
            self.access.is_none_or(|policy| {
                policy.can_read(client.owner.as_deref(), &client.client_id, topic)
                    && policy.can_write(
                        entry.producer_owner.as_deref(),
                        &entry.producer_client_id,
                        topic,
                    )
            })
        };
        if options.no_local() && own || !allowed() {
            return Ok(false);
        }
        match (entry.expiry, self.observed) {
            (None, _) => Ok(true),
            (Some(_), None) => Ok(false),
            (Some(expiry), Some(now)) => {
                let state = expiry
                    .state(now)
                    .map_err(|_| Abort::Refused(RejectReason::PreconditionFailed))?;
                Ok(matches!(state, ExpiryState::Fresh { .. }))
            }
        }
    }
}

/// Where the copies of a replay go: a session, and their place in its work.
struct Queue {
    operation: OperationId,
    session: SessionId,
    session_revision: Revision,
    order_rev: Revision,
}

impl Queue {
    /// Adds the copy `publication` of a retained message, on the payload it
    /// shares with it. The copy is charged already.
    fn add(
        &self,
        conn: &Connection,
        meta: &mut Meta,
        publication: PublicationId,
        topic: &[u8],
        entry: &RetainedEntry,
        qos: Qos,
    ) -> Guard<()> {
        let payload = entry.payload.to_be_bytes();
        conn.prepare_cached(
            "INSERT INTO \
             publications(id,operation,source,qos,retain,payload,retained_version,expiry_domain,expiry_tick,expiry_interval,topic,properties) \
             SELECT \
             ?1,?2,?3,?4,1,?5,?6,expiry_domain,expiry_tick,expiry_interval,?7,properties \
             FROM publications WHERE id=?6",
        )?
        .execute(params![
            publication.to_be_bytes().as_slice(),
            self.operation.to_be_bytes().as_slice(),
            entry.source.to_be_bytes().as_slice(),
            qos_code(entry.qos),
            payload.as_slice(),
            entry.publication.to_be_bytes().as_slice(),
            topic,
        ])?;
        if entry.expiry.is_some() {
            meta.expiring_staged += 1;
        }
        conn.prepare_cached(
            "INSERT INTO \
             obligations(publication,idx,target,target_revision,qos,cause,phase,retain,order_rev) \
             VALUES(?1,0,?2,?3,?4,2,1,1,?5)",
        )?
        .execute(params![
            publication.to_be_bytes().as_slice(),
            self.session.to_be_bytes().as_slice(),
            self.session_revision.to_be_bytes().as_slice(),
            qos_code(qos),
            self.order_rev.to_be_bytes().as_slice(),
        ])?;
        let refs: Vec<u8> = conn
            .prepare_cached("SELECT refs FROM payloads WHERE id=?1")?
            .query_row([payload.as_slice()], |row| reader::copy_blob(row, 0, 8))?;
        let refs = blob_u64(&refs)?.checked_add(1).ok_or(Abort::Fault)?;
        conn.prepare_cached("UPDATE payloads SET refs=?2 WHERE id=?1")?
            .execute(params![payload.as_slice(), u64_blob(refs).as_slice()])?;
        Ok(())
    }
}

/// What copies of retained messages add to the accounts: each has a
/// publication of its own, on a payload that is there already.
fn copies<'a>(entries: impl Iterator<Item = &'a RetainedEntry>) -> Accounts {
    let (references, publication_bytes) = entries.fold((0, 0), |(copies, bytes), entry| {
        (copies + 1, bytes + entry.own_bytes)
    });
    Accounts {
        publication_bytes,
        references: References::new(references),
        ..Accounts::NONE
    }
}

fn queued(qos: impl Iterator<Item = Qos>) -> Guard<u32> {
    u32::try_from(qos.filter(|qos| *qos != Qos::AtMostOnce).count()).map_err(|_| Abort::Fault)
}

pub(super) fn subscribe(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    command: &ReplaySubscriptions,
    observed: Option<MessageTime>,
) -> Guard<CommitFacts> {
    let update = &command.update;
    if let Some(now) = observed {
        message_expiry::guard_observation(conn, now)?;
    }
    active_session_cached(conn, caches, delta, update.session, update.session_revision)?;
    let first = command.first_publication;
    let identity = identities(first, MAX_REPLAYS as u64).ok_or(Abort::Fault)?;
    let last = identity(MAX_REPLAYS as u64 - 1);
    if retained::identity_was_used(
        conn,
        meta,
        caches,
        delta,
        update.operation,
        first,
        last,
        None,
    )? {
        return refused(RejectReason::PreconditionFailed);
    }
    retained::ensure_loaded(conn, caches)?;
    // The producer filter of No Local reads the subscriber's client
    // identifier after the inventory, as the cold path did.
    let client = session_client_cached(conn, caches, delta, update.session)?;
    let bounds = caches.inline_replays;
    let StoreCaches {
        retained,
        routes,
        access,
        ..
    } = caches;
    let reader = Reader {
        client,
        access: access.as_deref(),
        observed,
    };
    let retained = retained.as_mut().ok_or(Abort::Fault)?;
    retained.with_changes(&delta.retained_changes, |topics| {
        let changes = update.changes.as_slice();
        let replays = replay_page::replays(changes, |filter| {
            route(conn, update.session, filter.as_slice()).map(|route| route.is_some())
        })?;
        let asked: Vec<_> = changes
            .iter()
            .zip(&replays)
            .filter_map(|(change, granted)| granted.map(|granted| (change, granted)))
            .collect();
        let walks = asked
            .iter()
            .map(|(change, _)| walk(topics, change.topic.as_slice(), None));
        let replaying = frontier(conn, update.session)?.is_some();
        let Some(found) = replay_page::inline(walks, bounds, replaying) else {
            if bounds == InlineBounds::UNTIL_THE_CORE_ASKS_FOR_PAGES {
                return refused(RejectReason::CapacityExceeded(Resource::References));
            }
            let mut facts = pubsub::updates(conn, meta, routes, update)?;
            // Each filter in its turn: one that a later change removes, or
            // asks for again without a replay, keeps the last word.
            for (change, replay) in changes.iter().zip(&replays) {
                let filter = change.topic.as_slice();
                if replay.is_some() {
                    start(conn, meta, update.session, filter)?;
                } else if change.granted.is_none() {
                    stop(conn, meta, update.session, filter)?;
                }
            }
            if let CommitFacts::SubscriptionsChanged { cutoff_rev, .. } = &mut facts {
                *cutoff_rev = Some(meta.commit_revision());
            }
            return Ok(facts);
        };
        let mut plans = Vec::with_capacity(found.len());
        for message in found {
            let (change, granted) = asked[message.walk];
            if reader.reads(message.topic, message.value, change.options)? {
                let qos = message.value.qos.min(granted);
                plans.push((message.topic, message.value, qos));
            }
        }
        // Route update and every replay reference are one rollback-able decision.
        let mut facts = pubsub::updates(conn, meta, routes, update)?;
        // One asked for again when no topic of it is left has nothing to serve.
        for (change, _) in &asked {
            stop(conn, meta, update.session, change.topic.as_slice())?;
        }
        charge(meta, copies(plans.iter().map(|(_, entry, _)| *entry)))?;
        if let CommitFacts::SubscriptionsChanged {
            replayed,
            replayed_qos0,
            ..
        } = &mut facts
        {
            *replayed = queued(plans.iter().map(|(.., qos)| *qos))?;
            let published_at_qos0 = plans
                .iter()
                .filter(|(_, entry, _)| entry.qos == Qos::AtMostOnce);
            *replayed_qos0 = u32::try_from(published_at_qos0.count()).map_err(|_| Abort::Fault)?;
        }
        let queue = Queue {
            operation: update.operation,
            session: update.session,
            session_revision: update.session_revision,
            order_rev: meta.commit_revision(),
        };
        for (index, (topic, entry, qos)) in (0..).zip(plans) {
            queue.add(conn, meta, identity(index), topic, entry, qos)?;
        }
        Ok(facts)
    })
}

/// Serves the next page of the replay of one filter: the first of its session,
/// the only one that has gone on from its beginning.
pub(super) fn page(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    command: &ReplayPage,
) -> Guard<CommitFacts> {
    let failed = RejectReason::PreconditionFailed;
    let (session, filter) = (command.session, command.filter.as_slice());
    message_expiry::guard_observation(conn, command.observed)?;
    active_session_cached(conn, caches, delta, session, command.session_revision)?;
    let count = u64::from(command.limit);
    let first = command.first_publication;
    let identity = identities(first, count).ok_or(Abort::Fault)?;
    let last = identity(count - 1);
    if retained::identity_was_used(
        conn,
        meta,
        caches,
        delta,
        command.operation,
        first,
        last,
        None,
    )? {
        return refused(failed);
    }
    let cutoff = command.expected_cutoff_rev;
    let after = match next_replay(conn, session, filter)? {
        Some(next) if next.asked && next.cutoff == cutoff => next.after,
        _ => return refused(failed),
    };
    // The options in force now, which a later SUBSCRIBE may have changed.
    let Some((granted, options)) = route(conn, session, filter)? else {
        return refused(failed);
    };
    retained::ensure_loaded(conn, caches)?;
    let reader = Reader {
        client: session_client_cached(conn, caches, delta, session)?,
        access: caches.access.as_deref(),
        observed: Some(command.observed),
    };
    let retained = caches.retained.as_mut().ok_or(Abort::Fault)?;
    retained.with_changes(&delta.retained_changes, |topics| {
        let page = replay_page::page(
            walk(topics, filter, after.as_deref()),
            command.limit,
            |topic, entry| {
                // One stored since went to the session as any message does.
                Ok::<_, Abort<RejectReason>>(
                    entry.stored_rev <= cutoff && reader.reads(topic, entry, options)?,
                )
            },
        )?;
        place_left(meta, place(after.as_deref()))?;
        // Before the copies, which may leave the store above its limits.
        charge(meta, Accounts::RECEIPT)?;
        let mut costs = copies(page.served.iter().map(|(_, entry)| *entry));
        costs.publication_bytes += place(page.after);
        charge_page(conn, meta, command, costs)?;
        let queue = Queue {
            operation: command.operation,
            session,
            session_revision: command.session_revision,
            order_rev: cutoff,
        };
        let qos = |entry: &RetainedEntry| entry.qos.min(granted);
        for (index, (topic, entry)) in (0..).zip(&page.served) {
            queue.add(conn, meta, identity(index), topic, entry, qos(entry))?;
        }
        match page.after {
            Some(after) => go_on(conn, session, filter, after)?,
            None => _ = remove(conn, session, filter)?,
        }
        Ok(CommitFacts::ReplayPageServed {
            session,
            served: u32::try_from(page.served.len()).map_err(|_| Abort::Fault)?,
            replayed: queued(page.served.iter().map(|(_, entry)| qos(entry)))?,
            exhausted: page.after.is_none(),
        })
    })
}

/// Charges `costs`: the copies of a page, and how far it has come.
///
/// A page of one message for a session that has no other copy is compared
/// neither with the memory of the stored messages nor with their recipients:
/// the messages that fill the store may be those which wait for the end of this
/// replay, and refusing it would hold them for good. Any other page is refused
/// as an admission is, and asked for again.
fn charge_page(
    conn: &Connection,
    meta: &mut Meta,
    command: &ReplayPage,
    costs: Accounts,
) -> Guard<()> {
    let refusal = match charge(meta, costs) {
        Err(Abort::Refused(refusal)) => refusal,
        charged => return charged,
    };
    if command.limit > 1 || has_a_copy(conn, command.session, command.observed)? {
        return refused(refusal);
    }
    meta.accounts = meta
        .accounts
        .with(costs)
        .map_err(|short| Abort::Refused(RejectReason::CapacityExceeded(short)))?;
    Ok(())
}

/// Whether `session` has a copy of a replay, expired or not. One of an unknown
/// age that is not started does not count: it stays as long as the session.
fn has_a_copy(conn: &Connection, session: SessionId, now: MessageTime) -> Result<bool, Fault> {
    let mut statement = conn.prepare_cached(
        "SELECT p.expiry_domain,p.expiry_tick,p.expiry_interval,coalesce(c.started,0) \
         FROM obligations o JOIN publications p ON p.id=o.publication \
         LEFT JOIN outbound c ON c.publication=o.publication AND c.idx=o.idx \
         WHERE o.target=?1 AND o.cause=2",
    )?;
    let mut rows = statement.query([session.to_be_bytes().as_slice()])?;
    while let Some(row) = rows.next()? {
        let started = message_expiry::started(row, 3)?;
        let expiry = message_expiry::decode(row, 0)?;
        let stays =
            expiry.is_some_and(|e| matches!(e.state(now), Ok(ExpiryState::TemporalUncertain)));
        if started || !stays {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The subscription of `session` to `filter`.
fn route(
    conn: &Connection,
    session: SessionId,
    filter: &[u8],
) -> Result<Option<(Qos, SubscriptionOptions)>, Fault> {
    conn.prepare_cached("SELECT qos,options FROM routes WHERE session=?1 AND topic=?2")?
        .query_row(params![session.to_be_bytes().as_slice(), filter], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        })
        .optional()?
        .map(|(qos, options)| Ok((code_qos(qos)?, pubsub::route_options(options)?)))
        .transpose()
}

/// The replay of `filter` starts, or starts again, from its first topic.
fn start(conn: &Connection, meta: &mut Meta, session: SessionId, filter: &[u8]) -> Guard<()> {
    stop(conn, meta, session, filter)?;
    conn.prepare_cached("INSERT INTO replay_streams (session,filter,cutoff_rev) VALUES(?1,?2,?3)")?
        .execute(params![
            session.to_be_bytes().as_slice(),
            filter,
            meta.commit_revision().to_be_bytes().as_slice()
        ])?;
    Ok(())
}

/// The replay of a session that is served next.
struct NextReplay {
    /// Whether it is that of the filter asked for.
    asked: bool,
    cutoff: Revision,
    /// The last topic it has visited.
    after: Option<Vec<u8>>,
}

const NEXT: &str = "SELECT filter=?2,cutoff_rev,after_topic FROM replay_streams \
     INDEXED BY replay_streams_by_cutoff WHERE session=?1 ORDER BY cutoff_rev,filter LIMIT 1";

fn next_replay(
    conn: &Connection,
    session: SessionId,
    filter: &[u8],
) -> Result<Option<NextReplay>, Fault> {
    conn.prepare_cached(NEXT)?
        .query_row(params![session.to_be_bytes().as_slice(), filter], |row| {
            Ok((
                row.get(0)?,
                reader::copy_blob(row, 1, 8)?,
                reader::optional_blob(row, 2, STORED_TOPIC_BYTES)?,
            ))
        })
        .optional()?
        .map(|(asked, cutoff, after)| {
            let cutoff = Revision::new(blob_u64(&cutoff)?);
            Ok(NextReplay {
                asked,
                cutoff,
                after,
            })
        })
        .transpose()
}

/// What it takes of the memory of the stored messages to know how far a replay
/// has come (`ReplayStreamRecord::own_bytes`).
fn place(after: Option<&[u8]>) -> u64 {
    after.map_or(0, <[u8]>::len) as u64
}

/// The place of a replay leaves the accounts.
fn place_left(meta: &mut Meta, publication_bytes: u64) -> Result<(), Fault> {
    let place = Accounts {
        publication_bytes,
        ..Accounts::NONE
    };
    meta.accounts = meta.accounts.released(place).ok_or(Fault::Corrupt)?;
    Ok(())
}

fn go_on(conn: &Connection, session: SessionId, filter: &[u8], after: &[u8]) -> Guard<()> {
    let moved = conn
        .prepare_cached("UPDATE replay_streams SET after_topic=?3 WHERE session=?1 AND filter=?2")?
        .execute(params![session.to_be_bytes().as_slice(), filter, after])?;
    if moved == 1 {
        Ok(())
    } else {
        Err(Abort::Fault)
    }
}

/// Removes the replay of `filter`, if one is under way, and gives the bytes of
/// its place.
fn remove(conn: &Connection, session: SessionId, filter: &[u8]) -> Result<u64, Fault> {
    let mut removed = conn.prepare_cached(
        "DELETE FROM replay_streams WHERE session=?1 AND filter=?2 \
         RETURNING coalesce(length(after_topic),0)",
    )?;
    places(removed.query(params![session.to_be_bytes().as_slice(), filter])?)
}

/// The bytes of the places that a `DELETE` returns.
fn places(mut removed: rusqlite::Rows<'_>) -> Result<u64, Fault> {
    let mut bytes = 0;
    while let Some(row) = removed.next()? {
        bytes += u64::try_from(row.get::<_, i64>(0)?).map_err(|_| Fault::Corrupt)?;
    }
    Ok(bytes)
}

/// The replay of `filter` ends, if one is under way.
pub(super) fn stop(
    conn: &Connection,
    meta: &mut Meta,
    session: SessionId,
    filter: &[u8],
) -> Result<(), Fault> {
    let bytes = remove(conn, session, filter)?;
    place_left(meta, bytes)
}

/// Every replay of `session` ends.
pub(super) fn stop_all(
    conn: &Connection,
    meta: &mut Meta,
    session: SessionId,
) -> Result<(), Fault> {
    let mut removed = conn.prepare_cached(
        "DELETE FROM replay_streams WHERE session=?1 RETURNING coalesce(length(after_topic),0)",
    )?;
    let bytes = places(removed.query([session.to_be_bytes().as_slice()])?)?;
    place_left(meta, bytes)
}

const OLDEST: &str = "SELECT min(cutoff_rev) FROM replay_streams \
     INDEXED BY replay_streams_by_cutoff WHERE session=?1";

/// The cut-off of the oldest replay of `session` under way. The messages
/// committed after it wait for its end.
pub(super) fn frontier(conn: &Connection, session: SessionId) -> Result<Option<Revision>, Fault> {
    let cutoff = conn
        .prepare_cached(OLDEST)?
        .query_row([session.to_be_bytes().as_slice()], |row| {
            reader::optional_blob(row, 0, 8)
        })?;
    cutoff
        .map(|cutoff| Ok(Revision::new(blob_u64(&cutoff)?)))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The replay to serve next, and its cut-off, are read without the others:
    /// a client may have one for each of its filters.
    #[test]
    fn the_oldest_replay_is_the_first_of_its_index() {
        use rusqlite::StatementStatus;
        let conn = Connection::open_in_memory().expect("database");
        conn.execute_batch(schema::TABLES).expect("tables");
        conn.execute_batch(schema::INDEXES).expect("indexes");
        let session = SessionId::new(7);
        let steps = |filters: std::ops::Range<u64>| {
            for filter in filters.clone() {
                conn.execute(
                    "INSERT INTO replay_streams (session,filter,cutoff_rev) VALUES (?1,?2,?3)",
                    params![
                        session.to_be_bytes().as_slice(),
                        filter.to_be_bytes().as_slice(),
                        u64_blob(1_000 - filter).as_slice(),
                    ],
                )
                .expect("a replay");
            }
            let oldest = frontier(&conn, session).ok().flatten();
            let last = filters.end - 1;
            let next = next_replay(&conn, session, &last.to_be_bytes())
                .ok()
                .flatten();
            assert!(next.is_some_and(|next| next.asked && Some(next.cutoff) == oldest));
            let steps = [OLDEST, NEXT].map(|sql| {
                let statement = conn.prepare_cached(sql).expect("statement");
                statement.reset_status(StatementStatus::VmStep)
            });
            (oldest, steps)
        };
        let (oldest, few) = steps(0..2);
        assert_eq!(oldest, Some(Revision::new(999)));
        let (oldest, many) = steps(2..500);
        assert_eq!(oldest, Some(Revision::new(501)));
        assert_eq!(few, many);
    }
}
