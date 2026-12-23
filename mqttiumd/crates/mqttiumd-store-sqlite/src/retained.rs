//! Retained ownership, and the identities that receipts hold.
use super::*;
use mqttiumd_contract::ids::PublicationSeq;
use mqttiumd_contract::retained::MAX_REPLAYS;
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::wide_receipt::{WideReceipt, WideSource};

#[derive(Clone, Copy)]
pub(super) struct IdentityBounds {
    pub first: PublicationId,
    pub last: PublicationId,
    pub payload: Option<PayloadId>,
}

impl IdentityBounds {
    /// Whether a refusal uses these identities up as a commit does: those of
    /// the copies of a replay, which bring no payload.
    pub fn burned_when_refused(&self) -> bool {
        self.payload.is_none()
    }
}

/// Disjoint, non-adjacent closed intervals `[start, end]`, keyed by `start`.
/// Monotonic sequences collapse into a single `(1, N)` interval in O(1) space.
#[derive(Default, Debug)]
struct IntervalSet {
    ranges: BTreeMap<u64, u64>,
}

impl IntervalSet {
    fn insert(&mut self, mut start: u64, mut end: u64) {
        if start > end {
            return;
        }
        if let Some((&prev_start, &prev_end)) = self.ranges.range(..=start).next_back()
            && prev_end.saturating_add(1) >= start
        {
            if prev_end >= end {
                return;
            }
            start = prev_start;
            let upper = end.saturating_add(1);
            if self
                .ranges
                .range(start.saturating_add(1)..=upper)
                .next()
                .is_none()
            {
                if let Some(slot) = self.ranges.get_mut(&prev_start) {
                    *slot = end;
                }
                return;
            }
        }
        let upper = end.saturating_add(1);
        let mut to_remove = Vec::new();
        for (&s, &e) in self.ranges.range(start..=upper) {
            if e > end {
                end = e;
            }
            to_remove.push(s);
        }
        for s in to_remove {
            self.ranges.remove(&s);
        }
        self.ranges.insert(start, end);
    }

    fn overlaps(&self, start: u64, end: u64) -> bool {
        if start > end {
            return false;
        }
        self.ranges
            .range(..=end)
            .next_back()
            .is_some_and(|(_, &r_end)| r_end >= start)
    }
}

/// Verified per-origin receipt witness intervals at the current `PRAGMA data_version`.
#[derive(Default, Debug)]
pub(super) struct OriginWitness {
    publications: IntervalSet,
    payloads: IntervalSet,
}

#[cfg(test)]
thread_local! {
    static WITNESS_BUDGET_OVERRIDE: std::cell::Cell<Option<ReadBudget>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_witness_budget_for_test(budget: Option<ReadBudget>) {
    WITNESS_BUDGET_OVERRIDE.with(|cell| cell.set(budget));
}

fn witness_budget() -> ReadBudget {
    #[cfg(test)]
    if let Some(budget) = WITNESS_BUDGET_OVERRIDE.with(std::cell::Cell::get) {
        return budget;
    }
    ReadBudget::complete()
}

impl OriginWitness {
    pub(super) fn record(&mut self, bounds: IdentityBounds) {
        self.publications
            .insert(bounds.first.sequence().get(), bounds.last.sequence().get());
        if let Some(payload) = bounds.payload {
            let seq = payload.sequence().get();
            self.payloads.insert(seq, seq);
        }
    }

    fn matches(
        &self,
        origin: ReceiptOrigin,
        first: PublicationId,
        last: PublicationId,
        payload: Option<PayloadId>,
    ) -> bool {
        let same_pub = (first.incarnation(), first.epoch(), first.owner())
            == (origin.incarnation, origin.epoch, origin.owner)
            && (last.incarnation(), last.epoch(), last.owner())
                == (origin.incarnation, origin.epoch, origin.owner);
        if same_pub
            && self
                .publications
                .overlaps(first.sequence().get(), last.sequence().get())
        {
            return true;
        }
        if let Some(p) = payload
            && (p.incarnation(), p.epoch(), p.owner())
                == (origin.incarnation, origin.epoch, origin.owner)
        {
            let seq = p.sequence().get();
            if self.payloads.overlaps(seq, seq) {
                return true;
            }
        }
        false
    }

    fn load(conn: &Connection, origin: ReceiptOrigin) -> Result<Self, Fault> {
        let op = |seq| {
            OperationId::new(
                origin.incarnation,
                origin.epoch,
                origin.owner,
                OperationSeq::new(seq),
            )
            .to_be_bytes()
        };
        let mut statement = conn.prepare_cached(
            "SELECT id,recipe,decision,publication,exchange,reason,resource,facts \
             FROM operations WHERE id>=?1 AND id<=?2 \
             ORDER BY id",
        )?;
        let mut rows = statement.query(params![op(0).as_slice(), op(u64::MAX).as_slice()])?;
        let budget = witness_budget();
        let mut meter = reader::Meter::new(budget);
        let mut witness = Self::default();
        while let Some(row) = rows.next()? {
            let bytes = reader::borrow_blob(row, 1, budget.max_field_bytes)?;
            meter.charge(
                256usize
                    .checked_add(bytes.len())
                    .ok_or(ReadError::LimitExceeded)?,
            )?;
            let id = OperationId::from_be_slice(reader::borrow_blob(row, 0, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            let record = OperationRecord {
                recipe: reader::copy_blob(row, 1, budget.max_field_bytes)?,
                decision: decision_of(row, 2)?.decode()?,
            };
            if let Some(stored) = receipt_bounds(id, &record)? {
                witness.record(stored);
            }
        }
        Ok(witness)
    }
}

pub(super) fn bounds(recipe: &Recipe) -> Result<Option<IdentityBounds>, Fault> {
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
    let (first, count) = if let Some(a) = recipe.replay_subscriptions() {
        (a.first_publication, MAX_REPLAYS as u64)
    } else if let Recipe::ReplayPage(a) = recipe {
        (a.first_publication, u64::from(a.limit))
    } else {
        return Ok(None);
    };
    let last = first
        .sequence()
        .get()
        .checked_add(count - 1)
        .ok_or(Fault::Corrupt)?;
    Ok(Some(IdentityBounds {
        first,
        last: PublicationId::new(
            first.incarnation(),
            first.epoch(),
            first.owner(),
            PublicationSeq::new(last),
        ),
        payload: None,
    }))
}

pub(super) fn receipt_bounds(
    operation: OperationId,
    record: &OperationRecord,
) -> Result<Option<IdentityBounds>, Fault> {
    // A replay burns its entire reserved causal range even when the
    // business decision is refused. Its receipt is the witness until the
    // compact publication frontier covers the range before physical deletion.
    if matches!(record.decision, Decision::Rejected(_))
        && !matches!(record.recipe.get(6), Some(12 | 14 | 29))
    {
        return Ok(None);
    }
    let unread = |error| {
        Fault::Read(match error {
            RecipeError::AllocationFailed => ReadError::AllocationFailed,
            RecipeError::TooManyTargets { .. } | RecipeError::TopicTooLong(_) => {
                ReadError::LimitExceeded
            }
            _ => ReadError::InvalidData,
        })
    };
    let (bounds, valid) = if WideReceipt::begins(&record.recipe) {
        let receipt = WideReceipt::decode(&record.recipe, STORED_TOPIC_BYTES).map_err(unread)?;
        let bounds = IdentityBounds {
            first: receipt.publication,
            last: receipt.publication,
            payload: Some(receipt.payload),
        };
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
            _ => return Err(Fault::Corrupt),
        };
        let valid = (receipt.operation, receipt.publication, receipt.source)
            == (operation, publication, source);
        (bounds, valid)
    } else {
        let recipe = Recipe::decode_up_to(
            LAST_KIND,
            &record.recipe,
            STORED_TARGETS,
            STORED_TOPIC_BYTES,
        )
        .map_err(unread)?;
        // The recipe of a wide publication is not kept.
        if recipe.operation() != operation || recipe.is_wide() {
            return Err(Fault::Corrupt);
        }
        let Some(bounds) = bounds(&recipe)? else {
            return Ok(None);
        };
        let valid = match record.decision {
            Decision::Rejected(_) => bounds.burned_when_refused(),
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
        (bounds, valid)
    };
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
        return Err(Fault::Corrupt);
    }
    Ok(Some(bounds))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn identity_was_used(
    conn: &Connection,
    meta: &Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    operation: OperationId,
    first: PublicationId,
    last: PublicationId,
    payload: Option<PayloadId>,
) -> Result<bool, Fault> {
    let origin = ReceiptOrigin::of(operation);
    if let Some(closure) = receipts::frontier_cached(conn, meta, caches, origin)?
        && ((!receipts::MUTANT_ALLOW_OLD_PUBLICATION
            && first.sequence() <= closure.publication_through)
            || (!receipts::MUTANT_ALLOW_OLD_PAYLOAD
                && payload.is_some_and(|p| p.sequence() <= closure.payload_through)))
    {
        return Ok(true);
    }
    let live: bool = conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM publications WHERE id>=?1 AND id<=?2 LIMIT 1)",
        )?
        .query_row(
            params![
                first.to_be_bytes().as_slice(),
                last.to_be_bytes().as_slice()
            ],
            |r| r.get(0),
        )?;
    if live {
        return Ok(true);
    }
    if let Some(payload) = payload
        && (exists(
            conn,
            "SELECT 1 FROM payloads WHERE id=?1",
            &payload.to_be_bytes(),
        )? || exists(
            conn,
            "SELECT 1 FROM publications WHERE payload=?1",
            &payload.to_be_bytes(),
        )?)
    {
        return Ok(true);
    }
    let witness_hit = if let Some(existing) = caches.witnesses.get(&origin) {
        existing.matches(origin, first, last, payload)
    } else {
        let loaded = OriginWitness::load(conn, origin)?;
        caches
            .insert_witness(origin, loaded)
            .matches(origin, first, last, payload)
    };
    if witness_hit {
        return Ok(true);
    }
    for &(staged_origin, stored) in &delta.witnesses {
        if staged_origin == origin
            && (first <= stored.last && stored.first <= last
                || payload.is_some() && payload == stored.payload)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn single_identity_was_used(
    conn: &Connection,
    meta: &Meta,
    caches: &mut StoreCaches,
    delta: &TxDelta,
    operation: OperationId,
    publication: PublicationId,
    payload: PayloadId,
    check_live_publication_pk: bool,
    check_live_payload_pk: bool,
) -> Result<bool, Fault> {
    let origin = ReceiptOrigin::of(operation);
    if let Some(closure) = receipts::frontier_cached(conn, meta, caches, origin)?
        && ((!receipts::MUTANT_ALLOW_OLD_PUBLICATION
            && publication.sequence() <= closure.publication_through)
            || (!receipts::MUTANT_ALLOW_OLD_PAYLOAD
                && payload.sequence() <= closure.payload_through))
    {
        return Ok(true);
    }
    let cold_witness = !caches.witnesses.contains_key(&origin);
    if (check_live_publication_pk || cold_witness)
        && exists(
            conn,
            "SELECT 1 FROM publications WHERE id = ?1",
            &publication.to_be_bytes(),
        )?
    {
        return Ok(true);
    }
    if (check_live_payload_pk || cold_witness)
        && exists(
            conn,
            "SELECT 1 FROM payloads WHERE id = ?1",
            &payload.to_be_bytes(),
        )?
    {
        return Ok(true);
    }
    // `publications_by_payload` is non-unique and a zero-ref publication
    // has no `payloads` row; this read enforces payload identity.
    if exists(
        conn,
        "SELECT 1 FROM publications WHERE payload = ?1",
        &payload.to_be_bytes(),
    )? {
        return Ok(true);
    }
    let witness_hit = if let Some(existing) = caches.witnesses.get(&origin) {
        existing.matches(origin, publication, publication, Some(payload))
    } else {
        let loaded = OriginWitness::load(conn, origin)?;
        caches.insert_witness(origin, loaded).matches(
            origin,
            publication,
            publication,
            Some(payload),
        )
    };
    if witness_hit {
        return Ok(true);
    }
    for &(staged_origin, stored) in &delta.witnesses {
        if staged_origin == origin
            && (publication <= stored.last && stored.first <= publication
                || Some(payload) == stored.payload)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Cached metadata for one live row in `retained`, invalidated whenever
/// `PRAGMA data_version` changes or retained rows are expired outside `TxDelta`.
#[derive(Clone, Debug)]
pub(crate) struct RetainedEntry {
    pub(crate) publication: PublicationId,
    /// The revision of the commit that stored it.
    pub(crate) stored_rev: Revision,
    pub(crate) producer_client_id: std::sync::Arc<[u8]>,
    /// The producer's user; None is the shared anonymous principal.
    pub(crate) producer_owner: Option<std::sync::Arc<[u8]>>,
    pub(crate) source: SessionId,
    pub(crate) qos: Qos,
    pub(crate) payload: PayloadId,
    pub(crate) length: u64,
    /// What the publication holds beside its payload (`publication_bytes`).
    pub(crate) own_bytes: u64,
    pub(crate) expiry: Option<MessageExpiry>,
}

impl RetainedEntry {
    pub(super) fn record(&self) -> RetainedRecord {
        RetainedRecord {
            publication: self.publication,
            stored_rev: self.stored_rev,
            producer_client_id: self.producer_client_id.to_vec(),
            producer_owner: self.producer_owner.as_deref().map(<[u8]>::to_vec),
        }
    }

    /// What it adds to the message it is.
    fn accounts(&self) -> Accounts {
        Accounts::retained(
            self.length + self.own_bytes,
            client_bytes(&self.producer_client_id, self.producer_owner.as_deref()),
        )
    }
}

/// Staged uncommitted mutation to one retained topic inside an open write
/// transaction or group-commit savepoint.
#[derive(Clone, Debug)]
pub(crate) enum RetainedDelta {
    Set(RetainedEntry),
    Remove,
}

/// Connection-local derived cache of the bounded `retained` inventory.
#[derive(Clone, Debug, Default)]
pub(crate) struct RetainedCache {
    pub(crate) topics: RetainedTrie<RetainedEntry>,
}

/// Whether the cold inventory reader accepts a row's topic and producer.
/// An entry is installed only when it does, so the warm inventory never
/// holds a row a reopened store would refuse to read.
fn readable(topic: &[u8], client: &[u8]) -> bool {
    mqttiumd_contract::topic::valid_name(topic)
        && !client.is_empty()
        && !client.contains(&0)
        && std::str::from_utf8(client).is_ok()
}

impl RetainedCache {
    /// What `read` finds in the topics as an open group has left them, which
    /// holds `changes` until it is committed.
    pub(super) fn with_changes<T>(
        &mut self,
        changes: &BTreeMap<Vec<u8>, RetainedDelta>,
        read: impl FnOnce(&RetainedTrie<RetainedEntry>) -> T,
    ) -> T {
        let committed: Vec<_> = changes
            .iter()
            .map(|(topic, change)| match change {
                RetainedDelta::Set(entry) => self.topics.insert(topic, entry.clone()),
                RetainedDelta::Remove => self.topics.remove(topic),
            })
            .collect();
        let found = read(&self.topics);
        for (topic, entry) in changes.keys().zip(committed) {
            match entry {
                Some(entry) => self.topics.insert(topic, entry),
                None => self.topics.remove(topic),
            };
        }
        found
    }

    /// Load and validate the whole `retained` inventory, whose rows the opening
    /// counted (`check_row_counts`), without copying payload bytes.
    fn load(conn: &Connection) -> Result<Self, Fault> {
        let mut cache = Self::default();
        each(conn, |topic, entry| -> Result<(), Fault> {
            cache.topics.insert(topic, entry);
            Ok(())
        })?;
        Ok(cache)
    }
}

/// Gives each retained message to `take`, in the order of their topics. The
/// lengths and the reference counts of their payloads are held against the rows
/// they depend on.
pub(super) fn each<E: From<Fault>>(
    conn: &Connection,
    mut take: impl FnMut(&[u8], RetainedEntry) -> Result<(), E>,
) -> Result<(), E> {
    let mut statement = conn
        .prepare_cached(
            "SELECT \
             r.topic,r.publication,r.producer_client_id,p.topic,p.qos,p.retain,p.retained_version,\
             y.length,y.refs,length(y.bytes),p.expiry_from,p.expiry_interval,\
             p.source,p.payload,r.producer_owner,coalesce(length(p.properties),0),r.stored_rev \
             FROM retained r LEFT JOIN publications p \
             ON p.id=r.publication \
             LEFT JOIN payloads y ON y.id=p.payload ORDER BY r.topic",
        )
        .map_err(Fault::from)?;
    let mut rows = statement.query([]).map_err(Fault::from)?;
    while let Some(row) = rows.next().map_err(Fault::from)? {
        let entry = || -> Result<(&[u8], RetainedEntry), Fault> {
            let topic = reader::borrow_blob(row, 0, STORED_TOPIC_BYTES)?;
            let client = reader::borrow_blob(row, 2, MAX_CLIENT_ID_BYTES)?;
            let producer_owner = sessions::owner(row, 14)?;
            if !readable(topic, client)
                || reader::borrow_blob(row, 3, STORED_TOPIC_BYTES)? != topic
                || row.get::<_, i64>(5)? != 1
                || !matches!(row.get_ref(6)?, rusqlite::types::ValueRef::Null)
            {
                return Err(Fault::Corrupt);
            }
            let qos = code_qos(row.get(4)?)?;
            let expiry = message_expiry::decode(row, 10)?;
            let length = blob_u64(reader::borrow_blob(row, 7, 8)?)?;
            if length == 0
                || length > STORED_PAYLOAD_BYTES as u64
                || blob_u64(reader::borrow_blob(row, 8, 8)?)? == 0
                || u64::try_from(row.get::<_, i64>(9)?).map_err(|_| Fault::Corrupt)? != length
            {
                return Err(Fault::Corrupt);
            }
            let properties = u64::try_from(row.get::<_, i64>(15)?).map_err(|_| Fault::Corrupt)?;
            let own_bytes = topic.len() as u64 + properties;
            let publication = PublicationId::from_be_slice(reader::borrow_blob(row, 1, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            let source = SessionId::from_be_slice(reader::borrow_blob(row, 12, 8)?)
                .map_err(|_| Fault::Corrupt)?;
            let payload = PayloadId::from_be_slice(reader::borrow_blob(row, 13, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            let stored_rev = Revision::new(blob_u64(reader::borrow_blob(row, 16, 8)?)?);
            let producer_client_id: std::sync::Arc<[u8]> = std::sync::Arc::from(client);
            Ok((
                topic,
                RetainedEntry {
                    publication,
                    stored_rev,
                    producer_client_id,
                    producer_owner: producer_owner.map(Into::into),
                    source,
                    qos,
                    payload,
                    length,
                    own_bytes,
                    expiry,
                },
            ))
        };
        let (topic, entry) = entry()?;
        take(topic, entry)?;
    }
    Ok(())
}

pub(super) fn ensure_loaded<'a>(
    conn: &Connection,
    caches: &'a mut StoreCaches,
) -> Result<&'a RetainedCache, Fault> {
    if caches.retained.is_none() {
        caches.retained = Some(RetainedCache::load(conn)?);
    }
    Ok(caches.retained.as_ref().expect("retained cache loaded"))
}

pub(super) fn current_entry<'a>(
    base: &'a RetainedCache,
    group_delta: &'a TxDelta,
    member_delta: &'a TxDelta,
    topic: &[u8],
) -> Option<&'a RetainedEntry> {
    if let Some(change) = member_delta.retained_changes.get(topic) {
        return match change {
            RetainedDelta::Set(entry) => Some(entry),
            RetainedDelta::Remove => None,
        };
    }
    if let Some(change) = group_delta.retained_changes.get(topic) {
        return match change {
            RetainedDelta::Set(entry) => Some(entry),
            RetainedDelta::Remove => None,
        };
    }
    base.topics.get(topic)
}

/// One retained message leaves its topic, with what it took (`retained`,
/// from `Accounts::retained`).
fn release_retained(meta: &mut Meta, retained: Accounts) -> Guard<()> {
    meta.accounts = meta.accounts.released(retained).ok_or(Abort::Fault)?;
    Ok(())
}

/// The retained message `publication`, whose row left, ends: its content with
/// the `client` bytes that row held, and its reference, never an obligation's.
pub(super) fn release(
    conn: &Connection,
    meta: &mut Meta,
    publication: PublicationId,
    client: u64,
) -> Guard<()> {
    let row = conn
        .prepare_cached(
            "SELECT p.payload,y.refs,y.length,length(p.topic)+coalesce(length(p.properties),0) \
             FROM publications p JOIN payloads y ON y.id=p.payload \
             WHERE p.id=?1",
        )?
        .query_row([publication.to_be_bytes().as_slice()], |row| {
            Ok((
                reader::copy_blob(row, 0, 32)?,
                reader::copy_blob(row, 1, 8)?,
                reader::copy_blob(row, 2, 8)?,
                row.get::<_, i64>(3)?,
            ))
        })?;
    let refs = blob_u64(&row.1)?.checked_sub(1).ok_or(Abort::Fault)?;
    let length = blob_u64(&row.2)?;
    let own_bytes = u64::try_from(row.3).map_err(|_| Abort::Fault)?;
    release_retained(meta, Accounts::retained(length + own_bytes, client))?;
    release_references(meta, length, References::new(1), refs == 0).ok_or(Abort::Fault)?;
    if refs == 0 {
        conn.prepare_cached("DELETE FROM payloads WHERE id=?1")?
            .execute([row.0.as_slice()])?;
    } else {
        conn.prepare_cached("UPDATE payloads SET refs=?2 WHERE id=?1")?
            .execute(params![row.0, u64_blob(refs).as_slice()])?;
    }
    discard_completed_publication(conn, meta, &publication.to_be_bytes())?;
    Ok(())
}

fn release_cached(
    conn: &Connection,
    meta: &mut Meta,
    publication: PublicationId,
    payload: PayloadId,
    length: u64,
) -> Guard<()> {
    let payload_bytes = payload.to_be_bytes();
    let deleted = conn
        .prepare_cached("DELETE FROM payloads WHERE id=?1 AND refs=?2")?
        .execute(params![payload_bytes.as_slice(), u64_blob(1).as_slice()])?;
    release_references(meta, length, References::new(1), deleted == 1).ok_or(Abort::Fault)?;
    if deleted != 1 {
        let (refs_blob, len_blob) = conn
            .prepare_cached("SELECT refs, length FROM payloads WHERE id=?1")?
            .query_row([payload_bytes.as_slice()], |row| {
                Ok((reader::copy_blob(row, 0, 8)?, reader::copy_blob(row, 1, 8)?))
            })?;
        let refs = blob_u64(&refs_blob)?.checked_sub(1).ok_or(Abort::Fault)?;
        if blob_u64(&len_blob)? != length || refs == 0 {
            return Err(Abort::Fault);
        }
        conn.prepare_cached("UPDATE payloads SET refs=?2 WHERE id=?1")?
            .execute(params![payload_bytes.as_slice(), u64_blob(refs).as_slice()])?;
    }
    discard_completed_publication(conn, meta, &publication.to_be_bytes())?;
    Ok(())
}

/// The retained value of `topic` leaves for one that takes `new`
/// (`Accounts::retained`), or for none.
#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_mutation(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    group_delta: &TxDelta,
    member_delta: &mut TxDelta,
    topic: &[u8],
    new: Option<Accounts>,
) -> Guard<()> {
    let base = ensure_loaded(conn, caches)?;
    let old = current_entry(base, group_delta, member_delta, topic).cloned();
    if let Some(old) = old {
        release_retained(meta, old.accounts())?;
        // The overlay records only a row the statement removed.
        if conn
            .prepare_cached("DELETE FROM retained WHERE topic=?1")?
            .execute([topic])?
            != 1
        {
            return Err(Abort::Fault);
        }
        member_delta
            .retained_changes
            .insert(topic.to_vec(), RetainedDelta::Remove);
        release_cached(conn, meta, old.publication, old.payload, old.length)?;
    }
    // What it replaces has left.
    new.map_or(Ok(()), |new| charge(meta, new))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn install(
    conn: &Connection,
    member_delta: &mut TxDelta,
    topic: &[u8],
    publication: PublicationId,
    stored_rev: Revision,
    source: SessionId,
    qos: Qos,
    payload: PayloadId,
    length: u64,
    own_bytes: u64,
    expiry: Option<MessageExpiry>,
    producer: SessionIdentity,
) -> Guard<()> {
    let SessionIdentity {
        client_id: producer_client_id,
        owner: producer_owner,
    } = producer;
    let client = producer_client_id.as_ref();
    // What the inventory reader accepts.
    if !readable(topic, client)
        || topic.len() > STORED_TOPIC_BYTES
        || client.len() > MAX_CLIENT_ID_BYTES
    {
        return refused(RejectReason::PreconditionFailed);
    }
    // The overlay records only a row the statement inserted.
    if conn
        .prepare_cached(
            "INSERT INTO retained(topic,publication,stored_rev,producer_client_id,producer_owner) \
             VALUES(?1,?2,?3,?4,?5)",
        )?
        .execute(params![
            topic,
            publication.to_be_bytes().as_slice(),
            stored_rev.to_be_bytes().as_slice(),
            client,
            producer_owner.as_deref()
        ])?
        != 1
    {
        return Err(Abort::Fault);
    }
    member_delta.retained_changes.insert(
        topic.to_vec(),
        RetainedDelta::Set(RetainedEntry {
            publication,
            stored_rev,
            producer_client_id,
            producer_owner,
            source,
            qos,
            payload,
            length,
            own_bytes,
            expiry,
        }),
    );
    Ok(())
}
