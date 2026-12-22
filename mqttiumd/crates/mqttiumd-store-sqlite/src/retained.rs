//! Schema8 retained ownership and bounded transactional replay.
use super::*;
use mqttiumd_contract::ids::PublicationSeq;
use mqttiumd_contract::retained::{MAX_REPLAYS, MAX_RETAINED_TOPICS, ReplaySubscriptions};

#[derive(Clone, Copy)]
pub(super) struct IdentityBounds {
    pub first: PublicationId,
    pub last: PublicationId,
    pub payload: Option<PayloadId>,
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

#[cfg(test)]
thread_local! {
    static INVENTORY_BUDGET_OVERRIDE: std::cell::Cell<Option<ReadBudget>> =
        const { std::cell::Cell::new(None) };
    static REPLAY_PLAN_TOPIC_BYTES: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}

/// Replaces the budget of the retained inventory read on this thread.
#[cfg(test)]
pub(crate) fn set_inventory_budget_for_test(budget: Option<ReadBudget>) {
    INVENTORY_BUDGET_OVERRIDE.with(|cell| cell.set(budget));
}

/// The topic bytes the last replay plan of this thread owned when its
/// references were charged.
#[cfg(test)]
pub(crate) fn take_replay_plan_topic_bytes_for_test() -> Option<usize> {
    REPLAY_PLAN_TOPIC_BYTES.with(std::cell::Cell::take)
}

/// The budget of the retained inventory read, cold or warm.
fn inventory_budget(meta: &Meta) -> ReadBudget {
    #[cfg(test)]
    if let Some(budget) = INVENTORY_BUDGET_OVERRIDE.with(std::cell::Cell::get) {
        return budget;
    }
    ReadBudget::complete(meta.limits)
}

fn witness_budget(meta: &Meta) -> ReadBudget {
    #[cfg(test)]
    if let Some(budget) = WITNESS_BUDGET_OVERRIDE.with(std::cell::Cell::get) {
        return budget;
    }
    ReadBudget::complete(meta.limits)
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

    fn load(conn: &Connection, meta: &Meta, origin: ReceiptOrigin) -> Result<Self, Fault> {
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
        let budget = witness_budget(meta);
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
            if let Some(stored) = receipt_bounds(meta, id, &record)? {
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
    if let Recipe::WillPublication(a) = recipe {
        return Ok(one(a.publication, a.payload.id));
    }
    if let Some(a) = recipe.admission() {
        return Ok(one(a.publication, a.payload.id));
    }
    if let Some(a) = recipe.retained_qos0() {
        return Ok(one(a.publication, a.payload.id));
    }
    Ok(if let Some(a) = recipe.replay_subscriptions() {
        let first = a.first_publication;
        Some(IdentityBounds {
            first,
            last: PublicationId::new(
                first.incarnation(),
                first.epoch(),
                first.owner(),
                PublicationSeq::new(
                    first
                        .sequence()
                        .get()
                        .checked_add(MAX_REPLAYS as u64 - 1)
                        .ok_or(Fault::Corrupt)?,
                ),
            ),
            payload: None,
        })
    } else {
        None
    })
}

pub(super) fn receipt_bounds(
    meta: &Meta,
    operation: OperationId,
    record: &OperationRecord,
) -> Result<Option<IdentityBounds>, Fault> {
    // A subscription burns its entire reserved causal range even when the
    // business decision is refused. Its receipt is the witness until the
    // compact publication frontier covers the range before physical deletion.
    if matches!(record.decision, Decision::Rejected(_))
        && !matches!(record.recipe.get(6), Some(12 | 14))
    {
        return Ok(None);
    }
    let recipe = Recipe::decode_canonical(
        &record.recipe,
        meta.limits.max_targets_per_admission,
        meta.limits.max_topic_bytes,
    )
    .map_err(|error| {
        Fault::Read(match error {
            RecipeError::AllocationFailed => ReadError::AllocationFailed,
            RecipeError::TooManyTargets { .. } | RecipeError::TopicTooLong(_) => {
                ReadError::LimitExceeded
            }
            _ => ReadError::InvalidData,
        })
    })?;
    if recipe.operation() != operation {
        return Err(Fault::Corrupt);
    }
    let Some(bounds) = bounds(&recipe)? else {
        return Ok(None);
    };
    let valid = match record.decision {
        Decision::Rejected(_) => recipe.replay_subscriptions().is_some(),
        Decision::Committed(CommitFacts::WillPublished { will, publication }) => {
            matches!(&recipe,Recipe::WillPublication(a) if a.will==will && a.publication==publication)
        }
        Decision::Committed(CommitFacts::PublicationAdmitted {
            publication,
            exchange,
        }) => recipe
            .admission()
            .is_some_and(|a| a.publication == publication && a.source.exchange == exchange),
        Decision::Committed(CommitFacts::RetainedQos0Stored { publication }) => recipe
            .retained_qos0()
            .is_some_and(|a| a.publication == publication),
        Decision::Committed(CommitFacts::SubscriptionsChanged { session, .. }) => recipe
            .replay_subscriptions()
            .is_some_and(|a| a.update.session == session),
        _ => false,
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
        let loaded = OriginWitness::load(conn, meta, origin)?;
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
        let loaded = OriginWitness::load(conn, meta, origin)?;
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
    /// Its payload, its topic and its properties.
    const fn content(&self) -> u64 {
        self.length + self.own_bytes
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
    pub(crate) topics: BTreeMap<Vec<u8>, RetainedEntry>,
    pub(crate) by_pub: BTreeMap<PublicationId, usize>,
    pub(crate) total_bytes: u64,
    /// The logical bytes the cold inventory reader charges for these rows.
    pub(crate) read_charge: usize,
}

/// What the cold inventory reader charges against its budget for one row.
fn read_charge(topic: &[u8], entry: &RetainedEntry) -> usize {
    256usize
        .saturating_add(topic.len())
        .saturating_add(entry.producer_client_id.len())
        .saturating_add(entry.producer_owner.as_ref().map_or(0, |owner| owner.len()))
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

/// The retained inventory as the current transaction sees it.
#[derive(Clone, Copy)]
struct Totals {
    count: usize,
    bytes: u64,
    read_charge: usize,
}

impl RetainedCache {
    pub(crate) fn apply_set(&mut self, topic: Vec<u8>, entry: RetainedEntry) {
        let charge = read_charge(&topic, &entry);
        if let Some(old) = self.topics.get(&topic) {
            let (old_publication, old_length) = (old.publication, old.content());
            let old_charge = read_charge(&topic, old);
            self.dec_pub(old_publication);
            self.total_bytes = self.total_bytes.saturating_sub(old_length);
            self.read_charge = self.read_charge.saturating_sub(old_charge);
        }
        *self.by_pub.entry(entry.publication).or_insert(0) += 1;
        self.total_bytes = self.total_bytes.saturating_add(entry.content());
        self.read_charge = self.read_charge.saturating_add(charge);
        self.topics.insert(topic, entry);
    }

    pub(crate) fn apply_remove(&mut self, topic: &[u8]) {
        if let Some(old) = self.topics.remove(topic) {
            self.dec_pub(old.publication);
            self.total_bytes = self.total_bytes.saturating_sub(old.content());
            self.read_charge = self.read_charge.saturating_sub(read_charge(topic, &old));
        }
    }

    fn dec_pub(&mut self, publication: PublicationId) {
        if let std::collections::btree_map::Entry::Occupied(mut slot) =
            self.by_pub.entry(publication)
        {
            let next = slot.get().saturating_sub(1);
            if next == 0 {
                slot.remove();
            } else {
                *slot.get_mut() = next;
            }
        }
    }

    /// Load and validate the full bounded `retained` inventory without copying
    /// payload bytes.
    fn load(conn: &Connection, meta: &Meta, budget: ReadBudget) -> Result<Self, Fault> {
        let mut cache = Self::default();
        let mut meter = reader::Meter::new(budget);
        let mut stmt = conn.prepare_cached(
            "SELECT \
             r.topic,r.publication,r.producer_client_id,p.topic,p.qos,p.retain,p.retained_version,\
             y.length,y.refs,length(y.bytes),p.expiry_domain,p.expiry_tick,p.expiry_interval,\
             p.source,p.payload,r.producer_owner,coalesce(length(p.properties),0) \
             FROM retained r LEFT JOIN publications p \
             ON p.id=r.publication \
             LEFT JOIN payloads y ON y.id=p.payload \
             ORDER BY r.topic LIMIT ?1",
        )?;
        let mut rows =
            stmt.query([i64::try_from(MAX_RETAINED_TOPICS + 1).map_err(|_| Fault::Corrupt)?])?;
        while let Some(row) = rows.next()? {
            if cache.topics.len() >= MAX_RETAINED_TOPICS {
                return Err(ReadError::LimitExceeded.into());
            }
            let topic = reader::borrow_blob(
                row,
                0,
                meta.limits
                    .max_topic_bytes
                    .min(budget.max_field_bytes)
                    .min(usize::from(u16::MAX)),
            )?;
            let client =
                reader::borrow_blob(row, 2, MAX_CLIENT_ID_BYTES.min(budget.max_field_bytes))?;
            let producer_owner = sessions::owner(row, 15)?;
            meter.charge(
                256usize
                    .checked_add(topic.len())
                    .and_then(|n| n.checked_add(client.len()))
                    .and_then(|n| n.checked_add(producer_owner.as_ref().map_or(0, Vec::len)))
                    .ok_or(ReadError::LimitExceeded)?,
            )?;
            if !readable(topic, client)
                || reader::borrow_blob(row, 3, meta.limits.max_topic_bytes)? != topic
                || row.get::<_, i64>(5)? != 1
                || !matches!(row.get_ref(6)?, rusqlite::types::ValueRef::Null)
            {
                return Err(Fault::Corrupt);
            }
            let qos = code_qos(row.get(4)?)?;
            let expiry = message_expiry::decode(row, 10)?;
            let length = blob_u64(reader::borrow_blob(row, 7, 8)?)?;
            if length == 0
                || length > meta.limits.max_payload_bytes as u64
                || blob_u64(reader::borrow_blob(row, 8, 8)?)? == 0
                || u64::try_from(row.get::<_, i64>(9)?).map_err(|_| Fault::Corrupt)? != length
            {
                return Err(Fault::Corrupt);
            }
            let properties = u64::try_from(row.get::<_, i64>(16)?).map_err(|_| Fault::Corrupt)?;
            let own_bytes = topic.len() as u64 + properties;
            let total = cache
                .total_bytes
                .checked_add(length + own_bytes)
                .ok_or(ReadError::LimitExceeded)?;
            if message_bytes(cache.topics.len() as u64 + 1, total) > meta.limits.retained_bytes() {
                return Err(ReadError::LimitExceeded.into());
            }
            let publication = PublicationId::from_be_slice(reader::borrow_blob(row, 1, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            let source = SessionId::from_be_slice(reader::borrow_blob(row, 13, 8)?)
                .map_err(|_| Fault::Corrupt)?;
            let payload = PayloadId::from_be_slice(reader::borrow_blob(row, 14, 32)?)
                .map_err(|_| Fault::Corrupt)?;
            let topic_owned = reader::copy_blob(row, 0, meta.limits.max_topic_bytes)?;
            let producer_client_id: std::sync::Arc<[u8]> = std::sync::Arc::from(client);
            cache.apply_set(
                topic_owned,
                RetainedEntry {
                    publication,
                    producer_client_id,
                    producer_owner: producer_owner.map(Into::into),
                    source,
                    qos,
                    payload,
                    length,
                    own_bytes,
                    expiry,
                },
            );
        }
        Ok(cache)
    }
}

pub(super) fn ensure_loaded<'a>(
    conn: &Connection,
    meta: &Meta,
    caches: &'a mut StoreCaches,
) -> Result<&'a RetainedCache, Fault> {
    if caches.retained.is_none() {
        caches.retained = Some(RetainedCache::load(conn, meta, inventory_budget(meta))?);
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

/// The inventory a cold read inside this transaction would find: the
/// cache, then the group's staged changes, then the member's. Its count and
/// logical read charge are checked against the read budget exactly where
/// the cold reader read the inventory, before the operation changes it.
fn effective_totals(
    meta: &Meta,
    base: &RetainedCache,
    group_delta: &TxDelta,
    member_delta: &TxDelta,
) -> Result<Totals, Fault> {
    let mut totals = Totals {
        count: base.topics.len(),
        bytes: base.total_bytes,
        read_charge: base.read_charge,
    };
    let group = group_delta
        .retained_changes
        .iter()
        .filter(|(topic, _)| !member_delta.retained_changes.contains_key(*topic));
    for (topic, change) in group.chain(&member_delta.retained_changes) {
        if let Some(old) = base.topics.get(topic) {
            totals.count = totals.count.checked_sub(1).ok_or(Fault::Corrupt)?;
            totals.bytes = totals
                .bytes
                .checked_sub(old.content())
                .ok_or(Fault::Corrupt)?;
            totals.read_charge = totals
                .read_charge
                .checked_sub(read_charge(topic, old))
                .ok_or(Fault::Corrupt)?;
        }
        if let RetainedDelta::Set(new) = change {
            totals.count = totals.count.checked_add(1).ok_or(Fault::Corrupt)?;
            totals.bytes = totals
                .bytes
                .checked_add(new.content())
                .ok_or(Fault::Corrupt)?;
            totals.read_charge = totals
                .read_charge
                .checked_add(read_charge(topic, new))
                .ok_or(Fault::Corrupt)?;
        }
    }
    inventory_budget(meta).check_totals(totals.count, totals.read_charge)?;
    Ok(totals)
}

/// Returns `Some(true)` if `publication` is currently referenced by any live
/// retained topic, `Some(false)` if proven unreferenced, or `None` when the
/// retained cache has not been loaded yet.
pub(super) fn holds_publication(
    caches: &StoreCaches,
    group_delta: &TxDelta,
    member_delta: &TxDelta,
    publication: PublicationId,
) -> Option<bool> {
    let base = caches.retained.as_ref()?;
    let mut count = base.by_pub.get(&publication).copied().unwrap_or(0) as isize;
    for (topic, change) in &group_delta.retained_changes {
        if member_delta.retained_changes.contains_key(topic) {
            continue;
        }
        if base
            .topics
            .get(topic)
            .is_some_and(|e| e.publication == publication)
        {
            count -= 1;
        }
        if matches!(change, RetainedDelta::Set(e) if e.publication == publication) {
            count += 1;
        }
    }
    for (topic, change) in &member_delta.retained_changes {
        if base
            .topics
            .get(topic)
            .is_some_and(|e| e.publication == publication)
        {
            count -= 1;
        }
        if matches!(change, RetainedDelta::Set(e) if e.publication == publication) {
            count += 1;
        }
    }
    Some(count > 0)
}

fn for_each_retained<'a, F>(
    base: &'a RetainedCache,
    group_delta: &'a TxDelta,
    mut f: F,
) -> Guard<()>
where
    F: FnMut(&'a [u8], &'a RetainedEntry) -> Guard<()>,
{
    if group_delta.retained_changes.is_empty() {
        for (topic, entry) in &base.topics {
            f(topic.as_slice(), entry)?;
        }
        return Ok(());
    }
    let mut base_it = base.topics.iter().peekable();
    let mut delta_it = group_delta.retained_changes.iter().peekable();
    loop {
        match (base_it.peek(), delta_it.peek()) {
            (Some(&(bt, be)), Some(&(dt, dc))) => match bt.cmp(dt) {
                std::cmp::Ordering::Less => {
                    f(bt.as_slice(), be)?;
                    base_it.next();
                }
                std::cmp::Ordering::Greater => {
                    if let RetainedDelta::Set(entry) = dc {
                        f(dt.as_slice(), entry)?;
                    }
                    delta_it.next();
                }
                std::cmp::Ordering::Equal => {
                    if let RetainedDelta::Set(entry) = dc {
                        f(dt.as_slice(), entry)?;
                    }
                    base_it.next();
                    delta_it.next();
                }
            },
            (Some(&(bt, be)), None) => {
                f(bt.as_slice(), be)?;
                base_it.next();
            }
            (None, Some(&(dt, dc))) => {
                if let RetainedDelta::Set(entry) = dc {
                    f(dt.as_slice(), entry)?;
                }
                delta_it.next();
            }
            (None, None) => break,
        }
    }
    Ok(())
}

/// Materialize only bounded metadata. Payload lengths and reference counts are
/// validated without copying payload bytes, and producer fields are checked first.
pub(super) fn snapshot(
    conn: &Connection,
    meta: &Meta,
    budget: ReadBudget,
) -> Result<BTreeMap<Vec<u8>, RetainedRecord>, Fault> {
    let cache = RetainedCache::load(conn, meta, budget)?;
    Ok(cache
        .topics
        .into_iter()
        .map(|(topic, entry)| {
            (
                topic,
                RetainedRecord {
                    publication: entry.publication,
                    producer_client_id: entry.producer_client_id.to_vec(),
                    producer_owner: entry.producer_owner.as_deref().map(<[u8]>::to_vec),
                },
            )
        })
        .collect())
}

/// Drop one retained-owned reference, never an obligation or another owner's ref.
pub(super) fn release(conn: &Connection, meta: &mut Meta, publication: PublicationId) -> Guard<()> {
    let row = conn
        .prepare_cached(
            "SELECT p.payload,y.refs,y.length \
             FROM publications p JOIN payloads y ON y.id=p.payload \
             WHERE p.id=?1",
        )?
        .query_row([publication.to_be_bytes().as_slice()], |row| {
            Ok((
                reader::copy_blob(row, 0, 32)?,
                reader::copy_blob(row, 1, 8)?,
                reader::copy_blob(row, 2, 8)?,
            ))
        })?;
    let refs = blob_u64(&row.1)?.checked_sub(1).ok_or(Abort::Fault)?;
    release_reference(meta, blob_u64(&row.2)?, refs == 0).ok_or(Abort::Fault)?;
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

#[allow(clippy::too_many_arguments)]
fn release_cached(
    conn: &Connection,
    meta: &mut Meta,
    caches: &StoreCaches,
    group_delta: &TxDelta,
    member_delta: &TxDelta,
    publication: PublicationId,
    payload: PayloadId,
    length: u64,
) -> Guard<()> {
    let payload_bytes = payload.to_be_bytes();
    let deleted = conn
        .prepare_cached("DELETE FROM payloads WHERE id=?1 AND refs=?2")?
        .execute(params![payload_bytes.as_slice(), u64_blob(1).as_slice()])?;
    release_reference(meta, length, deleted == 1).ok_or(Abort::Fault)?;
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
    discard_completed_publication_cached(
        conn,
        meta,
        caches,
        group_delta,
        member_delta,
        publication,
    )?;
    Ok(())
}

/// The retained value of `topic` leaves for one whose content takes `new`
/// bytes, or for none.
#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_mutation(
    conn: &Connection,
    meta: &mut Meta,
    caches: &mut StoreCaches,
    group_delta: &TxDelta,
    member_delta: &mut TxDelta,
    topic: &[u8],
    new: Option<u64>,
) -> Guard<()> {
    let base = ensure_loaded(conn, meta, caches)?;
    let totals = effective_totals(meta, base, group_delta, member_delta)?;
    let old = current_entry(base, group_delta, member_delta, topic).cloned();
    if new.is_some() && old.is_none() && totals.count >= MAX_RETAINED_TOPICS {
        return refused(RejectReason::CapacityExceeded(Resource::References));
    }
    let existing = old.as_ref().map_or(0, RetainedEntry::content);
    let bytes = totals.bytes.checked_sub(existing).ok_or(Abort::Fault)?;
    let others = totals.count as u64 - u64::from(old.is_some());
    if message_bytes(
        others + u64::from(new.is_some()),
        bytes.saturating_add(new.unwrap_or(0)),
    ) > meta.limits.retained_bytes()
    {
        return refused(RejectReason::CapacityExceeded(Resource::PayloadBytes));
    }
    if let Some(old) = old {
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
        release_cached(
            conn,
            meta,
            caches,
            group_delta,
            member_delta,
            old.publication,
            old.payload,
            old.length,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn install(
    conn: &Connection,
    meta: &Meta,
    member_delta: &mut TxDelta,
    topic: &[u8],
    publication: PublicationId,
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
    // The cold inventory reader's predicate, and its field limits.
    let budget = inventory_budget(meta);
    if !readable(topic, client)
        || topic.len() > budget.max_field_bytes.min(usize::from(u16::MAX))
        || client.len() > MAX_CLIENT_ID_BYTES.min(budget.max_field_bytes)
    {
        return refused(RejectReason::PreconditionFailed);
    }
    // The overlay records only a row the statement inserted.
    if conn
        .prepare_cached(
            "INSERT INTO retained(topic,publication,producer_client_id,producer_owner) \
             VALUES(?1,?2,?3,?4)",
        )?
        .execute(params![
            topic,
            publication.to_be_bytes().as_slice(),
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
    let last = PublicationId::new(
        first.incarnation(),
        first.epoch(),
        first.owner(),
        PublicationSeq::new(
            first
                .sequence()
                .get()
                .checked_add(MAX_REPLAYS as u64 - 1)
                .ok_or(Abort::Fault)?,
        ),
    );
    if identity_was_used(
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
    let retained_count = effective_totals(
        meta,
        ensure_loaded(conn, meta, caches)?,
        delta,
        &TxDelta::default(),
    )?
    .count;
    // The producer filter of No Local reads the subscriber's client
    // identifier after the inventory, as the cold path did.
    let client = session_client_cached(conn, caches, delta, update.session)?;
    let base = caches.retained.as_ref().ok_or(Abort::Fault)?;
    // A retained message is served only if the subscriber may read it and
    // its producer may still write it (`check_retain_source`, which the
    // writer's policy answers through `can_write`), under the rights in
    // force at the replay.
    let access = caches.access.as_deref();
    let served = |topic: &[u8], entry: &RetainedEntry| {
        access.is_none_or(|policy| {
            policy.can_read(client.owner.as_deref(), &client.client_id, topic)
                && policy.can_write(
                    entry.producer_owner.as_deref(),
                    &entry.producer_client_id,
                    topic,
                )
        })
    };
    // A plan borrows its topic from the inventory: nothing is copied before
    // the references of every replay are charged.
    struct ReplayPlan<'a> {
        topic: &'a [u8],
        version: PublicationId,
        source: SessionId,
        pub_qos: Qos,
        payload: PayloadId,
        has_expiry: bool,
        granted: Qos,
    }
    let mut plans = Vec::new();
    // Each replay has a publication of its own, on the payload it shares.
    let mut copied = 0u64;
    let reserve = retained_count
        .saturating_mul(update.changes.len())
        .min(MAX_REPLAYS);
    plans
        .try_reserve_exact(reserve)
        .map_err(|_| ReadError::AllocationFailed)?;
    // Presence is evaluated at each wire-ordered step, not from the final projection.
    for (step, change) in update.changes.as_slice().iter().enumerate() {
        let name = change.topic.as_slice();
        let exists = conn
            .prepare_cached("SELECT 1 FROM routes WHERE topic=?1 AND session=?2 LIMIT 1")?
            .query_row(
                params![name, update.session.to_be_bytes().as_slice()],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        // Prior removals need an explicit false state, so derive from previous steps.
        let existed = update.changes.as_slice()[..step]
            .iter()
            .rfind(|c| c.topic == change.topic)
            .map_or(exists, |c| c.granted.is_some());
        if let Some(granted) = change.granted
            && (change.options.retain_handling() == 0
                || change.options.retain_handling() == 1 && !existed)
        {
            for_each_retained(base, delta, |topic, entry| {
                if mqttiumd_contract::topic::matches(name, topic)
                    && !(change.options.no_local()
                        && entry.producer_client_id.as_ref() == client.client_id.as_ref())
                    && served(topic, entry)
                {
                    let eligible = match (entry.expiry, observed) {
                        (None, _) => true,
                        (Some(expiry), Some(now)) => matches!(
                            expiry
                                .state(now)
                                .map_err(|_| Abort::Refused(RejectReason::PreconditionFailed))?,
                            ExpiryState::Fresh { .. }
                        ),
                        (Some(_), None) => false,
                    };
                    if eligible {
                        plans.push(ReplayPlan {
                            topic,
                            version: entry.publication,
                            source: entry.source,
                            pub_qos: entry.qos,
                            payload: entry.payload,
                            has_expiry: entry.expiry.is_some(),
                            granted,
                        });
                        copied += entry.own_bytes;
                    }
                }
                Ok(())
            })?;
        }
    }
    // Route update and every replay reference are one rollback-able decision.
    let mut facts = pubsub::updates(conn, meta, &mut caches.routes, update)?;
    #[cfg(test)]
    REPLAY_PLAN_TOPIC_BYTES.with(|cell| {
        // A plan borrows its topic: plans own no topic bytes.
        cell.set(Some(0));
    });
    charge(
        meta,
        Accounts {
            publication_bytes: copied,
            references: References::new(plans.len() as u64),
            ..Accounts::NONE
        },
    )?;
    let queued = plans
        .iter()
        .filter(|plan| plan.pub_qos.min(plan.granted) != Qos::AtMostOnce)
        .count();
    if let CommitFacts::SubscriptionsChanged { replayed, .. } = &mut facts {
        *replayed = u32::try_from(queued).map_err(|_| Abort::Fault)?;
    }
    for (index, plan) in plans.into_iter().enumerate() {
        let publication = PublicationId::new(
            first.incarnation(),
            first.epoch(),
            first.owner(),
            PublicationSeq::new(
                first
                    .sequence()
                    .get()
                    .checked_add(index as u64)
                    .ok_or(Abort::Fault)?,
            ),
        );
        let qos = plan.pub_qos.min(plan.granted);
        let payload_bytes = plan.payload.to_be_bytes();
        conn.prepare_cached(
            "INSERT INTO \
             publications(id,operation,source,qos,retain,payload,retained_version,expiry_domain,expiry_tick,expiry_interval,topic,properties) \
             SELECT \
             ?1,?2,?3,?4,1,?5,?6,expiry_domain,expiry_tick,expiry_interval,?7,properties \
             FROM publications WHERE id=?6",
        )?
        .execute(params![
            publication.to_be_bytes().as_slice(),
            update.operation.to_be_bytes().as_slice(),
            plan.source.to_be_bytes().as_slice(),
            qos_code(plan.pub_qos),
            payload_bytes.as_slice(),
            plan.version.to_be_bytes().as_slice(),
            plan.topic,
        ])?;
        if plan.has_expiry {
            meta.expiring_staged += 1;
        }
        conn.prepare_cached(
            "INSERT INTO \
             obligations(publication,idx,target,target_revision,qos,cause,phase,retain) \
             VALUES(?1,0,?2,?3,?4,2,1,1)",
        )?
        .execute(params![
            publication.to_be_bytes().as_slice(),
            update.session.to_be_bytes().as_slice(),
            update.session_revision.to_be_bytes().as_slice(),
            qos_code(qos),
        ])?;
        let refs: Vec<u8> = conn
            .prepare_cached("SELECT refs FROM payloads WHERE id=?1")?
            .query_row([payload_bytes.as_slice()], |row| {
                reader::copy_blob(row, 0, 8)
            })?;
        let refs = blob_u64(&refs)?.checked_add(1).ok_or(Abort::Fault)?;
        conn.prepare_cached("UPDATE payloads SET refs=?2 WHERE id=?1")?
            .execute(params![payload_bytes.as_slice(), u64_blob(refs).as_slice()])?;
    }
    Ok(facts)
}
