//! `model-trace`: the records of the trace family `inline-lease`
//! (`models/inline-lease/README.md`, "Trace check"). A pool's coordinator
//! records on the thread that drives it; the traced session's shard
//! records on its own thread, for the run its pool names, and hands its
//! buffer over when it exits.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use mqttiumd_contract::command::Recipe;
use mqttiumd_contract::ids::{DeliveryId, OperationId, SessionId};
use mqttiumd_core::owner::DelegatedClaim;

use super::CoordToShard;
use crate::model_trace::{Actor, Cause, Record};

/// The run a pool's threads record for (0: none), the one session they
/// trace and the owner of the shard expected to hold it. Owned by the
/// pool, handed to each of its shards.
#[derive(Default)]
pub(crate) struct LeaseTrace {
    pub(crate) run: AtomicU64,
    pub(crate) session: AtomicU64,
    pub(crate) owner: AtomicU64,
    /// The store's file, read by operation when a reply arrives.
    pub(crate) store: OnceLock<std::path::PathBuf>,
}

impl LeaseTrace {
    /// The run, if `session` is the traced session of a recorded run.
    pub(crate) fn traced(&self, session: SessionId) -> Option<u64> {
        let run = self.run.load(Ordering::Acquire);
        (run != 0 && self.session.load(Ordering::Acquire) == session.get()).then_some(run)
    }

    /// The run and the traced session, if a run is recorded.
    pub(crate) fn recorded(&self) -> Option<(u64, u64)> {
        let run = self.run.load(Ordering::Acquire);
        (run != 0).then(|| (run, self.session.load(Ordering::Acquire)))
    }
}

thread_local! {
    /// The `LeaseTrace` of the pool this shard thread works for, and the
    /// owner of this shard.
    static SHARD: RefCell<Option<(Arc<LeaseTrace>, u64)>> = const { RefCell::new(None) };
    /// What the last reservation on this thread read: `dirty_seq`,
    /// `acked_dirty_seq`, the cap and `in_flight` (0: not read).
    static RESERVE_READ: Cell<[u64; 4]> = const { Cell::new([0; 4]) };
    /// What the last `release_pi` on this thread did: the identifier, the
    /// bit `fetch_and` returned, whether `in_flight` was decremented.
    static RELEASED: Cell<Option<(u16, bool, bool)>> = const { Cell::new(None) };
}

thread_local! {
    /// The session the coordinator on this thread traces (0: none).
    static COORD_TRACED: Cell<u64> = const { Cell::new(0) };
}

/// The coordinator on this thread traces `session` (0: none), with the
/// recorder of its thread.
#[cfg(test)]
pub(crate) fn coord_trace(session: u64) {
    COORD_TRACED.with(|traced| traced.set(session));
    COORD_SUBMITTED.with(|submitted| submitted.borrow_mut().clear());
}

thread_local! {
    /// The admissions the coordinator on this thread submitted for the
    /// traced session.
    static COORD_SUBMITTED: RefCell<Vec<OperationId>> = const { RefCell::new(Vec::new()) };
}

/// The coordinator submitted the admission `operation` for the traced
/// session.
pub(crate) fn coord_submitted(operation: OperationId) {
    COORD_SUBMITTED.with(|submitted| submitted.borrow_mut().push(operation));
}

/// Whether the coordinator on this thread submitted `operation` for the
/// traced session.
pub(crate) fn coord_submitted_of(operation: OperationId) -> bool {
    COORD_SUBMITTED.with(|submitted| submitted.borrow().contains(&operation))
}

/// The session the coordinator on this thread traces.
pub(crate) fn coord_traced() -> Option<u64> {
    Some(COORD_TRACED.with(Cell::get)).filter(|session| *session != 0)
}

/// The shard thread of `owner` records for its pool's runs from here on.
pub(super) fn enter_shard(trace: Arc<LeaseTrace>, owner: u64) {
    SHARD.with(|shard| *shard.borrow_mut() = Some((trace, owner)));
}

/// Records what `record` builds, given the traced session, on this shard
/// thread, if its pool records a run, this shard is the one expected to
/// hold the traced session and `session` (any message of the lane:
/// `None`) is the traced session.
pub(super) fn shard_emit(session: Option<SessionId>, record: impl FnOnce(u64) -> Record) {
    let recorded = SHARD.with(|shard| {
        let shard = shard.borrow();
        let (trace, owner) = shard.as_ref()?;
        let (run, traced) = trace.recorded()?;
        (trace.owner.load(Ordering::Acquire) == *owner
            && session.is_none_or(|session| session.get() == traced))
        .then_some((run, traced))
    });
    if let Some((run, traced)) = recorded {
        crate::model_trace::emit_product(run, "lease", "dshard", || record(traced));
    }
}

/// `try_reserve_inner` notes what it read.
#[inline(always)]
pub(super) fn reserve_read(dirty: u64, acked: u64) {
    RESERVE_READ.with(|read| read.set([dirty, acked, 0, 0]));
}

/// `try_reserve_inner` notes the room it read: the cap and `in_flight`.
#[inline(always)]
pub(super) fn reserve_room(cap: u32, in_flight: u32) {
    RESERVE_READ.with(|read| {
        let [dirty, acked, ..] = read.get();
        read.set([dirty, acked, u64::from(cap), u64::from(in_flight)]);
    });
}

/// What the last reservation on this thread read, cleared.
pub(super) fn take_reserve_read() -> [u64; 4] {
    RESERVE_READ.with(|read| read.replace([0; 4]))
}

/// `release_pi` notes the bit its `fetch_and` cleared.
#[inline(always)]
pub(super) fn released(packet_id: u16, had: bool) {
    RELEASED.with(|note| note.set(Some((packet_id, had, false))));
}

/// `release_in_flight` notes whether it decremented `in_flight`.
#[inline(always)]
pub(super) fn decremented(done: bool) {
    RELEASED.with(|note| {
        if let Some((packet_id, had, _)) = note.get() {
            note.set(Some((packet_id, had, done)));
        }
    });
}

/// What the last `release_pi` on this thread did, cleared.
pub(super) fn take_released() -> Option<(u16, bool, bool)> {
    RELEASED.with(Cell::take)
}

/// An operation's identity in a record, as stored:
/// `<incarnation>:<owner>:<epoch>:<sequence>`.
pub(crate) fn operation(id: OperationId) -> String {
    format!(
        "{}:{}:{}:{}",
        id.incarnation().get(),
        id.owner().get(),
        id.epoch().get(),
        id.sequence().get()
    )
}

/// A delivery's identity in a record: its publication's identity and its
/// index, `<incarnation>:<owner>:<epoch>:<sequence>/<index>`.
pub(crate) fn delivery(id: DeliveryId) -> String {
    let publication = id.publication;
    format!(
        "{}:{}:{}:{}/{}",
        publication.incarnation().get(),
        publication.owner().get(),
        publication.epoch().get(),
        publication.sequence().get(),
        id.index
    )
}

fn claims<'c>(claims: impl Iterator<Item = &'c DelegatedClaim>) -> serde_json::Value {
    claims
        .map(|claim| {
            serde_json::json!([
                operation(claim.claim_operation),
                claim.packet_id.get(),
                delivery(claim.delivery)
            ])
        })
        .collect::<Vec<_>>()
        .into()
}

/// A message of the coordinator's lane: its kind, the sessions it
/// concerns, and the traced session's claims it carries.
pub(super) fn message(msg: &CoordToShard, traced: u64) -> serde_json::Value {
    let mut to: Vec<u64> = match msg {
        CoordToShard::Attach { session, .. }
        | CoordToShard::Retire { session }
        | CoordToShard::Qos0Hold { session, .. }
        | CoordToShard::NotifyDirty { session, .. }
        | CoordToShard::ReplayRoom { session, .. }
        | CoordToShard::DirtyBarrier { session, .. } => vec![session.get()],
        CoordToShard::Detach { connection, .. } => vec![connection.session.get()],
        CoordToShard::InlineCommitted { claims, .. } => {
            claims.iter().map(|claim| claim.target.get()).collect()
        }
        CoordToShard::Qos0Deliver(batch) => batch
            .targets
            .iter()
            .map(|target| target.target.get())
            .collect(),
        CoordToShard::Stored { receivers } => {
            receivers.iter().map(|(session, _)| session.get()).collect()
        }
        CoordToShard::Access { .. } => Vec::new(),
        #[cfg(test)]
        CoordToShard::Test(_) => Vec::new(),
        CoordToShard::MessagesExpired { deliveries } => {
            deliveries.iter().map(|item| item.target.get()).collect()
        }
    };
    to.sort_unstable();
    to.dedup();
    let kind = match msg {
        CoordToShard::Attach { .. } => "Attach",
        CoordToShard::Detach { .. } => "Detach",
        CoordToShard::Retire { .. } => "Retire",
        CoordToShard::Access { .. } => "Access",
        CoordToShard::Qos0Hold { .. } => "Qos0Hold",
        // For each of its receivers, the same event.
        CoordToShard::NotifyDirty { .. } | CoordToShard::Stored { .. } => "NotifyDirty",
        CoordToShard::ReplayRoom { .. } => "ReplayRoom",
        CoordToShard::DirtyBarrier { .. } => "DirtyBarrier",
        CoordToShard::InlineCommitted { .. } => "InlineCommitted",
        CoordToShard::Qos0Deliver(_) => "Qos0Deliver",
        #[cfg(test)]
        CoordToShard::Test(_) => "Test",
        CoordToShard::MessagesExpired { .. } => "MessagesExpired",
    };
    let carried = match msg {
        CoordToShard::InlineCommitted { claims: of, .. } => {
            claims(of.iter().filter(|claim| claim.target.get() == traced))
        }
        _ => serde_json::json!([]),
    };
    serde_json::json!({
        "msg": kind,
        "to": to.iter().map(u64::to_string).collect::<Vec<_>>(),
        "claims": carried,
    })
}

/// What an admission's recipe commits for the traced session: its
/// operation and the session's inline claims, `[operation, identifier,
/// delivery]` each; `None` if the recipe names no delivery to it.
pub(crate) fn submitted(recipe: &Recipe, traced: u64) -> Option<serde_json::Value> {
    let (admission, claimed): (_, Vec<_>) = match recipe {
        Recipe::AdmitPublication(admission) => (admission, Vec::new()),
        Recipe::ClaimedPublication(claimed) => (&claimed.admission, vec![claimed.claim]),
        Recipe::MultiClaimedPublication(claimed) => {
            (&claimed.admission, claimed.claims.as_slice().to_vec())
        }
        _ => return None,
    };
    let targets = admission.targets.as_slice();
    if !targets.iter().any(|target| target.session.get() == traced) {
        return None;
    }
    let op = operation(admission.operation);
    let carried: Vec<_> = claimed
        .iter()
        .filter_map(|claim| {
            let target = targets.get(usize::from(claim.target_index))?;
            (target.session.get() == traced)
                .then(|| serde_json::json!([op, claim.packet_id.get(), delivery(target.delivery)]))
        })
        .collect();
    Some(serde_json::json!({ "op": op, "claims": carried }))
        .inspect(|_| coord_submitted(admission.operation))
}

/// The coordinator's record of `action`.
pub(crate) fn coord(action: &'static str, obs: serde_json::Value) -> Record {
    Record::new(Actor::Coord, action, obs)
}

/// The shard thread's record of `action`.
pub(super) fn shard(action: &'static str, obs: serde_json::Value) -> Record {
    Record::new(Actor::Thread, action, obs)
}

/// The claims of a committed batch for `traced`.
pub(super) fn batch_claims(claims_of: &[DelegatedClaim], traced: u64) -> serde_json::Value {
    claims(
        claims_of
            .iter()
            .filter(|claim| claim.target.get() == traced),
    )
}

/// The bits of a lease's bitmap, as packet identifiers.
pub(crate) fn identifiers(used_pi: &[u64; 8]) -> Vec<u16> {
    let mut ids = Vec::new();
    for (word_idx, word) in used_pi.iter().enumerate() {
        for bit in 0..64 {
            if word & (1u64 << bit) != 0 {
                ids.push(u16::try_from(word_idx * 64 + bit + 1).unwrap_or(u16::MAX));
            }
        }
    }
    ids
}

/// The lane edge of a message on `owner`'s lane.
pub(super) fn lane(owner: u64) -> Cause {
    Cause::Lane(owner)
}

/// The edge of the subscriber's PUBACK of `packet_id`.
pub(crate) fn puback(packet_id: u16) -> Cause {
    Cause::Named(format!("puback{packet_id}"))
}

/// The committed inline claim the shard's core is stepping.
#[derive(Clone, Copy)]
struct Applying {
    session: SessionId,
    claim: OperationId,
    packet_id: u16,
    delivery: DeliveryId,
    /// Whether its record was emitted, by an emission of the step.
    flushed: bool,
}

thread_local! {
    static APPLYING: Cell<Option<Applying>> = const { Cell::new(None) };
}

/// The shard steps a committed inline claim: its row is inserted before
/// anything the step emits, so its record goes before theirs.
pub(super) fn apply_begin(claim: &DelegatedClaim) {
    APPLYING.with(|applying| {
        applying.set(Some(Applying {
            session: claim.target,
            claim: claim.claim_operation,
            packet_id: claim.packet_id.get(),
            delivery: claim.delivery,
            flushed: false,
        }));
    });
}

fn apply_record(applying: Applying, inserted: Option<bool>) {
    shard_emit(Some(applying.session), |_| {
        shard(
            "Apply",
            serde_json::json!({
                "claim": operation(applying.claim),
                "pid": applying.packet_id,
                "delivery": delivery(applying.delivery),
                "inserted": inserted,
            }),
        )
    });
}

/// An emission of the step: the core inserted the claim's row, the one
/// path of the step that emits (`Owner::step_shard_inline_committed`).
pub(super) fn apply_flush() {
    let pending = APPLYING.with(|applying| {
        let mut entry = applying.get()?;
        if entry.flushed {
            return None;
        }
        entry.flushed = true;
        applying.set(Some(entry));
        Some(entry)
    });
    if let Some(entry) = pending {
        apply_record(entry, Some(true));
    }
}

/// The session's rows in the shard's core and whether one holds
/// `packet_id`, as `Owner::shard_inline_eligibility` reads them (`None`
/// where it reads nothing).
pub(super) fn rows(rows: Option<(usize, [u64; 8])>, packet_id: u16) -> Option<(usize, bool)> {
    let (count, used) = rows?;
    let bit = usize::from(packet_id)
        .checked_sub(1)
        .filter(|bit| *bit < 512)?;
    Some((count, used[bit / 64] & (1u64 << (bit % 64)) != 0))
}

/// The step of the claim ended, `applied` or not, the session's rows read
/// before and after it. Applied, its row is recorded if nothing the step
/// emitted recorded it: inserted when the rows grew by the claim's,
/// an existing row when they did not change, unknown otherwise. A
/// flushed record of a step that was not applied is undone, which no step
/// of the model does.
pub(super) fn apply_end(
    applied: bool,
    before: Option<(usize, bool)>,
    after: Option<(usize, bool)>,
) {
    let Some(entry) = APPLYING.with(Cell::take) else {
        return;
    };
    if !applied {
        if entry.flushed {
            shard_emit(Some(entry.session), |_| {
                shard(
                    "ApplyUndone",
                    serde_json::json!({
                        "claim": operation(entry.claim),
                        "pid": entry.packet_id,
                    }),
                )
            });
        }
        return;
    }
    if entry.flushed {
        return;
    }
    let inserted = match (before, after) {
        (Some((rows, false)), Some((grown, true))) if grown == rows + 1 => Some(true),
        (Some(was), Some(is)) if was == is => Some(false),
        _ => None,
    };
    apply_record(entry, inserted);
}
