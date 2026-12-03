//! `model-trace`: the records of the trace family `inline-lease`
//! (`models/inline-lease/README.md`, "Trace check"). A pool's coordinator
//! records on the thread that drives it; its shards record on their own
//! threads, each for the run its pool names, and hand their buffers over
//! when they exit.

use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use mqttiumd_contract::ids::{OperationId, SessionId};
use mqttiumd_core::owner::DelegatedClaim;

use super::CoordToShard;
use crate::model_trace::{Actor, Cause, Record};

/// The run a pool's threads record for (0: none) and the one session
/// they trace. Owned by the pool, handed to each of its shards.
#[derive(Default)]
pub(crate) struct LeaseTrace {
    pub(crate) run: AtomicU64,
    pub(crate) session: AtomicU64,
}

impl LeaseTrace {
    /// The run, if `session` is the traced session of a recorded run.
    pub(super) fn traced(&self, session: SessionId) -> Option<u64> {
        let run = self.run.load(Ordering::Acquire);
        (run != 0 && self.session.load(Ordering::Acquire) == session.get()).then_some(run)
    }

    /// The run and the traced session, if a run is recorded.
    pub(super) fn recorded(&self) -> Option<(u64, u64)> {
        let run = self.run.load(Ordering::Acquire);
        (run != 0).then(|| (run, self.session.load(Ordering::Acquire)))
    }
}

thread_local! {
    /// The `LeaseTrace` of the pool this shard thread works for.
    static SHARD: RefCell<Option<Arc<LeaseTrace>>> = const { RefCell::new(None) };
    /// What the last reservation on this thread read: `dirty_seq`, then
    /// `acked_dirty_seq` (0: not read).
    static RESERVE_READ: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

/// A shard thread records for its pool's runs from here on.
pub(super) fn enter_shard(trace: Arc<LeaseTrace>) {
    SHARD.with(|shard| *shard.borrow_mut() = Some(trace));
}

/// Records what `record` builds, given the traced session, on this shard
/// thread, if its pool records a run and `session` (any message of the
/// lane: `None`) is the traced session.
pub(super) fn shard_emit(session: Option<SessionId>, record: impl FnOnce(u64) -> Record) {
    let recorded = SHARD.with(|shard| {
        let shard = shard.borrow();
        let (run, traced) = shard.as_ref()?.recorded()?;
        session
            .is_none_or(|session| session.get() == traced)
            .then_some((run, traced))
    });
    if let Some((run, traced)) = recorded {
        crate::model_trace::emit_product(run, "lease", "dshard", || record(traced));
    }
}

/// `try_reserve_inner` notes what it read.
#[inline(always)]
pub(super) fn reserve_read(dirty: u64, acked: u64) {
    RESERVE_READ.with(|read| read.set((dirty, acked)));
}

/// What the last reservation on this thread read, cleared.
pub(super) fn take_reserve_read() -> (u64, u64) {
    RESERVE_READ.with(|read| read.replace((0, 0)))
}

/// An operation's identity in a record, as stored:
/// `<incarnation>:<owner>:<epoch>:<sequence>`.
pub(super) fn operation(id: OperationId) -> String {
    format!(
        "{}:{}:{}:{}",
        id.incarnation().get(),
        id.owner().get(),
        id.epoch().get(),
        id.sequence().get()
    )
}

fn claims<'c>(claims: impl Iterator<Item = &'c DelegatedClaim>) -> serde_json::Value {
    claims
        .map(|claim| serde_json::json!([operation(claim.claim_operation), claim.packet_id.get()]))
        .collect::<Vec<_>>()
        .into()
}

/// A message of the coordinator's lane: its kind, whether it concerns
/// `traced`, and the traced session's claims it carries.
pub(super) fn message(msg: &CoordToShard, traced: u64) -> serde_json::Value {
    let mine = |session: SessionId| session.get() == traced;
    let (kind, concerns, carried) = match msg {
        CoordToShard::Attach { session, .. } => ("Attach", mine(*session), Vec::new()),
        CoordToShard::Detach { connection, .. } => ("Detach", mine(connection.session), Vec::new()),
        CoordToShard::Retire { session } => ("Retire", mine(*session), Vec::new()),
        CoordToShard::NotifyDirty { session, .. } => ("NotifyDirty", mine(*session), Vec::new()),
        CoordToShard::DirtyBarrier { session, .. } => ("DirtyBarrier", mine(*session), Vec::new()),
        CoordToShard::InlineCommitted { claims, .. } => {
            let carried: Vec<&DelegatedClaim> =
                claims.iter().filter(|claim| mine(claim.target)).collect();
            ("InlineCommitted", !carried.is_empty(), carried)
        }
        CoordToShard::Qos0Deliver { targets, .. } => (
            "Qos0Deliver",
            targets.iter().any(|target| mine(target.target)),
            Vec::new(),
        ),
        #[cfg(test)]
        CoordToShard::Test(_) => ("Test", false, Vec::new()),
        CoordToShard::MessagesExpired { deliveries } => (
            "MessagesExpired",
            deliveries.iter().any(|item| mine(item.target)),
            Vec::new(),
        ),
    };
    serde_json::json!({
        "msg": kind,
        "mine": concerns,
        "claims": claims(carried.into_iter()),
    })
}

/// The coordinator's record of `action`.
pub(super) fn coord(action: &'static str, obs: serde_json::Value) -> Record {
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

thread_local! {
    /// The committed inline claim the shard's core is stepping: its
    /// session, claim and identifier, and whether its record was emitted.
    static APPLYING: RefCell<Option<(SessionId, OperationId, u16, bool)>> =
        const { RefCell::new(None) };
}

/// The shard steps a committed inline claim: its row is inserted before
/// anything the step emits, so its record goes before theirs.
pub(super) fn apply_begin(session: SessionId, claim: OperationId, packet_id: u16) {
    APPLYING.with(|applying| *applying.borrow_mut() = Some((session, claim, packet_id, false)));
}

/// Records the row of the claim being stepped, once.
pub(super) fn apply_flush() {
    let pending = APPLYING.with(|applying| {
        let mut applying = applying.borrow_mut();
        let entry = applying.as_mut()?;
        if entry.3 {
            return None;
        }
        entry.3 = true;
        Some((entry.0, entry.1, entry.2))
    });
    if let Some((session, claim, packet_id)) = pending {
        shard_emit(Some(session), |_| {
            shard(
                "Apply",
                serde_json::json!({ "claim": operation(claim), "pid": packet_id }),
            )
        });
    }
}

/// The step of the claim ended: applied, its row is recorded if nothing
/// the step emitted recorded it; not applied, a row recorded is undone,
/// which no step of the model does.
pub(super) fn apply_end(applied: bool) {
    if applied {
        apply_flush();
    }
    let undone = APPLYING.with(|applying| applying.borrow_mut().take());
    if !applied && let Some((session, claim, packet_id, true)) = undone {
        shard_emit(Some(session), |_| {
            shard(
                "ApplyUndone",
                serde_json::json!({ "claim": operation(claim), "pid": packet_id }),
            )
        });
    }
}
