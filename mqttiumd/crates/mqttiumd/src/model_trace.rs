//! Records of the runtime's steps for the trace checks of the TLA+ models
//! (Lot 14, ADR 0072 §1 and §4), schema `mqttiumd-trace/v1`.
//!
//! An emission site calls [`emit`] with a closure that builds the record.
//! Without the test-only feature `model-trace`, [`emit`] is an
//! `#[inline(always)]` no-op that never calls the closure: the sites compile
//! to nothing. With it, a record is kept only while a recorder is installed
//! on the emitting thread ([`begin`]); the records of a thread are taken
//! with [`finish`].
//!
//! No lock is taken: each thread keeps its own buffer, each actor its own
//! sequence number (per thread, keyed by actor), and a cross-actor cause is
//! an explicit identifier, named by the sender and by the receiver. A lane
//! message is `lane<owner>:<n>`, the `n`-th message the coordinator sent on
//! that shard's lane, counted on each side (the lane is FIFO). Each record
//! also carries `ord`, its emission ordinal on its thread. Only the
//! deterministic replays, all actors on one thread, are recorded yet: there
//! `ord` is the order the actors' steps actually took, and the checker
//! requires a model path in that order. A run whose actors are on several
//! threads would need every thread's buffer and explicit synchronisation
//! edges between them; `ord` orders one thread's records only.
//!
//! The records, their labels and their observations are those of the design
//! of each family's check ("Trace check" in `models/shard-stop/README.md`
//! and `models/session-open-batch/README.md`). An operation is named by
//! `operation`, its store's random incarnation numbered on the thread so
//! that a recorded run is the same text each time.

#[cfg(all(feature = "model-trace", not(debug_assertions)))]
compile_error!(
    "the `model-trace` feature is test-only and cannot be built without debug assertions \
     (no release or dist executable may carry trace emission, ADR 0072)"
);

/// The actor a record belongs to.
#[cfg_attr(not(feature = "model-trace"), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Actor {
    /// The coordinator's thread, its stop path included.
    Coord,
    /// The writer's thread.
    Writer,
    /// The delivery shard of this owner.
    Shard(u64),
}

/// A cross-actor cause: what the record sends or receives.
#[cfg_attr(not(feature = "model-trace"), allow(dead_code))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    /// The next message on the coordinator lane of this shard owner.
    Lane(u64),
    /// A one-off cause, named the same on both sides.
    Named(String),
}

/// One record: the actor's step, its labels and what the actor observed
/// right after it.
#[cfg_attr(not(feature = "model-trace"), allow(dead_code))]
pub(crate) struct Record {
    pub(crate) actor: Actor,
    pub(crate) action: &'static str,
    pub(crate) shard: Option<u64>,
    pub(crate) kind: Option<&'static str>,
    pub(crate) obs: serde_json::Value,
    pub(crate) send: Option<Cause>,
    pub(crate) recv: Option<Cause>,
}

#[cfg_attr(not(feature = "model-trace"), allow(dead_code))]
impl Record {
    pub(crate) fn new(actor: Actor, action: &'static str, obs: serde_json::Value) -> Self {
        Self {
            actor,
            action,
            shard: None,
            kind: None,
            obs,
            send: None,
            recv: None,
        }
    }

    pub(crate) fn shard(mut self, owner: u64) -> Self {
        self.shard = Some(owner);
        self
    }

    pub(crate) fn kind(mut self, kind: &'static str) -> Self {
        self.kind = Some(kind);
        self
    }

    pub(crate) fn send(mut self, cause: Cause) -> Self {
        self.send = Some(cause);
        self
    }

    pub(crate) fn recv(mut self, cause: Cause) -> Self {
        self.recv = Some(cause);
        self
    }
}

/// Without the feature: nothing, and `record` is never called.
#[cfg(not(feature = "model-trace"))]
#[inline(always)]
pub(crate) fn emit(_record: impl FnOnce() -> Option<Record>) {}

#[cfg(all(test, feature = "test-hooks", feature = "model-trace"))]
pub(crate) use recording::{SCHEMA, begin, finish, incarnation};
#[cfg(feature = "model-trace")]
pub(crate) use recording::{binding, emit, operation};

#[cfg(feature = "model-trace")]
mod recording {
    use super::{Actor, Cause, Record};
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    /// The schema of a trace's header (ADR 0072 §4).
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) const SCHEMA: &str = "mqttiumd-trace/v1";

    /// What one thread recorded since [`begin`].
    #[derive(Default)]
    struct Recorder {
        lines: Vec<String>,
        /// Records this thread emitted: the next one's emission ordinal.
        emitted: u64,
        /// The next sequence number of each actor.
        seq: BTreeMap<String, u64>,
        /// Messages sent and received on each shard owner's lane.
        lane_sent: BTreeMap<u64, u64>,
        lane_received: BTreeMap<u64, u64>,
    }

    thread_local! {
        static RECORDER: RefCell<Option<Recorder>> = const { RefCell::new(None) };
        /// The store incarnations the records of this thread named, in
        /// order of appearance. Apart from the recorder: a record is built
        /// while the recorder is borrowed.
        static INCARNATIONS: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
    }

    /// Installs a recorder on this thread: from here on its sites record.
    /// Only the deterministic replays (`test-hooks`) install one yet.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn begin() {
        RECORDER.with(|recorder| *recorder.borrow_mut() = Some(Recorder::default()));
        INCARNATIONS.with(|seen| seen.borrow_mut().clear());
    }

    /// An operation's identity in a record, `<incarnation>:<owner>:<epoch>:<sequence>`.
    /// The store's incarnation is random; it is named by its number, from
    /// 1, in order of appearance on this thread since [`begin`]: distinct
    /// operations stay distinct, and a recorded run is the same text each
    /// time.
    pub(crate) fn operation(id: mqttiumd_contract::ids::OperationId) -> String {
        format!(
            "{}:{}:{}:{}",
            incarnation(id.incarnation().get()),
            id.owner().get(),
            id.epoch().get(),
            id.sequence().get()
        )
    }

    /// A store incarnation's number on this thread, as `operation` names
    /// it: the incarnation of a store, recorded beside the operations, is
    /// compared with theirs.
    pub(crate) fn incarnation(raw: u64) -> usize {
        INCARNATIONS.with(|seen| {
            let mut seen = seen.borrow_mut();
            match seen.iter().position(|known| *known == raw) {
                Some(index) => index + 1,
                None => {
                    seen.push(raw);
                    seen.len()
                }
            }
        })
    }

    /// A session bound to a client, in a record: `[client, session,
    /// opening operation]` (`"none"` without one).
    pub(crate) fn binding(
        client: &[u8],
        session: mqttiumd_contract::ids::SessionId,
        opened_by: Option<mqttiumd_contract::ids::OperationId>,
    ) -> serde_json::Value {
        serde_json::json!([
            String::from_utf8_lossy(client),
            session.get().to_string(),
            opened_by.map_or_else(|| "none".to_owned(), operation),
        ])
    }

    /// Removes this thread's recorder and returns its records, one JSON
    /// object per line, in the order this thread emitted them.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn finish() -> Vec<String> {
        RECORDER
            .with(|recorder| recorder.borrow_mut().take())
            .map(|recorder| recorder.lines)
            .unwrap_or_default()
    }

    fn actor_name(actor: Actor) -> String {
        match actor {
            Actor::Coord => "coord".into(),
            Actor::Writer => "writer".into(),
            Actor::Shard(owner) => format!("shard{owner}"),
        }
    }

    /// Records what `record` builds, if this thread has a recorder.
    pub(crate) fn emit(record: impl FnOnce() -> Option<Record>) {
        RECORDER.with(|recorder| {
            let mut recorder = recorder.borrow_mut();
            let Some(recorder) = recorder.as_mut() else {
                return;
            };
            let Some(record) = record() else {
                return;
            };
            let actor = actor_name(record.actor);
            let seq = recorder.seq.entry(actor.clone()).or_insert(0);
            let mut line = serde_json::json!({
                "actor": actor,
                "seq": *seq,
                "action": record.action,
                "obs": record.obs,
            });
            *seq += 1;
            recorder.emitted += 1;
            line["ord"] = recorder.emitted.into();
            let name = |cause: Cause, counts: &mut BTreeMap<u64, u64>| match cause {
                Cause::Lane(owner) => {
                    let count = counts.entry(owner).or_insert(0);
                    *count += 1;
                    format!("lane{owner}:{count}")
                }
                Cause::Named(name) => name,
            };
            if let Some(owner) = record.shard {
                line["shard"] = owner.into();
            }
            if let Some(kind) = record.kind {
                line["kind"] = kind.into();
            }
            if let Some(cause) = record.send {
                line["send"] = name(cause, &mut recorder.lane_sent).into();
            }
            if let Some(cause) = record.recv {
                line["recv"] = name(cause, &mut recorder.lane_received).into();
            }
            recorder.lines.push(line.to_string());
        });
    }
}
