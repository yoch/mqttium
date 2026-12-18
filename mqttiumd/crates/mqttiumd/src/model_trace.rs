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
//! also carries `ord`, its emission ordinal on its thread. In the
//! deterministic replays, all actors on one thread, `ord` is the order the
//! actors' steps actually took, and the checker requires a model path in
//! that order. A run on real threads ([`begin_thread`]) records on each
//! thread its own buffer, handed over at the end of the thread's work
//! ([`finish_thread`]); `ord` orders that thread's records only, each
//! record names its `thread`, and the order between threads is only the
//! one its synchronisation edges give: a cause sent and received, and the
//! lock sections a record ran in (`sync`, counted by the lock's holders
//! under that lock). No clock and no counter shared by the threads orders
//! them.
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
    /// The actor the emitting thread was named for ([`begin_thread`]).
    Thread,
    /// The store, read from its file by the replay once the writer is gone.
    #[cfg_attr(not(all(test, feature = "test-hooks")), allow(dead_code))]
    Store,
    /// A connection's socket task, as the fixture that holds it sees it.
    #[cfg_attr(not(all(test, feature = "test-hooks")), allow(dead_code))]
    Task,
    /// The client end of a connection's socket.
    #[cfg_attr(not(all(test, feature = "test-hooks")), allow(dead_code))]
    Client,
    /// What a replay does outside the broker: a signal raised, the clock
    /// moved, the run at rest.
    #[cfg_attr(not(all(test, feature = "test-hooks")), allow(dead_code))]
    Env,
}

/// A cross-actor cause: what the record sends or receives.
#[cfg_attr(not(feature = "model-trace"), allow(dead_code))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Cause {
    /// The next message on the coordinator lane of this shard owner.
    Lane(u64),
    /// A one-off cause, named the same on both sides.
    Named(String),
    /// The next message of this kind, `<kind>:<n>`, counted on each side:
    /// the `n`-th the sender sent, the `n`-th the receiver took (a FIFO
    /// lane).
    Counted(&'static str),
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
    /// A run on real threads: the lock sections the step ran in, each
    /// `<lock>:<n>`, the `n`-th holding of that lock counted by its
    /// holders; section `n` ended before section `n + 1` began.
    pub(crate) sync: Vec<String>,
    /// The family whose recording alone keeps this record
    /// (`begin_exclusive`); `None`: any recording that is not exclusive.
    pub(crate) family: Option<&'static str>,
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
            sync: Vec::new(),
            family: None,
        }
    }

    /// The record is kept by the recording of `family` alone when that
    /// recording is exclusive (`begin_exclusive`).
    pub(crate) fn family(mut self, family: &'static str) -> Self {
        self.family = Some(family);
        self
    }

    pub(crate) fn sync(mut self, section: String) -> Self {
        self.sync.push(section);
        self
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

#[cfg(all(test, feature = "model-trace"))]
pub(crate) use recording::SCHEMA;
#[cfg(all(test, feature = "test-hooks", feature = "model-trace"))]
pub(crate) use recording::{begin, begin_exclusive, begin_family, finish, incarnation};
#[cfg(all(test, feature = "model-trace"))]
pub(crate) use recording::{begin_thread, finish_thread, handed, holding};
#[cfg(feature = "model-trace")]
pub(crate) use recording::{
    binding, effect, emit, emit_in, emit_product, hand_over, hand_over_thread, operation,
    recording, records,
};

#[cfg(feature = "model-trace")]
mod recording {
    use super::{Actor, Cause, Record};
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    /// The schema of a trace's header (ADR 0072 §4).
    #[cfg(test)]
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
        /// Messages of each counted kind sent and received.
        counted_sent: BTreeMap<&'static str, u64>,
        counted_received: BTreeMap<&'static str, u64>,
        /// A run on real threads: this thread's name, which its records
        /// carry, and the components it records ([`begin_thread`]).
        thread: Option<String>,
        components: &'static [&'static str],
        /// A recorder a product thread installed for itself
        /// ([`emit_product`]): the run its buffer is handed over to.
        handover: Option<u64>,
    }

    impl Recorder {
        /// Appends `record`, numbered on this recorder.
        fn push(&mut self, record: Record) {
            let actor = actor_name(record.actor, self.thread.as_ref());
            let seq = self.seq.entry(actor.clone()).or_insert(0);
            let mut line = serde_json::json!({
                "actor": actor,
                "seq": *seq,
                "action": record.action,
                "obs": record.obs,
            });
            *seq += 1;
            self.emitted += 1;
            line["ord"] = self.emitted.into();
            let name =
                |cause: Cause,
                 counts: &mut BTreeMap<u64, u64>,
                 counted: &mut BTreeMap<&'static str, u64>| match cause {
                    Cause::Lane(owner) => {
                        let count = counts.entry(owner).or_insert(0);
                        *count += 1;
                        format!("lane{owner}:{count}")
                    }
                    Cause::Named(name) => name,
                    Cause::Counted(kind) => {
                        let count = counted.entry(kind).or_insert(0);
                        *count += 1;
                        format!("{kind}:{count}")
                    }
                };
            if let Some(owner) = record.shard {
                line["shard"] = owner.into();
            }
            if let Some(kind) = record.kind {
                line["kind"] = kind.into();
            }
            if let Some(cause) = record.send {
                line["send"] = name(cause, &mut self.lane_sent, &mut self.counted_sent).into();
            }
            if let Some(cause) = record.recv {
                line["recv"] =
                    name(cause, &mut self.lane_received, &mut self.counted_received).into();
            }
            if let Some(thread) = &self.thread {
                let mut sync = record.sync;
                HOLDING.with(|held| {
                    for section in held.borrow().iter() {
                        if !sync.contains(section) {
                            sync.push(section.clone());
                        }
                    }
                });
                line["thread"] = thread.clone().into();
                line["sync"] = sync.into();
            }
            self.lines.push(line.to_string());
        }
    }

    /// The buffers product threads handed over, by run. Locked once per
    /// hand-over, never on the emission path.
    static HANDED: std::sync::Mutex<Vec<(u64, Vec<String>)>> = std::sync::Mutex::new(Vec::new());

    impl Drop for Recorder {
        /// A product thread's recorder hands its buffer over when it is
        /// removed ([`hand_over`]) or when its thread exits.
        fn drop(&mut self) {
            if let Some(run) = self.handover
                && !self.lines.is_empty()
                && let Ok(mut handed) = HANDED.lock()
            {
                handed.push((run, std::mem::take(&mut self.lines)));
            }
        }
    }

    /// Records what `record` builds on a product thread the test does not
    /// own, for the run `run` (0: not recorded, nothing is done). A thread
    /// that has a recorder of its own ([`begin_thread`]) records as
    /// [`emit_in`] does. Otherwise the thread keeps one recorder per run
    /// and recorded thread name, installed at its first record, named
    /// `thread`, recording `component` only: the records of two runs, or of
    /// two recorded threads of one run, on one thread (two connections of
    /// one reactor) are never in one buffer, each numbered on its own, and
    /// each buffer is handed over to its run at [`hand_over`] of that run,
    /// [`hand_over_thread`] of that run and name, or at the thread's exit.
    pub(crate) fn emit_product(
        run: u64,
        component: &'static str,
        thread: &'static str,
        record: impl FnOnce() -> Record,
    ) {
        if run == 0 {
            return;
        }
        if RECORDER.with(|recorder| recorder.borrow().is_some()) {
            emit_in(component, record);
            return;
        }
        PRODUCT.with(|product| {
            let mut product = product.borrow_mut();
            let recorder = product.entry((run, thread)).or_insert_with(|| {
                let mut installed = Recorder::default();
                installed.thread = Some(thread.to_owned());
                installed.components = product_components(component);
                installed.handover = Some(run);
                installed
            });
            if recorder.components.contains(&component) {
                recorder.push(record());
            }
        });
    }

    fn product_components(component: &'static str) -> &'static [&'static str] {
        match component {
            "credit" => &["credit"],
            "lease" => &["lease"],
            "detach" => &["detach"],
            "takeover" => &["takeover"],
            _ => &[],
        }
    }

    /// A product thread's defined flush point for the run `run`: the
    /// recorder it installed for that run ([`emit_product`]), if any, hands
    /// its buffer over and is removed. The other runs' recorders stay.
    pub(crate) fn hand_over(run: u64) {
        let recorders: Vec<Recorder> = PRODUCT.with(|product| {
            let mut product = product.borrow_mut();
            let keys: Vec<_> = product
                .keys()
                .filter(|(of, _)| *of == run)
                .copied()
                .collect();
            keys.into_iter()
                .filter_map(|key| product.remove(&key))
                .collect()
        });
        drop(recorders);
    }

    /// [`hand_over`] of the recorder of run `run` named `thread` only: a
    /// connection of a run that another connection of it shares a thread
    /// with hands its own buffer over.
    pub(crate) fn hand_over_thread(run: u64, thread: &str) {
        let recorder = PRODUCT.with(|product| {
            let mut product = product.borrow_mut();
            let key = product
                .keys()
                .find(|(of, name)| *of == run && *name == thread)
                .copied();
            key.and_then(|key| product.remove(&key))
        });
        drop(recorder);
    }

    /// The buffers handed over to `run`, removed.
    #[cfg(test)]
    pub(crate) fn handed(run: u64) -> Vec<Vec<String>> {
        let Ok(mut handed) = HANDED.lock() else {
            return Vec::new();
        };
        let (mine, others) = std::mem::take(&mut *handed)
            .into_iter()
            .partition(|(of, _)| *of == run);
        *handed = others;
        mine.into_iter().map(|(_, lines)| lines).collect()
    }

    thread_local! {
        static RECORDER: RefCell<Option<Recorder>> = const { RefCell::new(None) };
        /// The recorders a product thread installed for itself, by run
        /// ([`emit_product`]).
        static PRODUCT: RefCell<BTreeMap<(u64, &'static str), Recorder>> =
            const { RefCell::new(BTreeMap::new()) };
        /// The lock sections this thread holds across the steps it records
        /// ([`holding`]): each record of a run on real threads names them.
        static HOLDING: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
        /// The store incarnations the records of this thread named, in
        /// order of appearance. Apart from the recorder: a record is built
        /// while the recorder is borrowed.
        static INCARNATIONS: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
        /// The family a recording names with [`begin_family`]: the sites of
        /// that family record only then. Apart from the recorder, as above.
        static FAMILY: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
        /// The recording of [`FAMILY`] keeps only the records of that
        /// family ([`begin_exclusive`]).
        static EXCLUSIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// Installs a recorder on this thread: from here on its sites record.
    /// Only the deterministic replays (`test-hooks`) install one yet.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn begin() {
        RECORDER.with(|recorder| *recorder.borrow_mut() = Some(Recorder::default()));
        INCARNATIONS.with(|seen| seen.borrow_mut().clear());
        FAMILY.with(|family| family.set(None));
        EXCLUSIVE.with(|exclusive| exclusive.set(false));
    }

    /// [`begin`], for a family whose sites record only in its own
    /// recordings ([`recording`]): they are on paths the other families'
    /// replays take too.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn begin_family(name: &'static str) {
        begin();
        FAMILY.with(|family| family.set(Some(name)));
    }

    /// [`begin_family`], keeping only the records of the family `name`
    /// (`Record::family`): its replay runs paths whose sites belong to
    /// other families and record whenever any recording is installed.
    #[cfg(all(test, feature = "test-hooks"))]
    pub(crate) fn begin_exclusive(name: &'static str) {
        begin_family(name);
        EXCLUSIVE.with(|exclusive| exclusive.set(true));
    }

    /// Whether this thread records the family `name` ([`begin_family`]).
    pub(crate) fn recording(name: &str) -> bool {
        FAMILY.with(|family| family.get() == Some(name))
    }

    /// An effect's identity in a record, `<epoch>:<owner>:<sequence>`.
    pub(crate) fn effect(id: mqttiumd_contract::ids::EffectId) -> String {
        format!(
            "{}:{}:{}",
            id.epoch.get(),
            id.owner.get(),
            id.sequence.get()
        )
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
        FAMILY.with(|family| family.set(None));
        EXCLUSIVE.with(|exclusive| exclusive.set(false));
        RECORDER
            .with(|recorder| recorder.borrow_mut().take())
            .map(|mut recorder| std::mem::take(&mut recorder.lines))
            .unwrap_or_default()
    }

    /// Installs a recorder on this thread for a run on real threads: its
    /// records carry `thread`, its sites of `components` record (a site of
    /// another component, or one emitted with [`emit`], records nothing),
    /// and [`Actor::Thread`] is named `thread`. Nothing is shared: the
    /// buffer is handed over by [`finish_thread`], at the end of the
    /// thread's work, and the order between threads is only the one their
    /// records name (`send`/`recv`, and the lock sections of `sync`).
    #[cfg(test)]
    pub(crate) fn begin_thread(thread: &str, components: &'static [&'static str]) {
        RECORDER.with(|recorder| {
            let mut installed = Recorder::default();
            installed.thread = Some(thread.to_owned());
            installed.components = components;
            *recorder.borrow_mut() = Some(installed);
        });
    }

    /// A thread that holds a lock across steps of the product, as a test
    /// does to fix a schedule: from `Some(section)` on, every record of
    /// this thread ran in that section of the lock too, until `None`.
    #[cfg(test)]
    pub(crate) fn holding(section: Option<String>) {
        HOLDING.with(|held| {
            let mut held = held.borrow_mut();
            held.clear();
            held.extend(section);
        });
    }

    /// Removes this thread's recorder and returns its records in the order
    /// this thread emitted them: the hand-over of a thread's buffer.
    #[cfg(test)]
    pub(crate) fn finish_thread() -> Vec<String> {
        RECORDER
            .with(|recorder| recorder.borrow_mut().take())
            .map(|mut recorder| std::mem::take(&mut recorder.lines))
            .unwrap_or_default()
    }

    /// Whether this thread records `component` ([`begin_thread`]).
    pub(crate) fn records(component: &'static str) -> bool {
        RECORDER.with(|recorder| {
            recorder
                .borrow()
                .as_ref()
                .is_some_and(|recorder| recorder.components.contains(&component))
        })
    }

    /// Records what `record` builds if this thread records `component`
    /// ([`begin_thread`]). `record` runs under the lock of the step it
    /// records when the site holds one: a section counter it bumps is
    /// counted by the lock's holders only.
    pub(crate) fn emit_in(component: &'static str, record: impl FnOnce() -> Record) {
        let wanted = RECORDER.with(|recorder| {
            recorder
                .borrow()
                .as_ref()
                .is_some_and(|recorder| recorder.components.contains(&component))
        });
        if wanted {
            push(|| Some(record()));
        }
    }

    fn actor_name(actor: Actor, thread: Option<&String>) -> String {
        match actor {
            Actor::Coord => "coord".into(),
            Actor::Writer => "writer".into(),
            Actor::Shard(owner) => format!("shard{owner}"),
            Actor::Thread => thread.cloned().unwrap_or_else(|| "thread".into()),
            Actor::Store => "store".into(),
            Actor::Task => "task".into(),
            Actor::Client => "client".into(),
            Actor::Env => "env".into(),
        }
    }

    /// Records what `record` builds, if this thread has a recorder of a
    /// deterministic replay ([`begin`]): a recorder of a run on real
    /// threads records its components only ([`emit_in`]).
    pub(crate) fn emit(record: impl FnOnce() -> Option<Record>) {
        let replay = RECORDER.with(|recorder| {
            recorder
                .borrow()
                .as_ref()
                .is_some_and(|recorder| recorder.thread.is_none())
        });
        if replay {
            push(record);
        }
    }

    fn push(record: impl FnOnce() -> Option<Record>) {
        RECORDER.with(|recorder| {
            let mut recorder = recorder.borrow_mut();
            let Some(recorder) = recorder.as_mut() else {
                return;
            };
            let Some(record) = record() else {
                return;
            };
            if EXCLUSIVE.with(std::cell::Cell::get)
                && record.family != FAMILY.with(std::cell::Cell::get)
            {
                return;
            }
            recorder.push(record);
        });
    }
}
