//! What the trace checks of the models record of a connection (`model-trace`).

use super::*;

/// What a connection keeps for its records.
#[derive(Default)]
pub(in crate::net) struct Traced {
    /// The run this connection's steps are recorded for
    /// (`transport-credit`), 0 for none.
    pub(super) run: AtomicU64,
    /// The takeover run associated with this connection.
    pub(super) family_run: AtomicU64,
    pub(super) family: AtomicU8,
    /// The core recorded its stop of this connection; a
    /// later `stop` of the core changes nothing and is not recorded.
    pub(super) core_stopped: AtomicBool,
    pub(super) removed: AtomicBool,
}

/// `model-trace`: a frame's identity in a record of the family
/// `transport-credit`, `<epoch>:<owner>:<sequence>@<session>:<generation>`.
pub(super) fn frame_id(correlation: Option<(EffectId, ConnectionKey)>) -> String {
    correlation.map_or_else(
        || "none".to_owned(),
        |(effect, key)| {
            format!(
                "{}:{}:{}@{}:{}",
                effect.epoch.get(),
                effect.owner.get(),
                effect.sequence.get(),
                key.session.get(),
                key.generation.get()
            )
        },
    )
}

/// `model-trace`: a receipt in a record, `[frame, kind]`.
pub(super) fn receipt_entry(written: &Written) -> serde_json::Value {
    let kind = match written {
        Written::NotStarted { .. } => "NotStarted",
        Written::Complete { .. } => "Complete",
        Written::Failed { .. } => "Failed",
        Written::Live(live) => live.end.name(),
    };
    serde_json::json!([frame_id(written.correlation()), kind])
}

/// `model-trace`: a receipt of `takeover`, `[frame, kind]` of a correlated
/// frame that is Complete or Failed: MTakeoverInFlight has no other.
pub(super) fn takeover_receipt(entry: &serde_json::Value) -> bool {
    entry[0] != "none" && (entry[1] == "Complete" || entry[1] == "Failed")
}

/// `model-trace`: a frame's identity, if it has one.
pub(super) fn credit_frame_some(frame: &str) -> Option<&str> {
    (frame != "none").then_some(frame)
}

pub(super) fn credit_record(
    action: &'static str,
    obs: serde_json::Value,
) -> crate::model_trace::Record {
    crate::model_trace::Record::new(crate::model_trace::Actor::Thread, action, obs)
}

impl ToCoreState {
    pub(super) fn section(&mut self) -> String {
        self.sections += 1;
        format!("rl:{}", self.sections)
    }
}

impl OutgoingState {
    pub(super) fn section(&mut self) -> String {
        self.sections += 1;
        format!("ol:{}", self.sections)
    }
}

/// A connection kept for the takeover trace after its peer leaves.
#[derive(Clone)]
pub struct TakeoverHandle {
    pub(super) core: Arc<ConnCore>,
}

impl TakeoverHandle {
    #[cfg(test)]
    /// load of `Link::finished` by the caller.
    pub(crate) fn link_finished(&self) -> bool {
        self.core.link.is_finished()
    }

    /// `takeover`: whether `finish_close` removed this connection's peer
    /// (`ConnCore::trace_removed`) and its close was not recorded yet.
    pub(crate) fn removed(&self) -> bool {
        self.core.traced.removed.load(Ordering::Relaxed)
    }

    /// `takeover`: the close of the removal is recorded.
    pub(crate) fn take_removed(&self) -> bool {
        self.core.traced.removed.swap(false, Ordering::Relaxed)
    }

    /// The planted defect of `takeover`: this connection's `stop` records
    /// the reason first (`ConnCore::planted_record_first`).
    #[cfg(test)]
    pub(crate) fn plant_record_first(&self) {
        self.core
            .probes
            .planted_record_first
            .store(true, Ordering::Relaxed);
    }

    /// Records this connection's steps for the lifecycle family of
    /// `component` (`detach`, `takeover`) in the run `run`, its task's
    /// thread named `thread` (`FAMILIES`).
    #[cfg(test)]
    pub(crate) fn record_family(&self, run: u64, component: &str, thread: &str) {
        let family = FAMILIES
            .iter()
            .position(|known| *known == (component, thread))
            .expect("a lifecycle family");
        self.core
            .traced
            .family
            .store(u8::try_from(family).unwrap(), Ordering::Relaxed);
        self.core.traced.family_run.store(run, Ordering::Relaxed);
    }
}

/// `model-trace`: the lifecycle families a connection may be recorded
/// for, by `ConnCore::family`: the component and the name of the task's
/// thread (`takeover`: the connection taken over, `old`, and the one that
/// takes it over, `new`).
const FAMILIES: [(&str, &str); 3] = [("", ""), ("takeover", "old"), ("takeover", "new")];

impl ConnCore {
    /// Whether this connection is recorded for the lifecycle family of
    /// `component`.
    pub(crate) fn traced(&self, component: &str) -> bool {
        self.traced.family_run.load(Ordering::Relaxed) != 0
            && FAMILIES[usize::from(self.traced.family.load(Ordering::Relaxed))].0 == component
    }

    /// The name of this connection's role in `takeover` (`old`, `new`),
    /// which its task's thread carries.
    pub(super) fn role(&self) -> &'static str {
        FAMILIES[usize::from(self.traced.family.load(Ordering::Relaxed))].1
    }

    /// Records a step of the core (the test thread of a `takeover` run)
    /// on this connection, if it is recorded for `takeover`.
    pub(super) fn trace_core(&self, record: impl FnOnce() -> crate::model_trace::Record) {
        if self.traced("takeover") {
            crate::model_trace::emit_in("takeover-core", record);
        }
    }

    /// The `n`-th holding of lock `lock` (`o`: the output, `r`: the lanes
    /// towards the core) as a `takeover` record names it, one lock name
    /// per role.
    pub(super) fn takeover_section(&self, lock: char, sections: &mut u64) -> String {
        *sections += 1;
        let name = match (lock, self.role()) {
            ('o', "old") => "ol",
            ('o', _) => "on",
            ('r', "old") => "rl",
            _ => "rn",
        };
        format!("{name}:{sections}")
    }

    /// The `takeover` records of a frame list: its correlated frames.
    pub(super) fn takeover_frames(
        frames: impl IntoIterator<Item = Option<(EffectId, ConnectionKey)>>,
    ) -> Vec<String> {
        frames
            .into_iter()
            .flatten()
            .map(|correlation| frame_id(Some(correlation)))
            .collect()
    }

    /// Records a step of this connection for the lifecycle family of
    /// `component`, if it is recorded for it, on `thread`.
    pub(crate) fn trace_family(
        &self,
        component: &'static str,
        thread: &'static str,
        record: impl FnOnce() -> crate::model_trace::Record,
    ) {
        if self.traced(component) {
            crate::model_trace::emit_product(
                self.traced.family_run.load(Ordering::Relaxed),
                component,
                thread,
                record,
            );
        }
    }

    /// Record removal once for the takeover trace.
    pub(super) fn trace_removed(&self) {
        if self.traced("takeover") {
            self.traced.removed.store(true, Ordering::Relaxed);
        }
    }

    /// A step `action` of this task on the frame of `correlation`
    /// (`takeover`): `Check`, `cancelled` read false before its write, or
    /// `Write`, its bytes written whole.
    pub(super) fn trace_takeover_task(
        &self,
        action: &'static str,
        correlation: Option<(EffectId, ConnectionKey)>,
    ) {
        if correlation.is_some() {
            self.trace_family("takeover", self.role(), || {
                credit_record(
                    action,
                    serde_json::json!({ "conn": self.role(), "frame": frame_id(correlation) }),
                )
            });
        }
    }

    /// Hands over this connection's recorder of its lifecycle family on
    /// this thread (its role's name), not another connection's of the run.
    pub(crate) fn hand_over_family(&self) {
        crate::model_trace::hand_over_thread(
            self.traced.family_run.load(Ordering::Relaxed),
            self.role(),
        );
    }

    pub(crate) fn trace_retired(&self) {
        self.trace_family("takeover", self.role(), || {
            credit_record("Flag", serde_json::json!({ "conn": self.role() })).send(
                crate::model_trace::Cause::Named(format!("finished:{}", self.role())),
            )
        });
    }

    /// Records the step `action` of the task on `frames`.
    pub(super) fn trace_frames(&self, action: &'static str, frames: Vec<String>) {
        self.trace("task", || {
            credit_record(action, serde_json::json!({ "frames": frames }))
        });
    }

    /// Records that bytes of `frames` left, if some did, at their first attempt.
    pub(super) fn trace_start(&self, sent: &Sent, frames: impl FnOnce() -> Vec<String>) {
        if matches!(sent, Sent::Whole | Sent::Part(_)) {
            self.trace_frames("Start", frames());
        }
    }

    /// Records a step of this connection, if it is recorded, on `thread`
    /// (`core` or `task`).
    pub(super) fn trace(
        &self,
        thread: &'static str,
        record: impl FnOnce() -> crate::model_trace::Record,
    ) {
        crate::model_trace::emit_product(
            self.traced.run.load(Ordering::Relaxed),
            "credit",
            thread,
            record,
        );
    }
}

/// The family of the order of one connection's output once a DISCONNECT is
/// queued (MDisconnectQueue): its sites record only in its recordings.
const DISCONNECT_QUEUE: &str = "disconnect-queue";

/// A frame submitted to a connection's output, as its records name it
/// (`DISCONNECT`, `PUBLISH:<topic>`, or its first byte), with its producer;
/// `None` unless this thread records `disconnect-queue`.
pub(super) fn trace_queue_frame(bytes: &[u8]) -> Option<String> {
    if !crate::model_trace::recording(DISCONNECT_QUEUE) {
        return None;
    }
    let name = match bytes.first() {
        Some(0xe0) => "DISCONNECT".to_owned(),
        Some(first) if first >> 4 == 3 && bytes.len() >= 4 => {
            let len = usize::from(u16::from_be_bytes([bytes[2], bytes[3]]));
            let topic = bytes.get(4..4 + len).unwrap_or_default();
            format!("PUBLISH:{}", String::from_utf8_lossy(topic))
        }
        first => format!("0x{:02x}", first.copied().unwrap_or(0)),
    };
    Some(name)
}

/// Records the decision under the output lock and the queue length after it.
pub(super) fn trace_queue_record(
    traced: Option<String>,
    label: &'static str,
    queued: usize,
) -> Option<crate::model_trace::Record> {
    let frame = traced?;
    let obs = serde_json::json!({"frame": frame, "queued": queued});
    Some(crate::model_trace::Record::new(
        crate::model_trace::Actor::Coord,
        label,
        obs,
    ))
}
