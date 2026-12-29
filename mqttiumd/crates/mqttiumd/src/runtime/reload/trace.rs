//! The records of a configuration reload's event for the trace check of
//! MPolicyReload (`models/policy-reload/README.md`, "Trace check"): the
//! coordinator's pass in its three parts (`Head`: the writer's answers,
//! `reload_if_asked`, `dispatch`; `Step`: `reload_progress`; `Drain`: the
//! rest of the pass and its end), each with what the event holds after
//! it; the writer's run of a page (`Exec`, in `writer.rs`) and the hand-over
//! of its answer (`Deliver`). They record only in a recording of this
//! family.
use std::cell::Cell;
use std::time::Instant;

use serde_json::{Value, json};

use super::super::{PassEnd, Runnable, Runtime};
use super::Event;
use crate::model_trace::{Actor, Cause, Record};

/// The family of these records.
pub(crate) const FAMILY: &str = "policy-reload";

thread_local! {
    /// The step sent a page of the reconcile request (`reload_send_page`).
    static SENT: Cell<bool> = const { Cell::new(false) };
    /// The head applied the answer to a page (`reconcile_page_done`).
    static ANSWERED: Cell<bool> = const { Cell::new(false) };
}

/// `reload_send_page` handed a page to the writer.
pub(super) fn page_sent() {
    SENT.with(|sent| sent.set(true));
}

/// `reconcile_page_done` took the answer to the page out.
pub(super) fn page_answered() {
    ANSWERED.with(|answered| answered.set(true));
}

/// A record of this family.
fn record(actor: Actor, action: &'static str, obs: Value) -> Record {
    Record::new(actor, action, obs).family(FAMILY)
}

/// The writer's run of a page of `Request::PolicyReconcile` (`Exec`): the
/// generation of its request, whether it resumes after a cursor, what the
/// store answered (`deferred`, `more` or `done`), whether the page removed
/// a copy, and the store's claim fence after it.
pub(crate) fn exec(
    generation: u64,
    resumed: bool,
    result: Result<(bool, usize), ()>,
    purging: Option<bool>,
) -> Option<Record> {
    if !crate::model_trace::recording(FAMILY) {
        return None;
    }
    let (outcome, removed) = match result {
        Err(()) => ("deferred", false),
        Ok((true, removed)) => ("more", removed != 0),
        Ok((false, removed)) => ("done", removed != 0),
    };
    Some(
        record(
            Actor::Writer,
            "Exec",
            json!({
                "g": generation,
                "resumed": resumed,
                "outcome": outcome,
                "removed": removed,
                "purging": purging,
            }),
        )
        .recv(Cause::Counted("page")),
    )
}

/// The writer handed the answer to a page of `generation` to the
/// coordinator (`Deliver`).
pub(crate) fn deliver(generation: u64) -> Option<Record> {
    if !crate::model_trace::recording(FAMILY) {
        return None;
    }
    Some(
        record(Actor::Writer, "Deliver", json!({ "g": generation })).send(Cause::Counted("answer")),
    )
}

impl Runtime<'_> {
    /// Tests: the generation of the event under way.
    #[cfg(test)]
    pub(in crate::runtime) fn trace_event_generation(&self) -> Option<u64> {
        self.reload.event.as_deref().map(|event| event.generation)
    }

    /// What the event and the reload hold now, as the records carry it.
    fn trace_state(&self) -> Value {
        let event = self
            .reload
            .event
            .as_deref()
            .map(|event| self.trace_event(event));
        json!({
            "gen": self.reload.generation,
            "pending": self.reload.pending.is_some(),
            "event": event,
        })
    }

    /// The event's fields; the sessions of its removed principals (held,
    /// unbound, with a revocation the lifecycle holds) and whether one is
    /// being opened; the CONNECTs it holds.
    fn trace_event(&self, event: &Event) -> Value {
        let revoking: Vec<_> = self
            .revoked_sessions(&event.removed)
            .into_iter()
            .filter_map(|session| self.revoked_session(&event.removed, session))
            .collect();
        let unbound = revoking.iter().filter(|(_, bound)| !bound).count();
        let queued = revoking
            .iter()
            .filter(|(guard, _)| {
                self.lifecycle
                    .holds(&mqttiumd_contract::effects::Input::EndAbsentSession {
                        guard: *guard,
                        reason: mqttiumd_contract::session::SessionEndReason::PolicyRevoked,
                    })
            })
            .count();
        json!({
            "g": event.generation,
            "swapped": event.swapped,
            "page_out": event.page_out,
            "pages": event.pages,
            "purge_done": event.purge_done,
            "retry": event.retry_at.get().is_some(),
            "blocked": event.page_blocked,
            "expired": event.expired.len(),
            "refused": event.expired_refused,
            "sessions": revoking.len(),
            "unbound": unbound,
            "queued": queued,
            "opening": self.reload_opening(event),
            "held": event.held.len(),
        })
    }

    /// The head of a pass is over (`Head`): it took the answer to a page
    /// if one came.
    pub(in crate::runtime) fn trace_head(&self) {
        crate::model_trace::emit(|| {
            if !crate::model_trace::recording(FAMILY) {
                return None;
            }
            let record = record(Actor::Coord, "Head", self.trace_state());
            Some(if ANSWERED.with(|answered| answered.replace(false)) {
                record.recv(Cause::Counted("answer"))
            } else {
                record
            })
        });
    }

    /// The step of a pass is over (`Step`): it sent a page if one went.
    pub(in crate::runtime) fn trace_step(&self) {
        crate::model_trace::emit(|| {
            if !crate::model_trace::recording(FAMILY) {
                return None;
            }
            let record = record(Actor::Coord, "Step", self.trace_state());
            Some(if SENT.with(|sent| sent.replace(false)) {
                record.send(Cause::Counted("page"))
            } else {
                record
            })
        });
    }

    /// The pass at `now` is over (`Drain`), and how it ends: another pass
    /// for a signal raised during it (`end` none) or for what it left
    /// runnable, or a wait. With it, the reload's immediate work
    /// (`reload_immediate_work`), the instant a deferred page waits for
    /// (`reload_due`), in milliseconds from `now`, and whether the wait
    /// ends no later.
    pub(in crate::runtime) fn trace_drain(&self, now: Instant, end: Option<&PassEnd>) {
        crate::model_trace::emit(|| {
            if !crate::model_trace::recording(FAMILY) {
                return None;
            }
            let due = self.reload_due();
            let (next, covers) = match end {
                None => ("signal", true),
                Some(PassEnd::Again(Runnable::ScanLeft)) => ("scan", true),
                Some(PassEnd::Again(Runnable::Progress)) => ("progress", true),
                Some(PassEnd::Again(Runnable::Untried)) => ("untried", true),
                Some(PassEnd::WaitUntil(until)) => (
                    "wait",
                    due.is_none_or(|due| until.is_some_and(|until| until <= due)),
                ),
                #[cfg(test)]
                Some(PassEnd::WaitFor(_, until)) => (
                    "wait",
                    due.is_none_or(|due| until.is_some_and(|until| until <= due)),
                ),
            };
            let mut obs = self.trace_state();
            obs["next"] = next.into();
            obs["immediate"] = self.reload_immediate_work().into();
            obs["due"] = due
                .map(|due| due.saturating_duration_since(now).as_millis() as u64)
                .into();
            obs["covers"] = covers.into();
            Some(record(Actor::Coord, "Drain", obs))
        });
    }
}
