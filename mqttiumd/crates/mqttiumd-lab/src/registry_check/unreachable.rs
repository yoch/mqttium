//! What backs each UNREACHABLE row of the machine: something the checker
//! executes, never prose alone. The set of rows here must equal the set of
//! UNREACHABLE rows of the registry.

use super::check::{Class, Derived};
use super::shadow::{OpKind, PRODUCER, pid};
use super::world::{Profile, World};
use mqttiumd_core::owner::RawExchangeState;

/// How an UNREACHABLE row is shown unreachable.
#[derive(Clone, Copy)]
pub enum Backing {
    /// The catalogue's own definitions exclude the point: the guard deriver
    /// cannot produce it. `excludes` is checked on every derived point, and
    /// the deriver is tested on the excluded configuration.
    GuardContradiction {
        reason: &'static str,
        excludes: fn(&Derived) -> bool,
    },
    /// An invariant of every reachable state, checked on every state the
    /// explorer reaches; without it the point would be derivable.
    StateInvariant {
        reason: &'static str,
        check: fn(&World) -> Result<(), String>,
    },
    /// The store of the profile never reports the event. The probe
    /// generator, which plays that store, applies the exclusion and counts
    /// it; a profile that does not satisfy `applies` would not exclude it.
    ProfileExclusion {
        reason: &'static str,
        applies: fn(&Profile) -> bool,
    },
}

fn absent_current(derived: &Derived) -> bool {
    derived.class == super::check::Class::Modelled("Absent")
        && derived
            .point
            .iter()
            .any(|(dimension, value)| dimension == "identity" && value == "current")
}

/// A current result of `outcome` for the exchange's own operation, which
/// answers a retained effect and agrees with what the owner retains of
/// it, at one of `classes`.
fn consistent_current(derived: &Derived, event: &str, classes: &[&str], outcome: &str) -> bool {
    let facts = &derived.facts;
    let is = |dimension: &str, value: &str| facts.get(dimension) == Some(value);
    matches!(derived.class, Class::Modelled(name) if classes.contains(&name))
        && derived.event == event
        && is("identity", "current")
        && is("outcome", outcome)
        && is("correlation", "answered")
        && is("history", "consistent")
}

/// A consistent refusal of an admission known committed.
fn refusal_of_a_commit(derived: &Derived) -> bool {
    consistent_current(
        derived,
        "AdmissionResult",
        &[
            "AwaitPubrel",
            "ReleasePending",
            "AnswerHeldAccept",
            "AnswerHeldResent",
            "ReleaseRequested",
        ],
        "rejected_certain",
    )
}

/// A consistent commit of a release that retains its fenced refusal.
fn commit_of_a_fenced_release(derived: &Derived) -> bool {
    consistent_current(derived, "ReleaseResult", &["ReleasePending"], "committed")
        && derived.facts.get("terminal_answer") == Some("retained")
}

/// A consistent commit of an admission known refused.
fn commit_of_a_refusal(derived: &Derived) -> bool {
    consistent_current(
        derived,
        "AdmissionResult",
        &["AnswerHeldRefusal"],
        "committed",
    )
}

/// Another message under the identifier of no exchange.
fn another_message_at_absent(derived: &Derived) -> bool {
    derived.class == Class::Modelled("Absent")
        && derived.facts.get("publish_gate") == Some("another_message")
}

/// The attempt of the release continuation for an exchange that is not
/// in ReleaseRequested.
fn wake_outside_a_request(derived: &Derived) -> bool {
    derived.event == "ReleaseWake" && derived.class != Class::Modelled("ReleaseRequested")
}

const WAKE: &str = "the continuation's attempt addresses only the exchange it selects, the \
                    requested release the shadow predicts (`Shadow::requested_release`), whose \
                    stored state the shadow check holds to ReleaseRequested";

const CONTRADICTION: &str = "history: a result of the other terminal class that answers a \
                             retained effect contradicts the history the owner retains of the \
                             exchange's operation; it is never consistent";

/// No exchange that has not been released yet has a release command: a
/// release is created only from AwaitPubrel or AnswerHeldResent, by the
/// PUBREL of the exchange, or from ReleaseRequested, by the wake that
/// submits it (record 0074): a requested release has issued none.
pub fn no_release_before_pubrel(world: &World) -> Result<(), String> {
    for (raw_pid, slot) in &world.shadow.slots {
        let stored = world.owner.raw_exchange(PRODUCER, pid(*raw_pid));
        let before_release = matches!(
            stored.map(|raw| raw.state),
            Some(
                RawExchangeState::AdmissionPending { .. }
                    | RawExchangeState::AwaitPubrel
                    | RawExchangeState::ReleaseRequested
                    | RawExchangeState::AnswerHeld { .. }
            )
        );
        let released = world
            .shadow
            .ops
            .iter()
            .any(|op| op.kind == OpKind::Release && op.exchange == slot.exchange)
            || !slot.releases.is_empty();
        if before_release && released {
            return Err(format!(
                "PID {raw_pid} is stored as {:?} and its exchange has a release command",
                stored.map(|raw| raw.state)
            ));
        }
    }
    Ok(())
}

/// The answer of an exchange is held only while the connection that carried
/// its last packet is the current one.
pub fn held_answers_are_of_the_current_connection(world: &World) -> Result<(), String> {
    for (raw_pid, slot) in &world.shadow.slots {
        let stored = world.owner.raw_exchange(PRODUCER, pid(*raw_pid));
        if matches!(
            stored.map(|raw| raw.state),
            Some(RawExchangeState::AnswerHeld { .. })
        ) && world.shadow.conn != Some(slot.last_publish)
        {
            return Err(format!(
                "PID {raw_pid} holds an answer for another connection than the current one"
            ));
        }
    }
    Ok(())
}

fn s0(profile: &Profile) -> bool {
    !profile.receipts
}

/// The backing of each UNREACHABLE row of `inbound_qos2`.
pub const BACKINGS: &[(&str, Backing)] = &[
    (
        "inbound_qos2.absent.admission_result.current",
        Backing::GuardContradiction {
            reason: "identity: a slot that holds no exchange makes every result stale",
            excludes: absent_current,
        },
    ),
    (
        "inbound_qos2.absent.release_result.current",
        Backing::GuardContradiction {
            reason: "identity: a slot that holds no exchange makes every result stale",
            excludes: absent_current,
        },
    ),
    (
        "inbound_qos2.admission_pending.release_result.current",
        Backing::StateInvariant {
            reason: "an exchange stored AdmissionPending has no release command, so a release \
                     result cannot belong to it",
            check: no_release_before_pubrel,
        },
    ),
    (
        "inbound_qos2.await_pubrel.release_result.current",
        Backing::StateInvariant {
            reason: "an exchange stored AwaitPubrel has no release command, so a release result \
                     cannot belong to it",
            check: no_release_before_pubrel,
        },
    ),
    (
        "inbound_qos2.admission_pending.retired.unreachable",
        Backing::ProfileExclusion {
            reason: "S0: the store retires no identity space and never answers \
                     RetiredOutcomeUnavailable",
            applies: s0,
        },
    ),
    (
        "inbound_qos2.release_pending.retired.unreachable",
        Backing::ProfileExclusion {
            reason: "S0: the store retires no identity space and never answers \
                     RetiredOutcomeUnavailable",
            applies: s0,
        },
    ),
    (
        "inbound_qos2.await_pubrel.admission_result.rejected_current",
        Backing::GuardContradiction {
            reason: CONTRADICTION,
            excludes: refusal_of_a_commit,
        },
    ),
    (
        "inbound_qos2.release_pending.admission_result.rejected_current",
        Backing::GuardContradiction {
            reason: CONTRADICTION,
            excludes: refusal_of_a_commit,
        },
    ),
    (
        "inbound_qos2.release_pending.committed.retained",
        Backing::GuardContradiction {
            reason: CONTRADICTION,
            excludes: commit_of_a_fenced_release,
        },
    ),
    (
        "inbound_qos2.answer_held_accept.admission_result.rejected_current",
        Backing::GuardContradiction {
            reason: CONTRADICTION,
            excludes: refusal_of_a_commit,
        },
    ),
    (
        "inbound_qos2.answer_held_resent.admission_result.rejected_current",
        Backing::GuardContradiction {
            reason: CONTRADICTION,
            excludes: refusal_of_a_commit,
        },
    ),
    (
        "inbound_qos2.answer_held_refusal.admission_result.committed_current",
        Backing::GuardContradiction {
            reason: CONTRADICTION,
            excludes: commit_of_a_refusal,
        },
    ),
    (
        "inbound_qos2.answer_held_accept.release_result.current",
        Backing::StateInvariant {
            reason: "an exchange whose answer is held has no release command, so a \
                     release result cannot belong to it",
            check: no_release_before_pubrel,
        },
    ),
    (
        "inbound_qos2.answer_held_refusal.release_result.current",
        Backing::StateInvariant {
            reason: "an exchange whose answer is held has no release command, so a \
                     release result cannot belong to it",
            check: no_release_before_pubrel,
        },
    ),
    (
        "inbound_qos2.answer_held_resent.release_result.current",
        Backing::StateInvariant {
            reason: "an exchange whose answer is held has no release command, so a \
                     release result cannot belong to it",
            check: no_release_before_pubrel,
        },
    ),
    (
        "inbound_qos2.release_requested.admission_result.rejected_current",
        Backing::GuardContradiction {
            reason: CONTRADICTION,
            excludes: refusal_of_a_commit,
        },
    ),
    (
        "inbound_qos2.release_requested.release_result.current",
        Backing::StateInvariant {
            reason: "a requested release has issued no release command, so a release result \
                     cannot belong to it",
            check: no_release_before_pubrel,
        },
    ),
    (
        "inbound_qos2.absent.publish.another_message",
        Backing::GuardContradiction {
            reason: "publish_gate: without an exchange under the identifier, no PUBLISH is another \
                     message than its own",
            excludes: another_message_at_absent,
        },
    ),
    (
        "inbound_qos2.answer_held_accept.publish.another_message",
        Backing::StateInvariant {
            reason: "the answer of an exchange is held only on the connection of its last packet, \
                     so no PUBLISH of another connection meets it",
            check: held_answers_are_of_the_current_connection,
        },
    ),
    (
        "inbound_qos2.answer_held_refusal.publish.another_message",
        Backing::StateInvariant {
            reason: "the answer of an exchange is held only on the connection of its last packet, \
                     so no PUBLISH of another connection meets it",
            check: held_answers_are_of_the_current_connection,
        },
    ),
    (
        "inbound_qos2.answer_held_resent.publish.another_message",
        Backing::StateInvariant {
            reason: "the answer of an exchange is held only on the connection of its last packet, \
                     so no PUBLISH of another connection meets it",
            check: held_answers_are_of_the_current_connection,
        },
    ),
    (
        "inbound_qos2.absent.wake.unreachable",
        Backing::GuardContradiction {
            reason: WAKE,
            excludes: wake_outside_a_request,
        },
    ),
    (
        "inbound_qos2.admission_pending.wake.unreachable",
        Backing::GuardContradiction {
            reason: WAKE,
            excludes: wake_outside_a_request,
        },
    ),
    (
        "inbound_qos2.await_pubrel.wake.unreachable",
        Backing::GuardContradiction {
            reason: WAKE,
            excludes: wake_outside_a_request,
        },
    ),
    (
        "inbound_qos2.release_pending.wake.unreachable",
        Backing::GuardContradiction {
            reason: WAKE,
            excludes: wake_outside_a_request,
        },
    ),
    (
        "inbound_qos2.answer_held_accept.wake.unreachable",
        Backing::GuardContradiction {
            reason: WAKE,
            excludes: wake_outside_a_request,
        },
    ),
    (
        "inbound_qos2.answer_held_refusal.wake.unreachable",
        Backing::GuardContradiction {
            reason: WAKE,
            excludes: wake_outside_a_request,
        },
    ),
    (
        "inbound_qos2.answer_held_resent.wake.unreachable",
        Backing::GuardContradiction {
            reason: WAKE,
            excludes: wake_outside_a_request,
        },
    ),
];

/// The backing of `rule`, if it has one.
pub fn backing(rule: &str) -> Option<Backing> {
    BACKINGS
        .iter()
        .find(|(id, _)| *id == rule)
        .map(|(_, backing)| *backing)
}
