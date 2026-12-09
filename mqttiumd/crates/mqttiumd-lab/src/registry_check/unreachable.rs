//! What backs each UNREACHABLE row of the machine: something the checker
//! executes, never prose alone. The set of rows here must equal the set of
//! UNREACHABLE rows of the registry.

use super::check::Derived;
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

/// No exchange that has not been released yet has a release command: a
/// release is created only from AwaitPubrel or AnswerHeldResent, by the
/// PUBREL of the exchange.
pub fn no_release_before_pubrel(world: &World) -> Result<(), String> {
    for (raw_pid, slot) in &world.shadow.slots {
        let stored = world.owner.raw_exchange(PRODUCER, pid(*raw_pid));
        let before_release = matches!(
            stored.map(|raw| raw.state),
            Some(
                RawExchangeState::AdmissionPending { .. }
                    | RawExchangeState::AwaitPubrel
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
];

/// The backing of `rule`, if it has one.
pub fn backing(rule: &str) -> Option<Backing> {
    BACKINGS
        .iter()
        .find(|(id, _)| *id == rule)
        .map(|(_, backing)| *backing)
}
