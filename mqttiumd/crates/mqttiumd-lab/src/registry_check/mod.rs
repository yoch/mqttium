//! A mechanical checker of the P1 transition registry against the real
//! owner, for the machine `inbound_qos2` (stage 1).
//!
//! The registry is complete only structurally: every guard point selects
//! one row. This checker asks whether the row is right. From the recovered
//! owner it explores, breadth first and to a bound, the histories of one
//! producer session over two Packet Identifiers and successive connections,
//! keeping every pre-state whose signature (finer than its guard points)
//! is new. From each one it steps every probe of the alphabet, at several
//! fillings of the effect box, and compares what the owner did with the
//! row of the guard point.
//!
//! The guard point is derived without the owner's decision code: from the
//! shadow model (what the checker supplied and what the owner emitted),
//! the stored data of the exchange read through a data-only probe, the
//! input and the free slots of the box. The shadow is checked against the
//! stored data on every reached state. The demand on the box that decides
//! `effect_capacity` is a function of the other guards, the profile and
//! the held answer the shadow predicts the step releases, never of what
//! the owner did, and each probe runs on both sides of it.
//!
//! Each UNREACHABLE row is backed by something the checker executes
//! ([`unreachable::BACKINGS`]). Known disagreements are pinned in
//! [`gaps::KNOWN_GAPS`] by row, kind and cause: a listed gap that
//! disappears and an unlisted disagreement both fail.

pub mod check;
pub mod explore;
pub mod gaps;
pub mod registry;
pub mod shadow;
pub mod unreachable;
pub mod world;

use std::path::Path;

use serde_json::Value;

/// The machine of stage 1.
pub const MACHINE: &str = "inbound_qos2";

/// The depth of the per-commit exploration, in actions after the setup.
pub const DEPTH: usize = 5;

/// Reads the registry of `machine` from the contract directory.
pub fn load(contracts: &Path, machine: &str) -> Result<registry::Registry, String> {
    let read = |name: &str| -> Result<Value, String> {
        let text = std::fs::read_to_string(contracts.join(name))
            .map_err(|error| format!("{name}: {error}"))?;
        serde_json::from_str(&text).map_err(|error| format!("{name}: {error}"))
    };
    registry::Registry::load(
        &read("p1.catalog.json")?,
        &read("p1.transitions.json")?,
        machine,
    )
}

/// Explores every stage 1 profile to `depth`.
pub fn run(registry: &registry::Registry, depth: usize) -> explore::Report {
    let mut report = explore::Report::default();
    for profile in world::PROFILES {
        explore::explore(registry, profile, depth, &mut report);
    }
    report
}
