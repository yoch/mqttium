//! The deterministic store of the bench (lot L2).
//!
//! - `durable`: the durable state, the commands and the writer interface
//!   `DurableStore`, with its in-memory realisation `MemoryStore`.
//! - `adapter`: `SimStore`, the volatile layer around a writer: commands
//!   in transit, ready results, the named injection points and the
//!   correlation of results (ADR 0003).
//! - `fixture`: a fixture materialised through store commands, never by
//!   writing state.
//! - `evidence`: the store snapshot and the trace records of the adapter,
//!   in the formats of lot L3.
//! - `conformance`: the contract tests, written against `DurableStore`
//!   so that every store passes them unchanged.
//! - `child_spawns`: what the tests that spawn a child beside a test
//!   reopening a store take, on either side.

pub mod account_conformance;
pub mod adapter;
pub mod bounds_conformance;
pub mod child_spawns;
pub mod conformance;
pub mod durable;
pub mod evidence;
pub mod fixture;
pub mod identifiers_conformance;
pub mod limits_conformance;
pub mod ownership_conformance;
pub mod replay_conformance;
pub mod retained_conformance;
pub mod wide_conformance;
pub mod will_conformance;
