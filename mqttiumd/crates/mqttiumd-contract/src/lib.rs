//! Shared contract of mqttiumd: identities, bounded quantities, store
//! outcomes, the synchronous step interface, effects and frozen commands.
//!
//! This crate is `no_std + alloc` and has no dependency, so it cannot reach
//! the network, the disk, the system clock, ambient randomness or an async
//! runtime (DEM-003, ADR 0007). It defines data and ownership rules, and the
//! two pure decisions of opening an epoch that every store and every
//! start-up must share: `EpochLedger::open` and the `EpochOpening` state
//! machine (ADR 0009). The transitions of owners live in `mqttiumd-core`.
//!
//! Everything here is contract revision 1, strict but not frozen until the S0
//! reception (ADR 0004).

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

pub mod access;
pub mod access_rule;
pub mod admission;
pub mod capacity;
pub mod command;
pub mod decimal;
pub mod effects;
pub mod ids;
pub mod live;
pub mod message_digest;
pub mod message_expiry;
pub mod opening;
pub mod outcome;
pub mod packet;
pub mod properties;
pub mod pubsub;
pub mod receipts;
pub mod replay_page;
pub mod session;
pub mod siphash;
pub mod step;
pub mod subscription_id;
pub mod wide;
pub mod wide_receipt;
pub mod will;
pub mod window;

pub mod topic;

pub mod flat_map;
pub mod ordered_map;
pub mod retained;
pub mod retained_trie;
pub mod scoped_map;
