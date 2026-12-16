//! Product composition of the pure core and the exclusive durable writer.
#![forbid(unsafe_code)]

pub mod auth;
pub mod codec;
pub mod config;
pub mod console;
pub mod delivery_shard;
pub(crate) mod emission;

pub mod events;
pub(crate) mod model_trace;
pub(crate) mod mono;
#[cfg(feature = "mutants")]
pub mod mutant;
pub mod net;
pub mod policy_transition;
pub mod privileges;
pub mod runtime;
pub mod session_time;
pub mod settings;
pub mod signals;
pub mod wake;
pub mod writer;

mod receiving;
mod retained_output;
pub mod security;
pub(crate) mod sync;
