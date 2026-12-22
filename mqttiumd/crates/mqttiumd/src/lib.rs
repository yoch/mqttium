//! Product composition of the pure core and the exclusive durable writer.
#![forbid(unsafe_code)]
// A child spawned beside `child_spawns::output` (clippy.toml).
#![cfg_attr(test, deny(clippy::disallowed_methods))]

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

/// Tests: the child processes the tests spawn. A child holds a copy of
/// every file descriptor of this process from its fork until its `exec`
/// closes them, and with it the `flock` of an event file or a store's
/// writer lock open at the fork: a test that closes one and opens the same
/// file again at once can find it held by such a child. `spawn` does not
/// bound that copy: the kernel lets the parent go on before the child has
/// closed its descriptors. Every spawn of the tests goes through
/// [`child_spawns::output`], whose guard lives until its child has ended;
/// a test reopening such a file first waits, by [`child_spawns::settle`],
/// for the children of the spawns in flight.
#[cfg(test)]
pub(crate) mod child_spawns {
    use std::process::{Command, Output};
    use std::sync::{PoisonError, RwLock};

    static SPAWNS: RwLock<()> = RwLock::new(());

    /// `command.output()`, held against [`settle`] until the child ended.
    #[allow(clippy::disallowed_methods)] // The one place that spawns.
    pub(crate) fn output(command: &mut Command) -> std::io::Result<Output> {
        let _spawning = SPAWNS.read().unwrap_or_else(PoisonError::into_inner);
        command.output()
    }

    /// Returns once every child spawned before the call has ended: none
    /// holds a descriptor this process closed before it.
    pub(crate) fn settle() {
        drop(SPAWNS.write().unwrap_or_else(PoisonError::into_inner));
    }
}
