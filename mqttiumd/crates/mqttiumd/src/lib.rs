//! Product composition of the pure core and the exclusive durable writer.
#![forbid(unsafe_code)]

pub mod auth;
pub mod capacities;
pub use mqttiumd_wire::codec;
pub mod config;
mod connection_limit;
pub mod console;
mod descriptors;
pub(crate) mod emission;

pub mod events;
pub(crate) mod gaps;
pub(crate) mod model_trace;
pub(crate) mod mono;
#[cfg(feature = "mutants")]
pub use mqttiumd_wire::mutant;
pub mod net;
pub mod policy_transition;
pub mod privileges;
pub mod runtime;
pub mod session_time;
pub mod settings;
#[cfg(all(loom, test))]
mod shared_parts_loom_tests;
pub mod signals;
pub mod stored_memory;
pub mod topic_aliases;
pub mod wake;
pub mod writer;

mod receiving;
mod retained_output;
pub mod security;
pub mod service_manager;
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

#[cfg(all(loom, test))]
mod loom_model;
