//! The child processes of the store tests. A child holds a copy of every
//! file descriptor of its parent from its fork until its `exec` closes
//! them, and with it the `flock` of a store open at the fork: a test that
//! closes a store and opens the same file at once can find it held by the
//! child of a test beside it. Such a spawn holds [`spawning`] until its
//! child is known to run its program; a reopen of a store this process
//! closed calls [`settle`] first. A spawn never reopens under its guard.

use std::sync::{PoisonError, RwLock, RwLockReadGuard};

static SPAWNS: RwLock<()> = RwLock::new(());

/// Held from before the spawn until the child runs its program: it said
/// something, or ended.
pub fn spawning() -> RwLockReadGuard<'static, ()> {
    SPAWNS.read().unwrap_or_else(PoisonError::into_inner)
}

/// Returns once no child spawned before the call can still hold a
/// descriptor this process closed.
pub fn settle() {
    drop(SPAWNS.write().unwrap_or_else(PoisonError::into_inner));
}
