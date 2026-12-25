//! Synchronization primitives re-exported from `std::sync` in normal builds
//! and from `loom::sync` under `cfg(all(loom, test))` (ADR 0072).
//!
//! This module is compiled unconditionally by the library crate (and linked by
//! the binary crate), so `cfg(loom)` can never compile into a non-test `dev`,
//! `release`, or `dist` artifact.

#[cfg(all(loom, not(test)))]
compile_error!("`cfg(loom)` is test-only and forbidden in non-test builds (ADR 0072)");

#[cfg(all(loom, test))]
pub(crate) use loom::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering, fence};
#[cfg(all(loom, test))]
pub(crate) use loom::sync::{Arc, Condvar, Mutex, MutexGuard};
// The count of a counted acceptor lane, which its Loom harness models.
#[cfg(all(loom, test))]
#[allow(unused_imports, reason = "the acceptor lanes take it up")]
pub(crate) use loom::sync::atomic::AtomicUsize;

#[cfg(not(all(loom, test)))]
#[allow(unused_imports, reason = "the acceptor lanes take it up")]
pub(crate) use std::sync::atomic::AtomicUsize;
#[cfg(not(all(loom, test)))]
pub(crate) use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering, fence};
#[cfg(not(all(loom, test)))]
pub(crate) use std::sync::{Arc, Condvar, Mutex, MutexGuard};
