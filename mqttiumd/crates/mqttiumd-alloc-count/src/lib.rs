//! A global allocator for test binaries that counts the allocations (and
//! reallocations) made by the thread that asked for a count, and the bytes
//! they requested. Every call is forwarded to the system allocator.
//!
//! A test binary installs it with
//! `#[global_allocator] static ALLOCATOR: Counting = Counting;`, which
//! needs no `unsafe` of its own.
#![allow(unsafe_code)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// What one thread allocated while it counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Allocations {
    /// Allocations and reallocations.
    pub count: u64,
    /// The bytes they requested.
    pub bytes: u64,
}

thread_local! {
    /// `Some` while this thread counts.
    static COUNT: Cell<Option<Allocations>> = const { Cell::new(None) };
}

/// Forwards to [`System`], counting for the thread that asked.
pub struct Counting;

fn note(bytes: usize) {
    // During the teardown of a thread the cell may be gone; nothing is
    // being counted then.
    let _ = COUNT.try_with(|count| {
        if let Some(seen) = count.get() {
            count.set(Some(Allocations {
                count: seen.count + 1,
                bytes: seen.bytes + bytes as u64,
            }));
        }
    });
}

// SAFETY: every call is forwarded unchanged to the system allocator; the
// count touches a thread-local `Cell` and never allocates.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        note(size);
        unsafe { System.realloc(pointer, layout, size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
}

/// Runs `call` and returns its result with what this thread allocated
/// meanwhile.
pub fn counted<T>(call: impl FnOnce() -> T) -> (T, Allocations) {
    COUNT.set(Some(Allocations::default()));
    let result = call();
    let seen = COUNT.take().expect("the count was started");
    (result, seen)
}
