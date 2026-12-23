//! Loom harnesses of a part two maps share (`flat_map::shared`, ADR 0072).
//! A thread reads the second map while the first map changes; the last share
//! may go on either thread. In every interleaving the reader finds what the
//! parts held when they were shared, and the first map finds its own changes.
//!
//! They are of `Part` only, the source of `mqttiumd-contract` compiled here
//! with Loom's `Arc`: that crate takes no dependency (ADR 0007). Who shares
//! the tables, starts the worker and drops the view last is written here, in
//! `rotation`, and stands for a rotation of the log that is not written yet:
//! its own hand-over takes that place with it. Bounds: two parts of one row,
//! one change of each, at most three threads beside each other; each property
//! has its demonstrated mutant.

use std::sync::Mutex;

use loom::thread::{self, ThreadId};

use crate::delivery_shard::loom_tests::model;
use crate::sync::Arc;

#[path = "../../mqttiumd-contract/src/flat_map/shared/part.rs"]
mod part;
use part::Part;

type Table = Vec<u32>;

/// The second map, which notes the thread that frees it.
struct View {
    tables: [Part<Table>; 2],
    freed_by: std::sync::Arc<Mutex<Option<ThreadId>>>,
}

impl Drop for View {
    fn drop(&mut self) {
        *self.freed_by.lock().unwrap() = Some(thread::current().id());
    }
}

/// The worker: what it reads is the state at the time of the share.
fn write_image(view: &View) {
    assert_eq!(*view.tables[0].read(), [1], "the image lost its state");
    assert_eq!(*view.tables[1].read(), [2], "the image lost its state");
}

/// A rotation whose first `failures` images fail. `copy` copies a part, and
/// `free` disposes of the writer's share of the view.
fn rotation(
    failures: usize,
    copy: fn(&Table) -> Table,
    free: fn(Arc<View>) -> Option<thread::JoinHandle<()>>,
) {
    let mut tables = [Part::Own(vec![1]), Part::Own(vec![2])];
    let freed_by = std::sync::Arc::new(Mutex::new(None));
    let view = Arc::new(View {
        tables: tables.each_mut().map(Part::share),
        freed_by: freed_by.clone(),
    });
    for table in &mut tables {
        if let Part::Shared(_, how) = table {
            *how = copy;
        }
    }
    let mut threads = Vec::new();
    for attempt in 0..=failures {
        let (result, done) = loom::sync::mpsc::channel();
        let share = Arc::clone(&view);
        threads.push(thread::spawn(move || {
            write_image(&share);
            result.send(attempt == failures).unwrap();
        }));
        // The writer goes on while the image is written, and after it.
        if attempt == 0 {
            tables[0].write().push(10);
        }
        assert_eq!(done.recv().unwrap(), attempt == failures);
    }
    threads.extend(free(view));
    tables[1].write().push(20);
    for thread in threads {
        thread.join().unwrap();
    }
    // Only now, with no share left: Loom refuses to drop one while it unwinds.
    let tables = tables.map(Part::into_inner);
    assert_eq!(tables, [[1, 10], [2, 20]], "the writer lost an entry");
    assert_ne!(
        freed_by.lock().unwrap().expect("the view is freed"),
        thread::current().id(),
        "the writer freed the view"
    );
}

/// The writer gives its share to a thread that drops it.
fn on_a_thread(view: Arc<View>) -> Option<thread::JoinHandle<()>> {
    Some(thread::spawn(move || drop(view)))
}

#[test]
fn loom_shared_parts_keep_the_state_of_the_image_and_of_the_writer() {
    model(|| rotation(0, Table::clone, on_a_thread));
}

/// The second image is written from the same view as the first.
#[test]
fn loom_shared_parts_are_whole_for_the_image_after_a_failed_one() {
    model(|| rotation(1, Table::clone, on_a_thread));
}

/// Mutant: a table the worker still reads is not copied but begun again.
#[test]
#[should_panic(expected = "the writer lost an entry")]
fn loom_shared_parts_mutant_begins_an_empty_table() {
    model(|| rotation(0, |_| Table::new(), on_a_thread));
}

/// Mutant: the writer drops its share itself.
#[test]
#[should_panic(expected = "the writer freed the view")]
fn loom_shared_parts_mutant_drops_the_view_on_the_writer() {
    model(|| {
        rotation(0, Table::clone, |view| {
            drop(view);
            None
        });
    });
}
