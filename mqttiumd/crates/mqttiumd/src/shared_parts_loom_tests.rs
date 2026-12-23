//! Loom harnesses of the state an image shares with the store (ADR 0072): a
//! part two maps share (`flat_map::shared`) and the hand-over of the log
//! (`log/handover.rs`), which starts the thread that reads the state and the
//! one that frees it. In every interleaving the reader finds what the parts
//! held when they were shared, whether an image was made before it or not,
//! the store finds its own changes, and the writer, whose image is installed,
//! does not free the state: at most the part it has just copied, if the view
//! was let go during the copy.
//!
//! Both files are compiled here from their source, with Loom's `Arc`,
//! channel and threads: their crates take no dependency on Loom. Bounds: two
//! parts of one row, one change of each, at most three threads beside each
//! other; each of the three properties has its demonstrated mutant.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use loom::sync::mpsc;
use loom::thread::{self, JoinHandle, ThreadId};

use crate::delivery_shard::loom_tests::model;
use crate::sync::Arc;

#[path = "../../mqttiumd-store-volatile/src/log/handover.rs"]
mod handover;
#[path = "../../mqttiumd-contract/src/flat_map/shared/part.rs"]
mod part;
use part::Part;

/// The threads that freed a table, each with the number of the table.
type Freed = std::sync::Arc<Mutex<Vec<(ThreadId, usize)>>>;

/// A table that notes the thread that frees it, unless it only stands in the
/// place of one (`Default`). The map cannot see a change made through its
/// lock: only a mutant makes one.
#[derive(Default)]
struct Table {
    rows: Mutex<Vec<u32>>,
    note: Option<(usize, Freed)>,
}

impl Table {
    fn rows(&self) -> Vec<u32> {
        self.rows.lock().unwrap().clone()
    }
}

impl Clone for Table {
    fn clone(&self) -> Self {
        Self {
            rows: Mutex::new(self.rows()),
            note: self.note.clone(),
        }
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        if let Some((number, freed)) = &self.note {
            let thread = thread::current().id();
            freed.lock().unwrap().push((thread, *number));
        }
    }
}

type View = [Part<Table>; 2];

/// A rotation that makes `images` images of one view. `copy` copies a part,
/// and `free` disposes of the writer's share of the view. Whether the writer
/// freed the part it copied last.
fn rotation(
    images: usize,
    copy: fn(&Table) -> Table,
    free: fn(Arc<View>) -> std::io::Result<JoinHandle<()>>,
) -> bool {
    let freed = Freed::default();
    let table = |number, row| {
        Part::Own(Table {
            rows: Mutex::new(vec![row]),
            note: Some((number, freed.clone())),
        })
    };
    let mut tables = [table(0, 1), table(1, 2)];
    let view = Arc::new(tables.each_mut().map(Part::share));
    for table in &mut tables {
        if let Part::Shared(_, how) = table {
            *how = copy;
        }
    }
    let push = |table: &mut Part<Table>, row| table.write().rows.get_mut().unwrap().push(row);
    let mut threads = Vec::new();
    let mut read = Vec::new();
    for _ in 0..images {
        let image = |view: &View| view.each_ref().map(|table| table.read().rows());
        let (worker, done) = handover::start(&view, image, |unsent| assert!(unsent.is_none()))
            .expect("Loom starts a thread");
        threads.push(worker);
        // The writer goes on while the image is written, and after it.
        if read.is_empty() {
            push(&mut tables[0], 10);
        }
        read.push(done.recv().unwrap());
    }
    threads.extend(free(view));
    push(&mut tables[1], 20);
    for thread in threads {
        thread.join().unwrap();
    }
    // Only now, with no share left: Loom refuses to drop one while it unwinds.
    let freed = std::mem::take(&mut *freed.lock().unwrap());
    let rows = tables.map(|table| table.into_inner().rows());
    for read in read {
        assert_eq!(read, [[1], [2]], "the image lost its state");
    }
    assert_eq!(rows, [[1, 10], [2, 20]], "the writer lost an entry");
    let writer = thread::current().id();
    let freed = freed.iter().filter(|(thread, _)| *thread == writer);
    let freed: Vec<_> = freed.map(|(_, number)| *number).collect();
    // The view was held while the first part was copied, not the second.
    assert!(
        freed.is_empty() || freed == [1],
        "the writer freed the state of the image"
    );
    !freed.is_empty()
}

#[test]
fn loom_shared_parts_keep_the_state_of_the_image_and_of_the_writer() {
    static FREED: AtomicBool = AtomicBool::new(false);
    model(|| {
        if rotation(1, Table::clone, handover::free) {
            FREED.store(true, Ordering::Relaxed);
        }
    });
    assert!(
        FREED.load(Ordering::Relaxed),
        "in some interleaving the view goes while the writer copies a part"
    );
}

/// The second image is written from the same view as the first.
#[test]
fn loom_shared_parts_are_whole_for_the_image_after_a_failed_one() {
    model(|| {
        rotation(2, Table::clone, handover::free);
    });
}

/// Mutant: the writer takes the rows of a table the worker still reads.
#[test]
#[should_panic(expected = "the image lost its state")]
fn loom_shared_parts_mutant_takes_the_rows_of_the_image() {
    model(|| {
        let take = |table: &Table| Table {
            rows: Mutex::new(std::mem::take(&mut *table.rows.lock().unwrap())),
            note: None,
        };
        rotation(1, take, handover::free);
    });
}

/// Mutant: a table the worker still reads is not copied but begun again.
#[test]
#[should_panic(expected = "the writer lost an entry")]
fn loom_shared_parts_mutant_begins_an_empty_table() {
    model(|| {
        rotation(1, |_| Table::default(), handover::free);
    });
}

/// Mutant: the writer drops its share itself.
#[test]
#[should_panic(expected = "the writer freed the state of the image")]
fn loom_shared_parts_mutant_drops_the_view_on_the_writer() {
    model(|| {
        rotation(1, Table::clone, |view| {
            drop(view);
            Err(std::io::ErrorKind::Other.into())
        });
    });
}
