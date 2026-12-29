//! What a start reads, and the steps it counts.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use mqttiumd_store_api::DurableStore;
use mqttiumd_store_api::progress::Progress;
use mqttiumd_store_sqlite::last_limits;
use mqttiumd_store_volatile::Contents;

use super::{Files, start, states};

/// The opening of a file is counted from the check of its pages to the
/// reading of its rows, and the statements that follow it are not. A stop
/// ends it at the first step.
#[test]
fn the_opening_of_a_file_counts_its_steps() {
    let state = states::message(1);
    let files = Files::of(&state);
    let stopped = Progress::until(Arc::new(AtomicBool::new(true)));
    let refused = stopped.watch(|| start(&files.path(), state.limits, Contents::OnFile));
    assert!(refused.is_err());
    assert!(stopped.gave_up());
    assert_eq!(stopped.steps(), 1);

    let opening = Progress::default();
    let store = opening.watch(|| start(&files.path(), state.limits, Contents::OnFile));
    let store = store.expect("the file opens");
    assert!(opening.steps() > 0);
    let after = opening.steps();
    assert_eq!(store.snapshot().expect("the state is read"), state);
    assert_eq!(opening.steps(), after);
}

/// A run killed while it wrote the file leaves a change half made and the
/// journal that undoes it. The limits of that run are read all the same.
#[test]
fn the_limits_of_a_run_killed_in_a_change_are_read() {
    let state = states::message(1);
    let files = Files::of(&state);
    let writer = rusqlite::Connection::open(files.path()).expect("the file");
    // Its pages do not fit its memory: they are in the file before the commit.
    let change = "PRAGMA journal_mode = DELETE; PRAGMA cache_size = 1; BEGIN IMMEDIATE;
        CREATE TABLE more (content);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500)
        INSERT INTO more SELECT zeroblob(4000) FROM n;";
    writer.execute_batch(change).expect("a change");
    let killed = Files::new();
    for end in ["", "-journal"] {
        std::fs::copy(files.sidecar(end), killed.sidecar(end)).expect("a copy");
    }
    drop(writer);
    let limits = last_limits(&killed.path()).expect("they are read");
    assert_eq!(limits, state.limits);
}

/// What a start reads of the contents of the stored messages: each as the file
/// is checked, and none after that. One that is short is in the page of its row,
/// and is read with it.
///
/// The page of a row holds a content of up to 4 KB whole: who reads the row, for
/// a length or a count, has the disk read the content. A file longer than the
/// memory is then read again whole by each pass. Here the bytes that this thread
/// asks the system for are counted, not the time.
#[cfg(target_os = "linux")]
mod bytes {
    use mqttiumd_contract::access::AllowAll;
    use mqttiumd_contract::capacity::ExchangeSlots;
    use mqttiumd_lab::store::conformance::{World, fixture_limits, open};
    use mqttiumd_lab::store::durable::MemoryStore;
    use mqttiumd_store_api::{
        Budget, Limits, POLICY_PURGE_PAGE_ROWS, PurgeScope, ReceiptLimit, Shares,
    };

    use super::*;

    /// The bytes that `work` asks the system to read.
    fn bytes_read<T>(work: impl FnOnce() -> T) -> (u64, T) {
        let read = || -> u64 {
            let counts = std::fs::read_to_string("/proc/thread-self/io").expect("its counts");
            let asked = counts.lines().find_map(|line| line.strip_prefix("rchar: "));
            asked.expect("rchar").parse().expect("a number")
        };
        let before = read();
        let done = work();
        (read() - before, done)
    }

    /// The bytes of a file with `messages` of `content` bytes, those that its
    /// opening asks for, and those that the rest of the start does.
    fn read_by_a_start(messages: u64, content: usize) -> (u64, u64, u64) {
        let limits = Limits {
            budget: Budget::of(1 << 26),
            references: Shares::of(4 * messages),
            exchange_slots: ExchangeSlots::new(2 * messages),
            receipt_slots: ReceiptLimit::of(8 * messages),
            max_payload_bytes: content,
            ..fixture_limits()
        };
        let mut world = World::with_limits(&MemoryStore::create, limits);
        for n in 1..=messages {
            let packet = u16::try_from(n).expect("small");
            let message = world.admission(n, packet, &vec![7; content], &[world.b]);
            assert!(world.store.apply(&message).committed_now());
        }
        let files = Files::of(&world.store.snapshot().expect("a sound state"));
        drop(world);

        let file = std::fs::metadata(files.path()).expect("file").len();
        let (opening, store) = bytes_read(|| start(&files.path(), limits, Contents::OnFile));
        let mut store = store.expect("opened");
        let (after, visited) = bytes_read(|| {
            open(&mut store);
            let mut cursor = None;
            loop {
                cursor = store.recover(cursor, 64).expect("a page").next;
                if cursor.is_none() {
                    break;
                }
            }
            let visited = store.queued_counts().expect("counts")[0].messages;
            store.begin_policy_purge();
            let mut from = None;
            loop {
                let rows = POLICY_PURGE_PAGE_ROWS / 8;
                let page = store
                    .purge_unreadable(&AllowAll, &PurgeScope::All, from, rows)
                    .expect("a page");
                assert!(page.removed.as_slice().is_empty());
                from = page.next;
                if from.is_none() {
                    return visited;
                }
            }
        });
        assert_eq!(visited, messages);
        (file, opening, after)
    }

    #[test]
    fn a_start_reads_the_contents_to_check_the_file_and_never_again() {
        let (messages, content) = (200, 40_000);
        let contents = messages * content as u64;
        let (file, opening, after) = read_by_a_start(messages, content);
        assert!(
            opening < file + contents / 2,
            "the opening asks for {opening} bytes of a file of {file}"
        );
        assert!(
            after < contents / 2,
            "after it, the start asks for {after} bytes, and the contents are {contents}"
        );
    }

    #[test]
    fn a_start_passes_once_over_the_short_contents_beside_the_check_of_the_file() {
        let (messages, content) = (2_000, 3_900);
        let contents = messages * content as u64;
        let (file, opening, after) = read_by_a_start(messages, content);
        // The check reads the contents twice, the pages of the file and then the
        // rows of the table. Their names are checked in one pass, and the store
        // is built in another. One pass more is past this bound.
        assert!(
            opening < 4 * file + contents / 2,
            "the opening asks for {opening} bytes of a file of {file}"
        );
        assert!(
            after < contents / 2,
            "after it, the start asks for {after} bytes, and the contents are {contents}"
        );
    }
}
