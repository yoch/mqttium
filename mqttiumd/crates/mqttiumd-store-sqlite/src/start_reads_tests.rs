//! What a start reads of the contents of the stored messages: each once, as
//! the file is checked, and none after that.
//!
//! SQLite finds a row of `payloads` by its key with a dozen comparisons, and
//! each of them reads the whole content of the row it compares. A statement
//! that looks a payload up for its length alone costs that much. Here the bytes
//! that this thread asks the system for are counted, not the time.

use mqttiumd_contract::access::AllowAll;
use mqttiumd_lab::store::conformance::{World, fixture_limits, open};
use mqttiumd_store_api::{Budget, POLICY_PURGE_PAGE_ROWS, PurgeScope, Shares};

use super::*;

const MESSAGES: u64 = 200;
const CONTENT: usize = 40_000;

/// The bytes that `work` asks the system to read.
fn bytes_read<T>(work: impl FnOnce() -> T) -> (u64, T) {
    let read = || -> u64 {
        let counts = std::fs::read_to_string("/proc/thread-self/io").expect("counts of a thread");
        let asked = counts.lines().find_map(|line| line.strip_prefix("rchar: "));
        asked.expect("rchar").parse().expect("a number")
    };
    let before = read();
    let done = work();
    (read() - before, done)
}

#[test]
fn a_start_reads_the_contents_to_check_the_file_and_never_again() {
    let directory = std::env::temp_dir().join(format!("mqttiumd-contents-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("directory");
    let path = directory.join("store.sqlite");
    let limits = Limits {
        budget: Budget::of(1 << 26),
        references: Shares::of(4 * MESSAGES),
        exchange_slots: ExchangeSlots::new(2 * MESSAGES),
        receipt_slots: ReceiptLimit::of(8 * MESSAGES),
        max_payload_bytes: CONTENT,
        ..fixture_limits()
    };
    let mut world = World::with_limits(
        &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("new store"),
        limits,
    );
    let commands: Vec<Command> = (1..=MESSAGES)
        .map(|n| {
            let packet = u16::try_from(n).expect("small");
            world.admission(n, packet, &[7; CONTENT], &[world.b])
        })
        .collect();
    for group in commands.chunks(32) {
        let members: Vec<&Command> = group.iter().collect();
        let applied = world.store.apply_group(&members).expect("bounded");
        assert!(applied.iter().all(Applied::committed_now), "{applied:?}");
    }
    drop(world);

    let file = std::fs::metadata(&path).expect("file").len();
    let contents = MESSAGES * CONTENT as u64;
    let (opening, store) = bytes_read(|| SqliteStore::open_under(&path, limits, None));
    let (mut store, _) = store.expect("opened");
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
            let page = store
                .purge_unreadable(
                    &AllowAll,
                    &PurgeScope::All,
                    from,
                    POLICY_PURGE_PAGE_ROWS / 8,
                )
                .expect("a page");
            assert!(page.removed.as_slice().is_empty());
            from = page.next;
            if from.is_none() {
                return visited;
            }
        }
    });
    assert_eq!(visited, MESSAGES);
    assert!(
        opening < file + contents / 2,
        "the opening asks for {opening} bytes of a file of {file}"
    );
    assert!(
        after < contents / 2,
        "after it, the start asks for {after} bytes, and the contents are {contents}"
    );
    drop(store);
    std::fs::remove_dir_all(directory).expect("cleanup");
}
