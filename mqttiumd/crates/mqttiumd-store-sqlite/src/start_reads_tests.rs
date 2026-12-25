//! What a start reads of the contents of the stored messages: each as the file
//! is checked, and none after that. One that is short is in the page of its row:
//! the check reads it twice, with the pages and then with the rows, and the count
//! of the contents once more.
//!
//! The page of a row holds a content of up to 4 KB whole: who reads the row, for
//! a length or a count, has the disk read the content. A file longer than the
//! memory is then read again whole by each pass. Here the bytes that this thread
//! asks the system for are counted, not the time.

use mqttiumd_contract::access::AllowAll;
use mqttiumd_lab::store::conformance::{World, fixture_limits, open};
use mqttiumd_store_api::{Budget, POLICY_PURGE_PAGE_ROWS, PurgeScope, Shares};

use super::*;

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

/// The bytes of a file with `messages` of `content` bytes, those that its opening
/// asks for, and those that the rest of the start does.
fn start(messages: u64, content: usize) -> (u64, u64, u64) {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-start-{content}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("directory");
    let path = directory.join("store.sqlite");
    let limits = Limits {
        budget: Budget::of(1 << 26),
        references: Shares::of(4 * messages),
        exchange_slots: ExchangeSlots::new(2 * messages),
        receipt_slots: ReceiptLimit::of(8 * messages),
        max_payload_bytes: content,
        ..fixture_limits()
    };
    let mut world = World::with_limits(
        &|incarnation, limits| SqliteStore::create(&path, incarnation, limits).expect("new store"),
        limits,
    );
    let commands: Vec<Command> = (1..=messages)
        .map(|n| {
            let packet = u16::try_from(n).expect("small");
            world.admission(n, packet, &vec![7; content], &[world.b])
        })
        .collect();
    for group in commands.chunks(32) {
        let members: Vec<&Command> = group.iter().collect();
        let applied = world.store.apply_group(&members).expect("bounded");
        assert!(applied.iter().all(Applied::committed_now), "{applied:?}");
    }
    drop(world);

    let file = std::fs::metadata(&path).expect("file").len();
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
    assert_eq!(visited, messages);
    drop(store);
    std::fs::remove_dir_all(directory).expect("cleanup");
    (file, opening, after)
}

#[test]
fn a_start_reads_the_contents_to_check_the_file_and_never_again() {
    let (messages, content) = (200, 40_000);
    let contents = messages * content as u64;
    let (file, opening, after) = start(messages, content);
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
    let (file, opening, after) = start(messages, content);
    // The check reads the contents twice, the pages of the file and then the rows
    // of the table, and the start once. One pass more is past this bound.
    assert!(
        opening < 2 * file + contents * 3 / 2,
        "the opening asks for {opening} bytes of a file of {file}"
    );
    assert!(
        after < contents / 2,
        "after it, the start asks for {after} bytes, and the contents are {contents}"
    );
}

/// What the check of the file found is printed for an operator: the first line
/// that names a place, bounded, in plain letters.
#[test]
fn a_finding_is_one_bounded_line() {
    let report = "*** in database main ***\nTree 7 page 9: free\u{1b}[2J\nTree 8 page 1: more";
    assert_eq!(finding(report), "Tree 7 page 9: free?[2J");
    assert_eq!(finding(&"é".repeat(1000)), "?".repeat(160));
}
