//! The files of a store as others find them: an inspector, a second process,
//! a run with other limits.
use mqttiumd_lab::store::bounds_conformance::a_store_of_every_account;
#[cfg(feature = "log-write-points")]
use mqttiumd_store_volatile::OpenError;

use super::group::pairs;
use super::*;

/// The files that a start reads, by their name.
fn bytes(files: &Files) -> Vec<Vec<u8>> {
    ["", "-wal", ".mlog"]
        .map(|suffix| {
            let mut path = files.path().into_os_string();
            path.push(suffix);
            std::fs::read(path).unwrap_or_default()
        })
        .into()
}

/// An inspection reads what was answered, writes nothing in the files and
/// holds nothing once it returns: the writer goes on, a checkpoint too.
#[test]
fn an_inspection_writes_nothing_and_holds_nothing() {
    each_case(|case| {
        let files = Files::new(case);
        let mut world = files.world(roomy());
        for exchanges in [1..=10, 11..=20] {
            for command in pairs(&world, exchanges) {
                assert!(world.store.apply(&command).committed_now());
            }
            files.checkpoint(&mut world.store);
            let before = bytes(&files);
            let state = LogStore::inspect(&files.path()).expect("inspected");
            assert_eq!(state, world.store.snapshot().expect("healthy"));
            assert_eq!(bytes(&files), before);
        }
        world.store.compact().expect("nothing holds the file");
    });
}

/// A file may allow more sessions than any memory has room for: a run begins
/// on it all the same.
#[test]
fn an_epoch_opens_whatever_number_of_sessions_a_file_allows() {
    each_case(|case| {
        let files = Files::new(case);
        let world =
            a_store_of_every_account(&|incarnation, limits| files.create(incarnation, limits));
        let limits = Limits {
            max_sessions: 1 << (usize::BITS - 4),
            ..world.store.limits().expect("its limits")
        };
        let mut reference = world.store.snapshot().expect("healthy");
        drop(files.reopen(world.store));
        let mut store = files.open(limits);
        reference.limits = limits;
        let mut reference = MemoryStore::reopen(reference);
        assert_eq!(open(&mut store), open(&mut reference));
        let mut store = files.reopen(store);
        assert_eq!(open(&mut store), open(&mut reference));
        let content = |store: &dyn DurableStore| DurableState {
            // The change of the limits is one more.
            revision: 0,
            ..store.snapshot().expect("healthy")
        };
        assert_eq!(content(&store), content(&reference));
    });
}

/// The process of a writer has the store until it is killed; the next one
/// finds what it was answered, with nothing done between the two.
#[cfg(feature = "log-write-points")]
#[test]
fn a_writer_in_another_process_is_refused_until_it_is_killed() {
    each_case(|case| {
        let files = Files::new(case);
        let holder = super::kills::writer(&files);
        for existing in [true, false] {
            let refused = LogStore::open_with_contents(
                &files.path(),
                INCARNATION,
                roomy(),
                None,
                existing,
                case.contents,
            );
            assert!(
                matches!(refused, Err(OpenError::WriterAlive)),
                "{refused:?}"
            );
        }
        let answered = LogStore::inspect(&files.path()).expect("inspected");
        assert_ne!(answered.publications.len(), 0);
        holder.kill();
        let store = files.open(roomy());
        assert_eq!(store.snapshot(), Ok(answered));
    });
}
