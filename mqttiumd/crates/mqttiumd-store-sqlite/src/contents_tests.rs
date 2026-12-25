//! A content under its number: what names it, what counts it, and a number
//! that is given again.

use mqttiumd_contract::ids::{PayloadSeq, PublicationSeq};
use mqttiumd_contract::outcome::StoreReply;
use mqttiumd_contract::receipts::MAX_COLLECTION_ROWS;
use mqttiumd_lab::store::conformance::{
    accounts_match_what_is_held, admission_in, altered, operation_id, publication_id,
};

use super::retained_cache_tests::{
    Dir, Ids, claim, create, finish, on_file, release, retained_admission, roomy, route, subscribe,
};
use super::*;

/// The number of its content that each publication names, by their sequences.
fn names(store: &SqliteStore) -> Vec<(u64, Option<i64>)> {
    let mut statement = store
        .conn
        .prepare("SELECT id, content FROM publications ORDER BY id")
        .expect("statement");
    let rows = statement
        .query_map([], |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get(1)?)))
        .expect("rows");
    rows.map(|row| {
        let (id, content) = row.expect("row");
        let sequence = id[24..].try_into().expect("eight bytes");
        (u64::from_be_bytes(sequence), content)
    })
    .collect()
}

/// The message `sequence` at QoS 2, from the packet that [`release`] ends.
fn message(ids: Ids, route: Revision, sequence: u64, payload: &[u8]) -> Command {
    let packet = sequence as u16 + 1;
    let (source, targets) = (ids.producer, [ids.b]);
    admission_in(
        ids.epoch, route, source, sequence, packet, payload, &targets,
    )
}

/// At QoS 2 the publication outlives its content until its PUBREL. The next
/// content has the same number: the first message, sent again, is still the one
/// that was decided, its end takes nothing from the second, and an image keeps
/// both as they are.
#[test]
fn a_publication_without_its_content_never_takes_the_one_that_has_its_number() {
    let dir = Dir::new("number-again");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    let first = message(ids, rev, 1, b"first");
    let decided = store.apply(&first);
    assert!(decided.committed_now());
    for command in [
        claim(ids, 10, 1, ids.b, 1),
        finish(ids, 11, 1, ids.b, 1, 10),
    ] {
        assert!(store.apply(&command).committed_now());
    }
    let second = message(ids, rev, 2, b"other");
    assert!(store.apply(&second).committed_now());
    assert_eq!(names(&store), [(1, Some(1)), (2, Some(1))]);

    let again = store.apply(&first);
    assert_eq!(again.reply(), decided.reply());
    assert!(!again.committed_now());
    let both = store.snapshot().expect("snapshot");
    assert_eq!(accounts_match_what_is_held(&both), Ok(()));

    let copy = dir.db("image");
    let lease = acquire_writer_lock(&copy).expect("lease");
    save_state_atomic(&copy, &both, None, &lease).expect("written");
    drop(lease);
    let image = SqliteStore::open(&copy).expect("opened");
    assert_eq!(names(&image), [(1, None), (2, Some(1))]);
    assert_eq!(image.snapshot().expect("snapshot"), both);

    assert!(store.apply(&release(ids, 12, 1)).committed_now());
    drop(store);
    let store = SqliteStore::open(&path).expect("opened");
    let left = store.snapshot().expect("snapshot");
    assert_eq!(accounts_match_what_is_held(&left), Ok(()));
    assert_eq!(left.publications.len(), 1);
    let kept = &left.publications[&publication_id(ids.epoch, 2)].payload;
    assert_eq!(left.payloads[kept].bytes.as_slice(), b"other");
}

/// The state, once a store that opens the same file has read the same.
fn state(store: &SqliteStore, path: &Path) -> DurableState {
    let state = store.snapshot().expect("snapshot");
    assert_eq!(accounts_match_what_is_held(&state), Ok(()));
    assert_eq!(SqliteStore::inspect(path).expect("inspected"), state);
    state
}

/// The contents that wait for `session`.
fn waiting(store: &SqliteStore, session: SessionId) -> Vec<Vec<u8>> {
    let work = store.read_work(session, None, 8).expect("work");
    let items = work.items.as_slice().iter();
    items.map(|item| item.payload.as_slice().to_vec()).collect()
}

/// A copy under way holds its content, so its number is not given again,
/// whatever leaves after it.
#[test]
fn a_content_that_a_claim_needs_keeps_its_number() {
    let dir = Dir::new("claimed");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    for command in [
        message(ids, rev, 1, b"first"),
        claim(ids, 10, 1, ids.b, 1),
        message(ids, rev, 2, b"second"),
        claim(ids, 11, 2, ids.b, 2),
        finish(ids, 12, 2, ids.b, 2, 11),
        message(ids, rev, 3, b"third"),
    ] {
        assert!(store.apply(&command).committed_now());
    }
    assert_eq!(names(&store), [(1, Some(1)), (2, Some(2)), (3, Some(2))]);
    state(&store, &path);
    assert_eq!(
        waiting(&store, ids.b),
        [b"first".to_vec(), b"third".to_vec()]
    );
    drop(store);

    let mut store = SqliteStore::open(&path).expect("opened");
    assert!(
        store
            .apply(&finish(ids, 13, 1, ids.b, 1, 10))
            .committed_now()
    );
    assert_eq!(state(&store, &path).payloads.len(), 1);
    assert_eq!(waiting(&store, ids.b), [b"third".to_vec()]);
}

/// A retained value takes the number of the one that it replaces, which its
/// QoS 2 message still names. The replay of the topic, the PUBREL of the first
/// message and the end of the value find the second.
#[test]
fn a_retained_value_with_the_number_of_the_one_before_it_is_the_one_found() {
    let dir = Dir::new("replaced");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    let value = |rev, sequence, payload| {
        retained_admission(ids, rev, sequence, b"t", payload, &[], Qos::ExactlyOnce)
    };
    assert!(store.apply(&value(rev, 1, b"old")).committed_now());
    assert!(store.apply(&value(rev, 2, b"new")).committed_now());
    assert_eq!(names(&store), [(1, Some(1)), (2, Some(1))]);
    let replay = subscribe(ids, rev, 10, 100_000, ids.c, &[b"t"]);
    assert!(store.apply(&replay).committed_now());
    assert_eq!(waiting(&store, ids.c), [b"new".to_vec()]);
    assert!(store.apply(&release(ids, 11, 1)).committed_now());
    assert_eq!(state(&store, &path).payloads.len(), 1);

    // The value leaves, its copy stays: the next content takes another number.
    let rev = route(&store);
    assert!(store.apply(&value(rev, 3, b"")).committed_now());
    assert!(store.apply(&message(ids, rev, 4, b"live")).committed_now());
    let named = [(2, Some(1)), (3, None), (4, Some(2)), (100_000, Some(1))];
    assert_eq!(names(&store), named);
    assert_eq!(waiting(&store, ids.c), [b"new".to_vec()]);
    for command in [
        claim(ids, 12, 100_000, ids.c, 1),
        finish(ids, 13, 100_000, ids.c, 1, 12),
    ] {
        assert!(store.apply(&command).committed_now());
    }
    assert_eq!(state(&store, &path).payloads.len(), 1);
    assert_eq!(waiting(&store, ids.b), [b"live".to_vec()]);
}

/// Two contents are stored, one for a copy and one for a retained value.
/// Neither a name that leads to no content, or to that of another message, nor
/// a content that was not counted passes the start.
#[test]
fn a_start_refuses_a_content_that_is_not_the_one_it_names() {
    for damage in [
        "UPDATE publications SET content = 1",
        "UPDATE publications SET content = 2",
        "UPDATE publications SET content = 3 - content",
        "UPDATE publications SET content = 3 WHERE content = 1",
        "UPDATE publications SET content = 3 WHERE content = 2",
        "UPDATE publications SET content = NULL WHERE content = 1",
        "UPDATE publications SET content = NULL WHERE content = 2",
        "UPDATE payloads SET id = zeroblob(32) WHERE number = 1",
        "DELETE FROM payloads WHERE number = 2",
        "INSERT INTO payloads (id, refs, bytes) SELECT zeroblob(32), refs, bytes FROM payloads",
    ] {
        let dir = Dir::new("damaged");
        let path = dir.db("store");
        let (mut store, ids) = create(&path, roomy());
        let rev = route(&store);
        assert!(store.apply(&message(ids, rev, 1, b"copy")).committed_now());
        let retained = retained_admission(ids, rev, 2, b"t", b"kept", &[], Qos::AtLeastOnce);
        assert!(store.apply(&retained).committed_now());
        assert_eq!(names(&store), [(1, Some(1)), (2, Some(2))]);
        drop(store);
        let start = || SqliteStore::open_under(&path, roomy(), None).map(drop);
        start().expect("as it was written");
        on_file(&path, damage);
        let refused = start().expect_err(damage);
        assert!(
            matches!(refused, OpenError::Read(ReadError::InvalidData)),
            "{damage}: {refused:?}"
        );
    }
}

/// A payload names one message. That of a message at QoS 2 without receivers has
/// no content, and no key of a table says that its identity was used. It is refused
/// to another message all the same: in the group that uses it, from its receipt,
/// once this one is collected, and after a restart in both cases.
#[test]
fn the_identity_of_a_payload_is_used_once() {
    fn sent(store: &mut SqliteStore, ids: Ids, sequence: u64, names: u64) -> StoreReply {
        store
            .apply(&named(ids, route(store), sequence, names))
            .reply()
    }
    fn named(ids: Ids, route: Revision, sequence: u64, names: u64) -> Command {
        let packet = sequence as u16 + 1;
        let (source, bytes) = (ids.producer, b"alone");
        let own = admission_in(ids.epoch, route, source, sequence, packet, bytes, &[]);
        altered(&own, |admit| {
            let id = admit.payload.id;
            admit.payload.id = PayloadId::new(
                id.incarnation(),
                id.epoch(),
                id.owner(),
                PayloadSeq::new(names),
            );
        })
    }
    let refused = StoreReply::Outcome(StoreOutcome::RejectedCertain(
        RejectReason::PreconditionFailed,
    ));
    let dir = Dir::new("used-once");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    let group = [named(ids, rev, 1, 1), named(ids, rev, 2, 1)];
    let both = store.apply_group(&[&group[0], &group[1]]).expect("bounded");
    assert!(both[0].committed_now());
    assert_eq!(both[1].reply(), refused, "in its group");
    assert_eq!(store.snapshot().expect("snapshot").payloads.len(), 0);

    assert_eq!(sent(&mut store, ids, 3, 1), refused, "with its receipt");
    drop(store);
    let mut store = SqliteStore::open(&path).expect("opened");
    assert_eq!(sent(&mut store, ids, 4, 1), refused, "after a restart");
    assert!(matches!(
        sent(&mut store, ids, 5, 5),
        StoreReply::Outcome(StoreOutcome::Committed(_))
    ));

    let origin = ReceiptOrigin::of(operation_id(ids.epoch, 1));
    let mut closure = ReceiptClosure::empty(origin);
    let mut collect = |closure| {
        let limit = MAX_COLLECTION_ROWS;
        store.collect_receipts(ReceiptCollection { closure, limit })
    };
    collect(closure).expect("begun");
    closure.through = OperationSeq::new(5);
    closure.publication_through = PublicationSeq::new(5);
    closure.payload_through = PayloadSeq::new(5);
    collect(closure).expect("collected");
    let state = store.snapshot().expect("snapshot");
    assert_eq!((state.operations.len(), state.publications.len()), (0, 2));

    assert_eq!(sent(&mut store, ids, 6, 1), refused, "once collected");
    drop(store);
    let mut store = SqliteStore::open(&path).expect("opened");
    assert_eq!(sent(&mut store, ids, 7, 1), refused, "collected, restarted");
    assert!(matches!(
        sent(&mut store, ids, 8, 8),
        StoreReply::Outcome(StoreOutcome::Committed(_))
    ));
}

/// The opening has read the whole file, and the recovery trusts it. After a
/// commit of another program, it looks for itself.
#[test]
fn a_recovery_looks_again_at_a_file_that_another_program_changed() {
    for (damage, sound) in [
        ("UPDATE payloads SET refs = refs", true),
        ("DELETE FROM payloads", false),
    ] {
        let dir = Dir::new("changed");
        let path = dir.db("store");
        let (mut store, ids) = create(&path, roomy());
        let rev = route(&store);
        assert!(store.apply(&message(ids, rev, 1, b"copy")).committed_now());
        drop(store);
        let (store, _) = SqliteStore::open_under(&path, roomy(), None).expect("as it was written");
        on_file(&path, damage);
        match store.recover(None, 64) {
            Ok(_) => assert!(sound, "{damage}"),
            Err(RecoveryRefused::Read(ReadError::InvalidData)) => assert!(!sound, "{damage}"),
            Err(refused) => panic!("{damage}: {refused:?}"),
        }
    }
}

/// No key refuses two contents of one identity: the reading of a state does,
/// where the second would hide the first.
#[test]
fn two_contents_of_one_identity_are_not_read_as_one() {
    let dir = Dir::new("twice");
    let path = dir.db("store");
    let (mut store, ids) = create(&path, roomy());
    let rev = route(&store);
    assert!(store.apply(&message(ids, rev, 1, b"first")).committed_now());
    assert!(store.apply(&message(ids, rev, 2, b"other")).committed_now());
    drop(store);
    on_file(
        &path,
        "UPDATE payloads SET id = (SELECT id FROM payloads WHERE number = 1);
         UPDATE publications SET payload = (SELECT id FROM payloads WHERE number = 1)",
    );
    let store = SqliteStore::open(&path).expect("opens");
    assert_eq!(store.snapshot(), Err(ReadError::InvalidData));
}

/// The count of a content is written over the one that is there: the savepoint
/// and the transaction under way undo it, as they undo a statement.
#[test]
fn a_count_written_in_place_is_undone_with_what_holds_it() {
    let conn = Connection::open_in_memory().expect("memory");
    conn.execute_batch(schema::TABLES).expect("tables");
    let (id, bytes) = ([7; 32], vec![9; 100_000]);
    let number = contents::add(&conn, &id, 3, &bytes).expect("stored");
    let held = || contents::held(&conn, Some(number), &id).expect("readable");
    let run = |sql| conn.execute_batch(sql).expect("run");
    let count = |refs| contents::count(&conn, number, refs).expect("written");
    run("BEGIN; SAVEPOINT member");
    count(2);
    assert_eq!(held(), Some((2, 100_000)));
    run("ROLLBACK TO member");
    assert_eq!(held(), Some((3, 100_000)));
    count(u64::MAX);
    run("RELEASE member; COMMIT");
    assert_eq!(held(), Some((u64::MAX, 100_000)));
    run("BEGIN");
    count(1);
    run("ROLLBACK");
    assert_eq!(held(), Some((u64::MAX, 100_000)));
    let stored: Vec<u8> = conn
        .query_row("SELECT bytes FROM payloads", [], |row| row.get(0))
        .expect("read");
    assert_eq!(stored, bytes);
}

/// The place of a count has eight bytes, which the write itself does not
/// check.
#[test]
fn a_count_is_never_written_where_none_fits() {
    let conn = Connection::open_in_memory().expect("memory");
    conn.execute_batch(schema::TABLES).expect("tables");
    let number = contents::add(&conn, &[7; 32], 3, b"content").expect("stored");
    assert!(contents::count(&conn, number + 1, 2).is_err());
    for refs in ["zeroblob(7)", "zeroblob(9)", "x''"] {
        conn.execute_batch(&format!(
            "PRAGMA ignore_check_constraints=ON; UPDATE payloads SET refs={refs}"
        ))
        .expect("damaged");
        assert!(matches!(
            contents::count(&conn, number, 2),
            Err(Fault::Corrupt)
        ));
    }
}
