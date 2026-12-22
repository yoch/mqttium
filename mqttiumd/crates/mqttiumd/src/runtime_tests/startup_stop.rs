//! The record that ends a threaded run (`runtime/start.rs:finish_threaded`)
//! when its writer refused its store at start-up, and when a writer that
//! served ended without answering its Stop.
use super::*;

/// The journal at `path`, one value per record.
fn journal(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

/// A writer that refused its store while it opened it never took a command
/// from its lanes: nothing it accepted has an unknown outcome, and once it
/// is joined the store is released. The run fails with the refusal's own
/// cause, and its journal ends with `stopped`, not `shutdown_incomplete`.
#[test]
fn a_writer_that_refused_its_store_at_start_up_ends_the_journal_with_stopped() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    // An existing empty file is never initialised: the store is refused.
    std::fs::write(&path, []).unwrap();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        true,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    let result = run_inner(
        &"127.0.0.1:0".parse().unwrap(),
        Hooks::default(),
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        0,
    );
    let run = super::super::start::finish_threaded(&mut writer, &events, &cancel, result);
    assert!(
        matches!(
            &run,
            Err(Failure {
                code: "durable_read",
                read: Some((ReadError::InvalidData, ReadPhase::Open)),
                ..
            })
        ),
        "the refusal is the run's outcome: {run:?}"
    );
    let journal = journal(&event_path);
    let steps = shutdown_steps(&journal);
    assert!(
        steps.contains(&"shards_joined".to_owned())
            && steps.contains(&"writer_stop_requested".to_owned())
            && steps.contains(&"writer_joined".to_owned())
            && !steps.contains(&"writer_stop_consumed".to_owned()),
        "the steps of the stop of a writer that never served: {steps:?}"
    );
    assert!(
        !journal.iter().any(|e| e["kind"] == "shutdown_incomplete"),
        "a writer that accepted no command was reported incomplete: {journal:?}"
    );
    let last = journal.last().unwrap();
    assert_eq!(last["kind"], "stopped", "the journal's last record: {last}");
    assert_eq!(last["details"]["writer_released"], true);
    // A child spawned by another test holds a copy of the lease until its
    // `exec` (`crate::child_spawns`).
    crate::child_spawns::settle();
    assert!(
        !matches!(
            mqttiumd_store_sqlite::SqliteStore::open(&path),
            Err(mqttiumd_store_sqlite::OpenError::WriterAlive)
        ),
        "the joined writer still holds the store"
    );
}

/// The converse (Lot 14, slice 1): a writer that entered its loop, whose
/// lane accepted the Stop and that ended without answering it, may have
/// left a command it accepted undone. Its stop stays incomplete
/// (`writer_stop_unconsumed`, outcome unknown), never `stopped`.
#[test]
fn a_serving_writer_that_ends_without_answering_its_stop_is_incomplete() {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = Writer::stepped(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        None,
        false,
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap();
    // The writer opened its store and entered its loop; it is never turned,
    // so it never reads the Stop its lane accepts.
    let writer_loop = start.boot().expect("the store opens");
    writer.boot.try_recv().unwrap().unwrap();
    let exit = writer.stepped_exit_cell();
    super::super::start::WRITER_STOP_BUDGET
        .with(|budget| budget.set(Some(Duration::from_millis(50))));
    super::super::start::AT_WRITER_DEADLINE.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |_: &Writer| {
            // The writer ends at its deadline without having answered.
            *exit.lock().unwrap() = Some(Ok(()));
        }));
    });
    let run = super::super::start::finish_threaded(&mut writer, &events, &cancel, Ok(()));
    super::super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(None));
    super::super::start::AT_WRITER_DEADLINE.with(|seam| seam.borrow_mut().take());
    drop(writer_loop);
    assert!(
        matches!(&run, Err(failure) if failure.code == "writer_stop_unconsumed"),
        "the stop of a serving writer that never answered: {run:?}"
    );
    let journal = journal(&event_path);
    assert_eq!(
        shutdown_steps(&journal),
        [
            "shards_joined",
            "writer_stop_requested",
            "writer_stop_accepted",
            "writer_joined",
        ]
    );
    assert!(
        journal.iter().any(|e| e["kind"] == "shutdown_incomplete"
            && e["details"]["code"] == "writer_stop_unconsumed"
            && e["details"]["accepted_outcome"] == "unknown"),
        "the unanswered Stop is not reported: {journal:?}"
    );
    assert!(!journal.iter().any(|e| e["kind"] == "stopped"));
}
