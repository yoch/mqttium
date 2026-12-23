//! A `log` store whose checkpoint image is never written while the broker
//! stops (`runtime/start.rs:finish_threaded`): the stop returns within the
//! writer's budget and reports it incomplete, the worker still holding the
//! store's lease.
use super::*;
use std::cell::RefCell;
use std::rc::Rc;

/// With a write already refused at the cap, the writer's Stop runs the
/// explicit checkpoint, which joins the worker of the image: held at a
/// gate that does not open, the writer does not answer. The coordinator's budget of five seconds bounds the stop, which
/// is reported incomplete (`writer_deadline`, outcome unknown), never
/// `stopped`; the store stays leased until the worker ends.
/// It is meant for a stop that waits a second time, seconds long: one 100 ms
/// too late may pass.
#[test]
fn a_stop_with_the_image_held_returns_within_the_writer_budget_incomplete() {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = Writer::stepped(
        path.clone(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        None,
        false,
        crate::writer::StorageMode::Log,
        0,
    )
    .unwrap();
    let mut writer_loop = start.boot().expect("the store opens");
    writer.boot.try_recv().unwrap().unwrap();
    // Bounded, so that no run can hang on it: far past the budget.
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let released = Arc::new(AtomicBool::new(false));
    {
        let log = writer_loop.log_store_for_test().expect("a log store");
        let released = released.clone();
        log.set_image_gate(Some(Arc::new(move || {
            let _ = gate.lock().unwrap().recv_timeout(Duration::from_secs(60));
            released.store(true, Ordering::SeqCst);
        })));
        log.set_checkpoint_bytes(0);
    }
    // The write reaches the threshold: the rotation starts, its worker held.
    writer_loop
        .admin_for_test(mqttiumd_store_api::AdminCommand::CreateSession {
            client_id: b"held".to_vec(),
        })
        .expect("acknowledged");
    assert!(
        writer_loop
            .log_store_for_test()
            .unwrap()
            .image_in_progress()
    );
    // A write at the cap is refused while the worker is held: the stop
    // below starts from that state.
    let mut refused = false;
    for n in 0..40u8 {
        let created = writer_loop.admin_for_test(mqttiumd_store_api::AdminCommand::CreateSession {
            client_id: vec![b'c', n],
        });
        if created.is_err() {
            refused = true;
            break;
        }
    }
    assert!(refused, "a write at the cap is refused");
    assert!(
        writer_loop
            .log_store_for_test()
            .unwrap()
            .is_checkpoint_stalled()
    );
    let exit = writer.stepped_exit_cell();
    let driver = std::thread::spawn(move || {
        loop {
            let turn = writer_loop.turn();
            writer_loop.announce_cancel();
            match turn {
                crate::writer::WriterTurn::Again => {}
                crate::writer::WriterTurn::Wait { timeout, .. } => {
                    writer_loop.requests().wait_for(timeout);
                }
                crate::writer::WriterTurn::Exit(result) => {
                    *exit.lock().unwrap() = Some(result);
                    break;
                }
            }
        }
    });
    // The instants at which the stop's wait begins one of its pauses, and how
    // many steps the writer has completed then.
    let pauses = Rc::new(RefCell::new(Vec::new()));
    let seen = pauses.clone();
    let ending = writer.ending.clone();
    crate::delivery_shard::STOP_WAIT.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move || {
            seen.borrow_mut().push((Instant::now(), ending.steps()));
            std::thread::sleep(Duration::from_millis(2));
        }));
    });
    let started = Instant::now();
    let run = super::super::start::finish_threaded(&mut writer, &events, &cancel, Ok(()));
    let took = started.elapsed();
    crate::delivery_shard::STOP_WAIT.with(|seam| seam.borrow_mut().take());
    assert!(
        !released.load(Ordering::SeqCst),
        "the image was held until the stop returned"
    );
    assert!(
        matches!(&run, Err(failure) if failure.code == "writer_shutdown_deadline"),
        "{run:?}"
    );
    // One deadline, five seconds after the check that saw the last step of
    // the writer. The first pause that finds this step counted may follow a
    // check that did not see it; the check before the next pause did. So a
    // pause that begins later than five seconds after that next one is the
    // one whose check came just before the deadline: at most one, however
    // slow the machine. A longer budget or a second wait makes hundreds.
    let budget = Duration::from_secs(5);
    let pauses = pauses.borrow();
    let (_, steps) = *pauses.last().expect("the stop waits for the writer");
    let seen = 1 + pauses.partition_point(|(_, then)| *then < steps);
    let last_step = pauses.get(seen).expect("the stop waits on after it").0;
    let late = pauses
        .iter()
        .filter(|(at, _)| *at > last_step + budget)
        .count();
    assert!(late <= 1, "{late} pauses past the deadline of the stop");
    assert!(took >= budget, "the stop gave up after {took:?}");
    // A watchdog, not the budget.
    assert!(took < Duration::from_secs(30), "the stop took {took:?}");
    let journal: Vec<serde_json::Value> = std::fs::read_to_string(&event_path)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(
        journal.iter().any(|e| e["kind"] == "shutdown_incomplete"
            && e["details"]["code"] == "writer_deadline"
            && e["details"]["accepted_outcome"] == "unknown"),
        "{journal:?}"
    );
    assert!(!journal.iter().any(|e| e["kind"] == "stopped"));
    assert!(
        matches!(
            mqttiumd_store_sqlite::SqliteStore::open(&path),
            Err(mqttiumd_store_sqlite::OpenError::WriterAlive)
        ),
        "the worker holds the lease"
    );
    drop(open);
    driver.join().unwrap();
    crate::child_spawns::settle();
    assert!(
        !matches!(
            mqttiumd_store_sqlite::SqliteStore::open(&path),
            Err(mqttiumd_store_sqlite::OpenError::WriterAlive)
        ),
        "released once the worker ended"
    );
}
