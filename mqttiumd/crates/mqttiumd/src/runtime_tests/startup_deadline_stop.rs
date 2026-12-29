//! A start-up refused on its bound (`startup_deadline`) whose writer then
//! also overruns its stop budget (`runtime/start.rs:finish_threaded`), in
//! each storage mode: the run's outcome is the start-up deadline, the
//! first fact; the overrun is reported after it as an incomplete stop,
//! the writer left behind. The store stays leased until the writer ends,
//! and the next start opens it.
use super::*;

/// The journal at `path`, one value per record.
fn journal(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

/// Where the writer is when the start-up bound passes.
#[derive(Clone, Copy, Debug)]
enum Held {
    /// Before it opened its store: its boot outlasts the bound.
    BeforeOpen,
    /// Its store opened and leased, its boot answered too late to be read:
    /// it entered its loop and serves nothing until it is released.
    AfterOpen,
}

/// A stepped writer for `path` in `mode`, its thread not yet started.
fn stepped(
    path: &Path,
    events: &Events,
    cancel: &Arc<AtomicBool>,
    mode: crate::stored_memory::StorageMode,
) -> (Writer, crate::writer::WriterStart) {
    // A start-up here may reopen the store a writer just closed
    // (`crate::child_spawns`).
    crate::child_spawns::settle();
    Writer::stepped(
        path.to_owned(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        None,
        false,
        mode,
    )
    .unwrap()
}

/// Turns `writer_loop` until it exits, recording its result in `exit`.
fn drive(mut writer_loop: crate::writer::WriterLoop, exit: &crate::writer::SteppedExit) {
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
}

fn start_up_past_its_bound_with_a_stop_past_its_budget(
    mode: crate::stored_memory::StorageMode,
    held: Held,
) {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = stepped(&path, &events, &cancel, mode);
    let exit = writer.stepped_exit_cell();
    // The writer's thread, held at a gate the test opens once the run has
    // returned; bounded, so that no run can hang on it.
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let writer_thread = match held {
        Held::BeforeOpen => {
            let exit = Arc::clone(&exit);
            thread::spawn(move || {
                let _ = gate.recv_timeout(PATIENCE);
                match start.boot() {
                    Some(writer_loop) => drive(writer_loop, &exit),
                    None => *exit.lock().unwrap() = Some(Ok(())),
                }
            })
        }
        Held::AfterOpen => {
            let writer_loop = start.boot().expect("the store opens");
            // The boot the writer offered is taken away: the coordinator
            // waits for it in vain.
            writer.boot.try_recv().unwrap().unwrap();
            let exit = Arc::clone(&exit);
            thread::spawn(move || {
                let _ = gate.recv_timeout(PATIENCE);
                drive(writer_loop, &exit);
            })
        }
    };
    super::super::start::STARTUP_BOUND_FOR_TEST
        .with(|bound| bound.set(Some(Duration::from_millis(50))));
    super::super::start::WRITER_STOP_BUDGET
        .with(|budget| budget.set(Some(Duration::from_millis(50))));
    let result = run_inner(
        &"127.0.0.1:0".parse().unwrap(),
        Hooks::default(),
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
    );
    let start_up = result.as_ref().err().map(|failure| failure.code);
    let run = super::super::start::finish_threaded(&mut writer, &events, &cancel, result);
    super::super::start::STARTUP_BOUND_FOR_TEST.with(|bound| bound.set(None));
    super::super::start::WRITER_STOP_BUDGET.with(|budget| budget.set(None));
    let left_behind = !writer.is_finished();
    // The stop of this run is not that of the starts that follow it.
    let others = Arc::new(AtomicBool::new(false));
    // What the store looks like to another start while the writer that
    // overran is still alive.
    let contender = match held {
        Held::BeforeOpen => None,
        Held::AfterOpen => {
            let (other, other_start) = stepped(&path, &events, &others, mode);
            let opened = other_start.boot().is_some();
            Some((opened, other.boot.try_recv().unwrap().err()))
        }
    };
    drop(open);
    writer_thread.join().unwrap();
    let journal = journal(&event_path);
    assert_eq!(start_up, Some("startup_deadline"), "{mode:?} {held:?}");
    assert!(
        matches!(&run, Err(failure) if failure.code == "startup_deadline"),
        "{mode:?} {held:?}: the refusal reports its own cause, not the overrun of the stop \
         after it: {run:?}"
    );
    assert!(left_behind, "the writer ended within its stop budget");
    let at = |kind: &str, code: &str| {
        journal
            .iter()
            .position(|e| e["kind"] == kind && e["details"]["code"] == code)
    };
    let refused = at("startup_or_runtime_refused", "startup_deadline");
    let incomplete = at("shutdown_incomplete", "writer_deadline");
    assert!(
        matches!((refused, incomplete), (Some(r), Some(i)) if r < i),
        "{mode:?} {held:?}: the start-up refusal, then the writer left behind: {journal:?}"
    );
    assert!(
        !journal.iter().any(|e| e["kind"] == "stopped"),
        "a stop left behind was journalled clean: {journal:?}"
    );
    assert!(
        !shutdown_steps(&journal).contains(&"writer_joined".to_owned()),
        "{journal:?}"
    );
    let on_disk = !matches!(
        mode,
        crate::stored_memory::StorageMode::Volatile {
            snapshot_interval: None
        }
    );
    if let (true, Some((opened, refusal))) = (on_disk, contender) {
        assert!(
            !opened && refusal.is_some(),
            "{mode:?}: another start opened the store the writer left behind still holds: \
             {refusal:?}"
        );
    }
    // Released, the writer answers the Stop its lane accepted and ends;
    // the next start opens the store.
    assert!(
        matches!(&*exit.lock().unwrap(), Some(Ok(()))),
        "{mode:?} {held:?}: the writer released after the run: {:?}",
        exit.lock().unwrap()
    );
    let (next, next_start) = stepped(&path, &events, &others, mode);
    let next_loop = next_start.boot();
    assert!(
        next_loop.is_some() && next.boot.try_recv().unwrap().is_ok(),
        "{mode:?} {held:?}: the next start does not open the store"
    );
}

#[test]
fn a_durable_start_up_past_its_bound_reports_it_although_the_stop_overruns() {
    for held in [Held::BeforeOpen, Held::AfterOpen] {
        start_up_past_its_bound_with_a_stop_past_its_budget(
            crate::stored_memory::StorageMode::Durable,
            held,
        );
    }
}

#[test]
fn a_log_start_up_past_its_bound_reports_it_although_the_stop_overruns() {
    for held in [Held::BeforeOpen, Held::AfterOpen] {
        start_up_past_its_bound_with_a_stop_past_its_budget(
            crate::stored_memory::StorageMode::Log,
            held,
        );
    }
}

#[test]
fn a_volatile_start_up_past_its_bound_reports_it_although_the_stop_overruns() {
    for held in [Held::BeforeOpen, Held::AfterOpen] {
        start_up_past_its_bound_with_a_stop_past_its_budget(
            crate::stored_memory::StorageMode::Volatile {
                snapshot_interval: None,
            },
            held,
        );
    }
}
