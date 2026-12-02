//! The writer driven one step at a time on the test thread
//! (`Writer::stepped`): its start-up and each pass of its loop
//! (`WriterLoop::turn`) are explicit steps, and nothing here waits for a
//! writer that runs on this thread.
use super::*;
use std::sync::atomic::AtomicU64;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A fresh directory for one stepped writer.
fn directory(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-stepped-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    dir
}

/// A writer built as `spawn_configured_sharded` builds it, on a durable
/// SQLite store in `dir` with no hooks directory, without its thread.
fn stepped(dir: &Path, require_existing: bool, extra_owners: usize) -> (Writer, WriterStart) {
    let clock = Arc::new(SystemClock::new().unwrap());
    Writer::stepped(
        dir.join("store.sqlite"),
        Events::open(&dir.join("events.jsonl")).unwrap(),
        Hooks::default(),
        Arc::new(AtomicBool::new(false)),
        clock,
        None,
        require_existing,
        StorageMode::Durable,
        extra_owners,
    )
    .unwrap()
}

/// Start-up is three separate steps on one thread: the owner's recovery
/// request, the writer pass that serves it, and the next pass, which
/// publishes the answer. The answer is not visible before that pass.
#[test]
fn a_stepped_writer_starts_one_explicit_step_at_a_time() {
    let dir = directory("start-up");
    let (writer, start) = stepped(&dir, false, 0);
    assert!(
        matches!(writer.boot.try_recv(), Err(TryRecvError::Empty)),
        "no boot before the start-up step"
    );
    let mut writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().expect("the boot is offered");
    assert!(boot.is_ok(), "the store booted");

    // Nothing submitted: the first pass waits on the request lanes.
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    writer
        .sender
        .try_send(Request::Recovery(None))
        .unwrap_or_else(|_| panic!("the request lane takes the recovery request"));
    assert!(
        writer_loop.requests.take(),
        "the request signals the writer"
    );
    // The serving pass queues the answer and asks for another pass.
    assert!(matches!(writer_loop.turn(), WriterTurn::Again));
    assert!(
        matches!(writer.receiver.try_recv(), Err(TryRecvError::Empty)),
        "the answer is not published by the pass that served it"
    );
    // The next pass publishes it, then waits.
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    assert!(matches!(
        writer.receiver.try_recv(),
        Ok(Response::Recovery(Ok(_)))
    ));
    assert!(writer.wake.take(), "the publication signals the owner");
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// A store that cannot be opened ends the start-up as it ends the thread:
/// no loop, and the boot carries the failure.
#[test]
fn a_stepped_writer_reports_a_failed_start_up_through_its_boot() {
    let dir = directory("no-store");
    let (writer, start) = stepped(&dir, true, 2);
    assert!(start.boot().is_none(), "no loop without a store");
    assert!(
        matches!(writer.boot.try_recv(), Ok(Err(_))),
        "the boot carries the failure"
    );
    let _ = std::fs::remove_dir_all(dir);
}
