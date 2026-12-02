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

/// A booted stepped writer whose first pass found nothing and waits.
fn booted(dir: &Path, extra_owners: usize) -> (Writer, WriterLoop, Boot) {
    let (writer, start) = stepped(dir, false, extra_owners);
    let mut writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().unwrap().unwrap();
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    (writer, writer_loop, boot)
}

/// Stop takes two passes: the pass that takes Stop queues `Stopped` and
/// asks for another pass; the next one publishes `Stopped` and only then
/// returns the writer's result.
#[test]
fn the_writer_publishes_stopped_before_it_exits() {
    let dir = directory("two-pass-stop");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    assert!(writer.sender.try_send(Request::Stop).is_ok());
    assert!(writer_loop.requests.take());
    assert!(
        matches!(writer_loop.turn(), WriterTurn::Again),
        "the pass that takes Stop does not exit"
    );
    assert!(
        matches!(writer.receiver.try_recv(), Err(TryRecvError::Empty)),
        "Stopped is not published by the pass that took Stop"
    );
    assert!(
        matches!(writer_loop.turn(), WriterTurn::Exit(Ok(()))),
        "the next pass exits"
    );
    assert!(
        matches!(writer.receiver.try_recv(), Ok(Response::Stopped)),
        "Stopped was published when the writer exited"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// What makes a waiting writer runnable, read on the real `Wake`: an
/// enqueue that does not signal leaves it asleep, the later signal wakes
/// it, and an idle writer sleeps for the product's idle time-out.
#[test]
fn a_quiet_enqueue_leaves_the_writer_asleep_until_its_kick() {
    let dir = directory("quiet-kick");
    let (writer, start) = stepped(&dir, false, 0);
    let mut writer_loop = start.boot().expect("the store opens");
    let _boot = writer.boot.try_recv().unwrap().unwrap();
    let idle = match writer_loop.turn() {
        WriterTurn::Wait {
            timeout,
            stalled: false,
        } => timeout,
        _ => panic!("an idle writer waits"),
    };
    assert_eq!(idle, writer_loop.idle);
    assert_eq!(
        idle,
        Duration::from_millis(100),
        "the idle time-out without a hooks directory"
    );
    assert!(!writer_loop.requests.is_pending());

    assert!(
        writer
            .sender
            .try_send_quiet(Request::Recovery(None))
            .is_ok()
    );
    assert!(
        !writer_loop.requests.is_pending(),
        "a quiet enqueue alone leaves the writer asleep"
    );
    writer.sender.wake();
    assert!(
        writer_loop.requests.is_pending(),
        "the kick makes the writer runnable"
    );
    // Consumed on the return from the wait, as `Wake::wait` consumes it.
    assert!(writer_loop.requests.take());
    assert!(matches!(writer_loop.turn(), WriterTurn::Again));
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    assert!(matches!(
        writer.receiver.try_recv(),
        Ok(Response::Recovery(Ok(_)))
    ));
    drop(writer_loop);
    let _ = std::fs::remove_dir_all(dir);
}

/// A reply the owner has no room for is retried on the 1 ms timer: the
/// writer waits `stalled` with no signal pending, so only the time-out
/// runs it again, and that pass publishes once the owner made room.
#[test]
fn a_full_reply_lane_is_retried_on_the_short_timer_without_a_kick() {
    let dir = directory("stalled");
    let (writer, mut writer_loop, _boot) = booted(&dir, 0);
    // Fill the owner's control reply lane.
    for _ in 0..CONTROL_QUEUE {
        assert!(
            writer
                .control_sender
                .try_send(ControlRequest::Barrier)
                .is_ok()
        );
    }
    assert!(writer_loop.requests.take());
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    // One answer more than the lane holds.
    assert!(
        writer
            .control_sender
            .try_send(ControlRequest::Barrier)
            .is_ok()
    );
    assert!(writer_loop.requests.take());
    assert!(
        matches!(writer_loop.turn(), WriterTurn::Again),
        "an answer left unpublished asks for another pass"
    );
    assert_eq!(
        match writer_loop.turn() {
            WriterTurn::Wait { timeout, stalled } => Some((timeout, stalled)),
            _ => None,
        },
        Some((Duration::from_millis(1), true)),
        "a full reply lane is retried on the 1 ms timer"
    );
    assert!(
        !writer_loop.requests.is_pending(),
        "nothing signals the stalled writer: its time-out runs it"
    );
    // The owner makes room; reading signals nobody.
    assert!(matches!(
        writer.control_receiver.try_recv(),
        Ok(ControlResponse::Barrier)
    ));
    assert!(!writer_loop.requests.is_pending());
    assert!(matches!(
        writer_loop.turn(),
        WriterTurn::Wait { stalled: false, .. }
    ));
    let mut answers = 1;
    while let Ok(ControlResponse::Barrier) = writer.control_receiver.try_recv() {
        answers += 1;
    }
    assert_eq!(answers, CONTROL_QUEUE + 1, "every barrier answered once");
    let _ = std::fs::remove_dir_all(dir);
}
