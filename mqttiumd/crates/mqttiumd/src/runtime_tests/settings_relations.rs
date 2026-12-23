//! The relations between the native settings (`mqttiumd_*`) that the run
//! keeps by construction: each holds whatever value the settings take in
//! their own ranges.
use super::*;
use crate::writer::StartupAnswer;

/// The prompt resolution of a session open waits a third of the CONNECT
/// timeout, and never longer than the resolution delay (10 s): a CONNECT
/// timeout of 60 s does not make the prompt probe slower than the
/// fallback it precedes.
#[test]
fn the_prompt_resolution_never_waits_longer_than_the_resolution_delay() {
    for (connect, expected) in [(1, 333), (3, 1_000), (30, 10_000), (60, 10_000)] {
        assert_eq!(
            open_resolution_delay_for(Duration::from_secs(connect)),
            LogicalDuration::new(expected),
            "under a CONNECT timeout of {connect} s"
        );
    }
}

/// A stepped durable writer for `path`, its thread not yet started.
fn stepped(
    path: &Path,
    events: &Events,
    cancel: &Arc<AtomicBool>,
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
        crate::writer::StorageMode::Durable,
        0,
    )
    .unwrap()
}

/// Boots the writer of `start` and turns it on this thread until it exits,
/// its result recorded in `exit`; its first answer of `held` comes `hold`
/// late.
fn drive_holding(
    start: crate::writer::WriterStart,
    exit: &crate::delivery_shard::SteppedExit,
    held: StartupAnswer,
    hold: Duration,
) {
    drive_pausing(start, exit, held, move || thread::sleep(hold));
}

/// [`drive_holding`], the first answer of `held` given once `pause`
/// returns.
fn drive_pausing(
    start: crate::writer::WriterStart,
    exit: &crate::delivery_shard::SteppedExit,
    held: StartupAnswer,
    pause: impl FnOnce() + 'static,
) {
    let mut pause = Some(pause);
    crate::writer::BEFORE_STARTUP_ANSWER.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |answer| {
            if answer == held
                && let Some(pause) = pause.take()
            {
                pause();
            }
        }));
    });
    let Some(mut writer_loop) = start.boot() else {
        *exit.lock().unwrap() = Some(Ok(()));
        return;
    };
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

/// Leaves in the store at `path` 32 receipt frontiers of one epoch, which
/// the next start-up finds closed and collects.
fn closed_frontiers(path: &Path, events: &Events) {
    use mqttiumd_contract::receipts::{
        MAX_COLLECTION_ROWS, ReceiptClosure, ReceiptCollection, ReceiptCollectionReply,
        ReceiptOrigin,
    };
    use mqttiumd_store_api::DurableStore;
    let cancel = Arc::new(AtomicBool::new(false));
    let (writer, start) = stepped(path, events, &cancel);
    let writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().unwrap().unwrap();
    let (incarnation, epoch) = (boot.grant.incarnation(), boot.grant.epoch());
    drop(writer_loop);
    drop(writer);
    crate::child_spawns::settle();
    let mut store = mqttiumd_store_sqlite::SqliteStore::open(path).unwrap();
    for owner in 1..=32 {
        let origin = ReceiptOrigin {
            incarnation,
            epoch,
            owner: LogicalOwnerId::new(owner),
        };
        assert!(matches!(
            store.collect_receipts(ReceiptCollection {
                closure: ReceiptClosure::empty(origin),
                limit: MAX_COLLECTION_ROWS,
            }),
            Ok(ReceiptCollectionReply::Applied { .. })
        ));
    }
}

/// A start-up whose writer answers `held` eleven seconds late, under a
/// start-up timeout of 30 s: it is served, then stopped.
fn a_start_up_slower_than_ten_seconds_at(held: StartupAnswer) {
    let hold = Duration::from_secs(11);
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    if held == StartupAnswer::ClosedCollection {
        closed_frontiers(&path, &events);
    }
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = stepped(&path, &events, &cancel);
    let exit = writer.stepped_exit_cell();
    let writer_thread = thread::spawn(move || drive_holding(start, &exit, held, hold));
    let settings = crate::settings::Settings {
        bounds: crate::settings::Bounds {
            startup: Duration::from_secs(30),
            ..crate::settings::Bounds::DEFAULT
        },
        ..crate::settings::Settings::default()
    };
    let ended = AtomicBool::new(false);
    let (result, ready) = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let deadline = Instant::now() + hold + PATIENCE;
            while !ended.load(Ordering::Acquire) && Instant::now() < deadline {
                let ready = super::journal_file_text(&event_path)
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|e| e["kind"] == "ready");
                if ready {
                    cancel.store(true, Ordering::Release);
                    return true;
                }
                thread::sleep(Duration::from_millis(5));
            }
            cancel.store(true, Ordering::Release);
            false
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED.with_settings(settings.applied()),
            0,
        );
        ended.store(true, Ordering::Release);
        (result, watcher.join().unwrap())
    });
    let run = super::super::start::finish_threaded(&mut writer, &events, &cancel, result);
    writer_thread.join().unwrap();
    assert!(
        ready && run.is_ok(),
        "{held:?} answered {hold:?} late under a start-up timeout of 30 s: ready {ready}, {run:?}"
    );
}

/// `mqttiumd_startup_timeout` bounds the wait for the recovery's answer.
#[test]
fn the_startup_timeout_bounds_the_wait_for_the_recovery() {
    a_start_up_slower_than_ten_seconds_at(StartupAnswer::Recovery);
}

/// `mqttiumd_startup_timeout` bounds the wait for the queued counts.
#[test]
fn the_startup_timeout_bounds_the_wait_for_the_queued_counts() {
    a_start_up_slower_than_ten_seconds_at(StartupAnswer::QueuedCounts);
}

/// `mqttiumd_startup_timeout` bounds the collection of closed receipts.
#[test]
fn the_startup_timeout_bounds_the_collection_of_closed_receipts() {
    a_start_up_slower_than_ten_seconds_at(StartupAnswer::ClosedCollection);
}

/// `mqttiumd_startup_timeout` bounds the access policy's reconciliation
/// at start-up.
#[test]
fn the_startup_timeout_bounds_the_reconciliation_at_start_up() {
    a_start_up_slower_than_ten_seconds_at(StartupAnswer::PolicyReconcile);
}

/// `mqttiumd_startup_timeout` bounds the registration of the run's
/// receipts: while its answer is held, the start-up is refused with
/// `receipt_registration_deadline`; the answer is released only once the
/// refusal is observed, so the time the earlier steps of the start took
/// does not matter.
#[test]
fn the_startup_timeout_bounds_the_registration_of_receipts() {
    let bound = Duration::from_secs(3);
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = stepped(&path, &events, &cancel);
    let exit = writer.stepped_exit_cell();
    let (held_tx, held_rx) = std::sync::mpsc::channel::<Instant>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let writer_thread = thread::spawn(move || {
        drive_pausing(
            start,
            &exit,
            StartupAnswer::ReceiptRegistration,
            move || {
                let _ = held_tx.send(Instant::now());
                let _ = released.recv();
            },
        );
    });
    let settings = crate::settings::Settings {
        bounds: crate::settings::Bounds {
            startup: bound,
            ..crate::settings::Bounds::DEFAULT
        },
        ..crate::settings::Settings::default()
    };
    let ended = AtomicBool::new(false);
    let (result, refused_while_held) = thread::scope(|scope| {
        // The answer is held until the start is judged, or for longer than
        // the bound and PATIENCE; a start that is served instead of
        // refused is stopped once ready.
        let watcher = scope.spawn(|| {
            // Moved into this thread: a receiver is not shared.
            let held_rx = held_rx;
            let Ok(held_at) = held_rx.recv_timeout(PATIENCE) else {
                cancel.store(true, Ordering::Release);
                return false;
            };
            let deadline = held_at + bound + PATIENCE;
            while !ended.load(Ordering::Acquire) && Instant::now() < deadline {
                let ready = super::journal_file_text(&event_path)
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|e| e["kind"] == "ready");
                if ready {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            let refused_while_held = ended.load(Ordering::Acquire);
            drop(release);
            cancel.store(true, Ordering::Release);
            refused_while_held
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED.with_settings(settings.applied()),
            0,
        );
        ended.store(true, Ordering::Release);
        (result, watcher.join().unwrap())
    });
    let code = result.as_ref().err().map(|failure| failure.code);
    let _ = super::super::start::finish_threaded(&mut writer, &events, &cancel, result);
    writer_thread.join().unwrap();
    assert_eq!(
        code,
        Some("receipt_registration_deadline"),
        "a held registration under a start-up timeout of {bound:?}"
    );
    assert!(
        refused_while_held,
        "the start was not refused while the registration was held"
    );
}

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some())
}

/// Waits, in real time, until the transport of `generation` has framed a
/// packet and recorded it heard.
fn until_heard(runtime: &Runtime<'_>, generation: ConnectionGeneration) {
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&generation].io.last_heard().is_none() {
        assert!(Instant::now() < deadline, "the transport framed nothing");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The deferral of a deadline charged to the peer, while the transport
/// reads what the peer sent, lasts a fixed 5 s from its first deferral,
/// whatever `mqttiumd_partial_packet_timeout` is (up to an hour): a peer
/// cannot hold an unauthenticated connection for the partial-packet
/// timeout past its CONNECT deadline.
#[test]
fn the_read_deferral_lasts_five_seconds_whatever_the_partial_packet_timeout() {
    for partial in [Duration::from_secs(1), Duration::from_secs(3_600)] {
        with_runtime(128, |runtime, _| {
            let bounds = crate::settings::Bounds {
                partial_packet: partial,
                ..crate::settings::Bounds::DEFAULT
            };
            runtime.limits.settings.bounds = bounds;
            runtime.peer_deadlines.bounds = bounds;
            let (generation, mut client) = accepted_peer(runtime);
            let accepted = runtime.peers[&generation].created_instant(runtime.started);
            client
                .write_all(&connect_v311(b"read-deferral-grace", true))
                .unwrap();
            until_heard(runtime, generation);
            let first = accepted + CONNECT_DEADLINE + Duration::from_nanos(1);
            let grace = Duration::from_secs(5);
            for (at, closes) in [
                (first, false),
                (first + grace, false),
                (first + grace + Duration::from_nanos(1), true),
            ] {
                runtime
                    .peer_deadline_check(generation, at, false, false)
                    .unwrap();
                assert_eq!(
                    ended(runtime, generation),
                    closes,
                    "{:?} past the deadline, under a partial-packet timeout of {partial:?}",
                    at - first
                );
            }
        });
    }
}
