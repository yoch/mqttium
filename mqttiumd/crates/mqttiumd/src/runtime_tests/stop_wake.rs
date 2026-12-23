//! A stop request reaches a coordinator that waits: the signal handler
//! (`runtime/start.rs:run`) raises it through a `StopWaiter`, which sets the
//! cancel flag and signals the coordinator's `Wake`, so that a wait with no
//! time bound ends at once. The single-owner mode's wait is covered in
//! `net::reactor`'s tests.
use super::*;

/// Threaded I/O: a stop raised after the serving loop read the cancel flag
/// clear, as the handler raises it, leaves the coordinator's signal
/// pending, so its next wait returns at once instead of at its bound.
#[test]
fn a_stop_raised_after_the_last_cancel_check_signals_the_coordinator() {
    let directory = Directory::new();
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
    )
    .unwrap();
    let coordinator = writer.wake.clone();
    let stop = crate::wake::StopWaiter::default();
    let seen = std::rc::Rc::new(std::cell::Cell::new(None));
    let (seam_stop, seam_cancel, seam_seen) = (stop.clone(), cancel.clone(), seen.clone());
    super::super::start::AFTER_SERVE_CANCEL_CHECK.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |_: &super::super::start::Acceptor, _| {
            if seam_seen.get().is_some() {
                return;
            }
            // Whatever signalled the coordinator before is consumed here,
            // as a wait that began now would consume it.
            let _ = coordinator.take();
            seam_stop.stop(&seam_cancel);
            seam_seen.set(Some(coordinator.is_pending()));
        }));
    });
    let started = Instant::now();
    let result = super::super::start::run_inner_with(
        super::super::start::Endpoint::single("127.0.0.1:0".parse().unwrap(), None),
        Hooks::default(),
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        0,
        &mut StopWait::new(PATIENCE, events.clone(), Default::default(), stop.clone()),
        Vec::new(),
        None,
        crate::runtime::reload::Reload::default(),
        None,
    );
    super::super::start::AFTER_SERVE_CANCEL_CHECK.with(|seam| seam.borrow_mut().take());
    finish_startup_writer(&mut writer);
    assert!(result.is_ok(), "the stopped run failed: {:?}", result.err());
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(
        seen.get(),
        Some(true),
        "the stop set the cancel flag and left the waiting coordinator unsignalled"
    );
}

/// An acceptor thread that ends without a word on its lane, while its
/// coordinator waits with nothing else to do: the end wakes the
/// coordinator, which finds the lane closed and fails the run
/// (`accept_failed`) at once, not at whatever later event. As in the
/// product, the waits are uncapped without delivery shards
/// (`UNCAPPED_IDLE`) and an empty store's message-expiry sweep is skipped:
/// no timer ends the wait.
#[test]
fn an_acceptor_thread_that_ends_wakes_the_waiting_coordinator() {
    let uncapped = UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true));
    let skipped = SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true));
    let directory = Directory::new();
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
    )
    .unwrap();
    let stop = crate::wake::StopWaiter::default();
    let ended = Arc::new(std::sync::Mutex::new(None::<Instant>));
    let armed = std::rc::Rc::new(std::cell::Cell::new(false));
    let (seam_stop, seam_cancel, seam_ended, seam_armed) =
        (stop.clone(), cancel.clone(), ended.clone(), armed.clone());
    super::super::start::AFTER_SERVE_CANCEL_CHECK.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(
            move |_: &super::super::start::Acceptor, address| {
                if seam_armed.replace(true) {
                    return;
                }
                super::super::start::ACCEPTOR_UNWINDS
                    .lock()
                    .unwrap()
                    .push(address);
                let (stop, cancel, ended) =
                    (seam_stop.clone(), seam_cancel.clone(), seam_ended.clone());
                std::thread::spawn(move || {
                    // The coordinator is waiting by now, with an empty lane.
                    std::thread::sleep(Duration::from_millis(300));
                    *ended.lock().unwrap() = Some(Instant::now());
                    let _ = std::net::TcpStream::connect(address);
                    // A run that did not react is stopped.
                    std::thread::sleep(Duration::from_secs(3));
                    stop.stop(&cancel);
                });
            },
        ));
    });
    let result = super::super::start::run_inner_with(
        super::super::start::Endpoint::single("127.0.0.1:0".parse().unwrap(), None),
        Hooks::default(),
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        Limits::BOUNDED,
        0,
        &mut StopWait::new(PATIENCE, events.clone(), Default::default(), stop.clone()),
        Vec::new(),
        None,
        crate::runtime::reload::Reload::default(),
        None,
    );
    let returned = Instant::now();
    UNCAPPED_IDLE.with(|flag| flag.set(uncapped));
    SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(skipped));
    super::super::start::AFTER_SERVE_CANCEL_CHECK.with(|seam| seam.borrow_mut().take());
    finish_startup_writer(&mut writer);
    let ended = ended
        .lock()
        .unwrap()
        .expect("the acceptor thread was ended");
    assert_eq!(
        result.err().map(|failure| failure.code),
        Some("accept_failed"),
        "the run did not fail on its ended acceptor ({:?} after the end)",
        returned - ended
    );
    assert!(
        returned - ended < Duration::from_secs(2),
        "the run reacted {:?} after the end",
        returned - ended
    );
}
