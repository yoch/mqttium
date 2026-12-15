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
        &stop,
        Vec::new(),
        None,
        crate::runtime::reload::Reload::default(),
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
