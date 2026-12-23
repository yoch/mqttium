//! The start-up asks the store for the per-session queued counts only when
//! a queue bound is in force: without one (`max_queued_messages 0`) the
//! counts are never read, so the start neither scans for them nor waits
//! for them, and cannot fail on them.
use super::*;

/// Starts a run with `max_queued_messages`, stops it at its first serving
/// pass, and returns how many times the start asked for the counts.
fn queued_counts_requests(max_queued_messages: u32) -> u32 {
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
    let (seam_stop, seam_cancel) = (stop.clone(), cancel.clone());
    super::super::start::AFTER_SERVE_CANCEL_CHECK.with(|seam| {
        *seam.borrow_mut() = Some(Box::new(move |_: &super::super::start::Acceptor, _| {
            seam_stop.stop(&seam_cancel)
        }));
    });
    crate::writer::QUEUED_COUNTS_REQUESTS.with(|n| n.set(0));
    let mut limits = Limits::BOUNDED;
    limits.settings.max_queued_messages = max_queued_messages;
    let result = super::super::start::run_inner_with(
        super::super::start::Endpoint::single("127.0.0.1:0".parse().unwrap(), None),
        Hooks::default(),
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        limits,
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
    crate::writer::QUEUED_COUNTS_REQUESTS.with(std::cell::Cell::get)
}

#[test]
fn a_start_without_a_queue_bound_never_asks_for_the_queued_counts() {
    assert_eq!(queued_counts_requests(0), 0);
}

#[test]
fn a_start_with_a_queue_bound_asks_for_the_queued_counts_once() {
    assert_eq!(queued_counts_requests(1_000), 1);
}
