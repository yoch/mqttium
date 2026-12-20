//! The registration of the delivery shards at start-up is bounded by
//! `mqttiumd_startup_timeout`, as every other start-up step that waits for
//! the store: a registration held past the configured bound is refused at
//! it, and one that ends within it is served, whichever side of 30 s the
//! bound lies.

use super::*;

/// Plays a start with one delivery shard whose registration is held for
/// `hold` under a start-up timeout of `bound`; returns the refusal code (if
/// any) and how long the start took to be judged.
fn registration_held(bound: Duration, hold: Duration) -> (Option<&'static str>, Duration) {
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        path,
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        1,
    )
    .unwrap();
    let (release, held) = std::sync::mpsc::channel::<()>();
    crate::delivery_shard::STARTUP_SEAM.with(|seam| {
        *seam.borrow_mut() = Some(crate::delivery_shard::StartupSeam {
            fail_spawn_at: usize::MAX,
            hold_first: Some(held),
        });
    });
    let settings = crate::settings::Settings {
        bounds: crate::settings::Bounds {
            startup: bound,
            ..crate::settings::Bounds::DEFAULT
        },
        ..crate::settings::Settings::default()
    };
    let ended = AtomicBool::new(false);
    let started = Instant::now();
    let (result, took) = thread::scope(|scope| {
        // The shard registers once `hold` has passed; a start that is
        // served instead of refused is stopped once ready.
        scope.spawn(|| {
            let released = started + hold;
            let deadline = released + PATIENCE;
            let mut release = Some(release);
            while !ended.load(Ordering::Acquire) && Instant::now() < deadline {
                if Instant::now() >= released {
                    drop(release.take());
                }
                let ready = std::fs::read_to_string(&event_path)
                    .unwrap_or_default()
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|e| e["kind"] == "ready");
                if ready {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            drop(release);
            cancel.store(true, Ordering::Release);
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
            1,
        );
        let took = started.elapsed();
        ended.store(true, Ordering::Release);
        (result, took)
    });
    crate::delivery_shard::STARTUP_SEAM.with(|seam| seam.borrow_mut().take());
    let code = result.as_ref().err().map(|failure| failure.code);
    let _ = super::super::start::finish_threaded(&mut writer, &events, &cancel, result);
    (code, took)
}

/// Under a start-up timeout of 3 s, a shard registration held 6 s is
/// refused, not served at 6 s. (The run returns once the held shard is
/// released and joined, at 6 s: the refusal itself is not timed here.)
#[test]
fn a_shard_registration_past_a_short_startup_timeout_is_refused() {
    let (bound, hold) = (Duration::from_secs(3), Duration::from_secs(6));
    let (code, took) = registration_held(bound, hold);
    assert_eq!(
        code,
        Some("shard_startup_deadline"),
        "a shard registration answered {hold:?} late under a start-up timeout of {bound:?} \
         (judged after {took:?})"
    );
}

/// Under a start-up timeout of 40 s, a shard registration held 32 s (past
/// the 30 s the shards once waited) is served.
#[test]
fn a_shard_registration_within_a_long_startup_timeout_is_served() {
    let (bound, hold) = (Duration::from_secs(40), Duration::from_secs(32));
    let (code, took) = registration_held(bound, hold);
    // A served start ends by its cancellation once ready.
    assert!(
        !matches!(
            code,
            Some("shard_startup_deadline" | "shard_receipt_registration_deadline")
        ),
        "a shard registration answered {hold:?} late was refused ({code:?}) after {took:?} \
         under a start-up timeout of {bound:?}"
    );
    assert!(took >= hold, "the start was judged after {took:?}");
}
