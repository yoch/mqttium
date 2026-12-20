//! The registration of the delivery shards at start-up is bounded by
//! `mqttiumd_startup_timeout`, as every other start-up step that waits for
//! the store: a registration held past the configured bound is refused at
//! it, and one that ends within it is served, whichever side of 30 s the
//! bound lies.

use super::*;

/// What a start with held shard registrations came to.
struct Judged {
    /// The refusal, if any.
    code: Option<&'static str>,
    /// How long the start took to be judged, from the start of the pool's
    /// registration.
    took: Duration,
    /// Whether the journal said `ready`.
    ready: bool,
}

/// Plays a start with one delivery shard per entry of `holds`, the
/// registration of each held for its entry, under a start-up timeout of
/// `bound`, each hold counted from the start of the pool's registration.
/// Each shard is released at its hold, or once the coordinator has decided
/// its wait for the shards' readiness, whichever comes first: a refused
/// start then joins its shards within the stop's bound, and a held shard
/// answers only after the coordinator's refusal, however late it runs.
fn registration_held(bound: Duration, holds: &[Duration]) -> Judged {
    assert!((1..=2).contains(&holds.len()));
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let shards = holds.len();
    let mut writer = Writer::spawn_configured_sharded(
        path,
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Durable,
        shards,
    )
    .unwrap();
    let (deadline_to, deadline_rx) = std::sync::mpsc::channel::<Instant>();
    let (decided_to, decided_rx) = std::sync::mpsc::channel::<()>();
    let (releases, helds): (Vec<_>, Vec<_>) = holds
        .iter()
        .map(|_| std::sync::mpsc::channel::<()>())
        .unzip();
    let mut helds = helds.into_iter();
    crate::delivery_shard::STARTUP_SEAM.with(|seam| {
        *seam.borrow_mut() = Some(crate::delivery_shard::StartupSeam {
            fail_spawn_at: usize::MAX,
            hold_first: helds.next(),
            hold_second: helds.next(),
            deadline_to: Some(deadline_to),
            decided_to: Some(decided_to),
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
    let ready = AtomicBool::new(false);
    let (result, took) = thread::scope(|scope| {
        // Each shard registers once its hold has passed or the coordinator
        // decided its wait; a start that is served is stopped once ready.
        let releaser = scope.spawn(|| {
            let (deadline_rx, decided_rx) = (deadline_rx, decided_rx);
            let mut releases: Vec<_> = releases.into_iter().map(Some).collect();
            let Ok(registration_deadline) = deadline_rx.recv_timeout(PATIENCE) else {
                drop(releases);
                cancel.store(true, Ordering::Release);
                return None;
            };
            let started = registration_deadline - bound;
            let last = holds.iter().max().copied().unwrap_or_default();
            let deadline = started + last + PATIENCE;
            let mut decided = false;
            while !ended.load(Ordering::Acquire) && Instant::now() < deadline {
                decided |= decided_rx.try_recv().is_ok();
                for (release, hold) in releases.iter_mut().zip(holds) {
                    if decided || Instant::now() >= started + *hold {
                        drop(release.take());
                    }
                }
                let seen = std::fs::read_to_string(&event_path)
                    .unwrap_or_default()
                    .lines()
                    .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                    .any(|e| e["kind"] == "ready");
                if seen {
                    ready.store(true, Ordering::Release);
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
            drop(releases);
            cancel.store(true, Ordering::Release);
            Some(started)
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
            shards,
        );
        let judged = Instant::now();
        ended.store(true, Ordering::Release);
        let started = releaser
            .join()
            .unwrap()
            .expect("the pool's registration started");
        (result, judged.saturating_duration_since(started))
    });
    crate::delivery_shard::STARTUP_SEAM.with(|seam| seam.borrow_mut().take());
    let code = result.as_ref().err().map(|failure| failure.code);
    let _ = super::super::start::finish_threaded(&mut writer, &events, &cancel, result);
    Judged {
        code,
        took,
        ready: ready.load(Ordering::Acquire),
    }
}

/// Under a start-up timeout of 3 s, a shard registration held past it is
/// refused at the bound, not served late; the shard, released once the
/// refusal is decided, is joined.
#[test]
fn a_shard_registration_past_a_short_startup_timeout_is_refused() {
    let (bound, hold) = (Duration::from_secs(3), Duration::from_secs(6));
    let judged = registration_held(bound, &[hold]);
    assert_eq!(
        judged.code,
        Some("shard_startup_deadline"),
        "a shard registration answered {hold:?} late under a start-up timeout of {bound:?} \
         (judged after {:?})",
        judged.took
    );
    assert!(!judged.ready);
}

/// Under a start-up timeout of 40 s, a shard registration held 32 s (past
/// the 30 s the shards once waited) is served: the journal says `ready`
/// and the run, cancelled once ready, succeeds.
#[test]
fn a_shard_registration_within_a_long_startup_timeout_is_served() {
    let (bound, hold) = (Duration::from_secs(40), Duration::from_secs(32));
    let judged = registration_held(bound, &[hold]);
    assert!(
        judged.ready && judged.code.is_none(),
        "a shard registration answered {hold:?} late was not served ({:?}, ready {}) after \
         {:?} under a start-up timeout of {bound:?}",
        judged.code,
        judged.ready,
        judged.took
    );
    assert!(
        judged.took >= hold,
        "the start was judged after {:?}",
        judged.took
    );
}

/// Two shards share one start-up deadline: the first registers at 1 s, the
/// second would at 4 s, past the 3 s bound. The coordinator refuses the
/// start at the common deadline; waiting a fresh bound for the second
/// receiver would instead take the second shard's own refusal, once it is
/// released after the coordinator's decision.
#[test]
fn two_shard_registrations_share_one_startup_deadline() {
    let bound = Duration::from_secs(3);
    let judged = registration_held(bound, &[Duration::from_secs(1), Duration::from_secs(4)]);
    assert_eq!(
        judged.code,
        Some("shard_startup_deadline"),
        "judged after {:?}",
        judged.took
    );
    assert!(!judged.ready);
}
