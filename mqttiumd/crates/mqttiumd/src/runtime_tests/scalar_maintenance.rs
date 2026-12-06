//! Receipt maintenance owed by the coordinator ends its wait at the
//! instant it is owed, without the tick.
use super::scalar_waits::*;
use super::*;

/// Maintenance owed after a pass (the tests flush it at once) makes the
/// wait after that pass zero, not the tick's; the next pass queues it,
/// and the wait no longer counts it.
#[test]
fn owed_maintenance_ends_the_wait_at_once_without_the_tick() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        runtime.maintenance_needed = true;
        let now = clock.now();
        assert!(
            !ticked(runtime, now, "maintenance"),
            "maintenance still needs the tick: {:?}",
            runtime.tick_obligations(now)
        );
        let until = wait_after(runtime, now);
        assert!(
            matches!(until, Some(Some(until)) if until <= now),
            "owed maintenance does not end the wait at once: {until:?}"
        );
        runtime.turn_at(now).unwrap();
        assert!(!runtime.maintenance_needed, "the pass did not queue it");
        rest(runtime, &clock);
    });
}
