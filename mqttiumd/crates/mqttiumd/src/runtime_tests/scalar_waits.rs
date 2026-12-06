//! What the tests of the coordinator's scalar obligations share: the
//! coordinator brought to rest with its tick removed, the product's
//! decision on empty message-expiry sweeps, and a writer control lane the
//! test holds full.
pub(super) use super::peer_deadlines::Uncapped;
use super::*;

/// The product's decision on empty message-expiry sweeps, for this thread
/// until dropped (`SKIPS_EMPTY_SWEEPS_IN_TESTS`).
pub(super) struct SkipsEmptySweeps(bool);

impl SkipsEmptySweeps {
    pub(super) fn on() -> Self {
        Self(SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true)))
    }
}

impl Drop for SkipsEmptySweeps {
    fn drop(&mut self) {
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(self.0));
    }
}

/// Passes 250 ms apart on `clock` until one ends in a wait that only a
/// signal ends; the end of that pass.
#[track_caller]
pub(super) fn rest(runtime: &mut Runtime<'_>, clock: &crate::mono::Frozen) -> PassEnd {
    let deadline = Instant::now() + PATIENCE;
    loop {
        clock.advance(Duration::from_millis(250));
        let before = runtime.progress;
        runtime.turn_at(clock.now()).unwrap();
        let end = runtime.after_pass(runtime.progress == before, true, clock.now());
        if end.wait_until() == Some(None) {
            return end;
        }
        assert!(
            Instant::now() < deadline,
            "the coordinator never rests: {end:?}, obligations {:?}",
            runtime.tick_obligations(clock.now())
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// Whether the tick still finds the obligation `name`.
pub(super) fn ticked(runtime: &Runtime<'_>, now: Instant, name: &str) -> bool {
    runtime
        .tick_obligations(now)
        .iter()
        .any(|(obligation, _)| *obligation == name)
}

/// The wait after an idle pass at `now`: `None` for another pass at once.
pub(super) fn wait_after(runtime: &Runtime<'_>, now: Instant) -> Option<Option<Instant>> {
    runtime.after_pass(true, true, now).wait_until()
}

/// Passes on `clock` until the Will inventory owes a read, as the step
/// that moved a Will on leaves it; the read that step queued at once is
/// taken back, so that the read owed waits for the discovery's throttle.
#[track_caller]
pub(super) fn owe_will_discovery(runtime: &mut Runtime<'_>, clock: &crate::mono::Frozen) {
    let deadline = Instant::now() + PATIENCE;
    while !runtime.owner.will_discovery_owed() {
        assert!(Instant::now() < deadline, "no Will discovery owed");
        runtime.turn_at(clock.now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    for lane in [&mut runtime.control_inputs, &mut runtime.inputs] {
        for _ in 0..lane.len() {
            let input = lane.pop_front().unwrap();
            if !matches!(input, Input::DiscoverWills) {
                lane.push_back(input);
            }
        }
    }
}

/// The writer's control lane, replaced by a lane of one place the test
/// reads and holds full: a request the coordinator offers is refused
/// until the test takes the one held.
pub(super) struct HeldControlLane {
    original: Option<crate::wake::Signalled<ControlRequest>>,
    pub(super) rx: crate::wake::LaneReceiver<ControlRequest>,
}

impl HeldControlLane {
    pub(super) fn full(runtime: &mut Runtime<'_>) -> Self {
        let (tx, rx) =
            crate::wake::signalled_with_space(1, &crate::wake::Wake::new(), &runtime.wake);
        tx.try_send(ControlRequest::Barrier).unwrap();
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, tx);
        Self {
            original: Some(original),
            rx,
        }
    }

    /// Gives the writer its own lane back.
    pub(super) fn release(mut self, runtime: &mut Runtime<'_>) {
        if let Some(original) = self.original.take() {
            runtime.writer.threaded_mut().control_sender = original;
        }
    }
}
