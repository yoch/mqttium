//! The stored part of the scalar obligations' bound
//! (`wait_bound::WaitBound`): a wait at rest keeps it, and the
//! oracle that computes the bound again at every wait
//! (`Runtime::check_wait_bound`) catches a stored instant that an input
//! changed without discarding it.
use super::scalar_waits::*;
use super::*;

#[test]
fn a_stored_scalar_bound_that_an_input_moved_is_caught_by_the_oracle() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let now = clock.now();
        assert_eq!(wait_after(runtime, now), Some(None), "not at rest");
        assert!(
            runtime.wait_bound.get().valid,
            "a wait at rest did not keep the scalar bound"
        );
        // A continuation of a sweep is owed at once, and the stored bound
        // is not discarded: the oracle refuses the wait.
        let after = ExpiryCursor::AfterPublication(mqttiumd_contract::ids::PublicationId::new(
            runtime.incarnation,
            runtime.epoch,
            LogicalOwnerId::new(0),
            mqttiumd_contract::ids::PublicationSeq::new(1),
        ));
        runtime.message_expiry_after = Some(after);
        let message = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.after_pass(true, true, now);
        }))
        .err()
        .and_then(|payload| payload.downcast_ref::<String>().cloned())
        .expect("a stale stored scalar bound passed the oracle");
        assert!(
            message.contains("the stored wait bound is late"),
            "caught for another reason: {message}"
        );
        // Discarded, the bound is computed again: the sweep is due now.
        runtime.scalars_moved();
        assert_eq!(wait_after(runtime, now), Some(Some(now)));
        runtime.message_expiry_after = None;
        runtime.scalars_moved();
        assert_eq!(wait_after(runtime, now), Some(None));
    });
}
