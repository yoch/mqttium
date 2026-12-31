//! A message-expiry sweep removes up to its bound of copies at once. The
//! removal the store committed is applied to the owner in one step, also
//! for a full sweep, and the inputs behind it are served in the same drain.
use super::*;
use mqttiumd_contract::ids::{
    LogicalOwnerId, PublicationId, PublicationSeq, RunEpoch, StoreIncarnation,
};
use mqttiumd_contract::message_expiry::ExpiredDelivery;

#[test]
fn a_full_message_expiry_sweep_is_applied_and_starves_nothing() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"expiry-batch"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        let bound = mqttiumd_store_api::MESSAGE_EXPIRY_SWEEP_DELIVERIES;
        let removed: Vec<ExpiredDelivery> = (1..=bound as u64)
            .map(|raw| ExpiredDelivery {
                payload_len: 0,
                qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        StoreIncarnation::new(1),
                        RunEpoch::new(1),
                        LogicalOwnerId::new(0),
                        PublicationSeq::new(1 << 40 | raw),
                    ),
                    index: 0,
                },
                target: SessionId::new(1 << 40 | raw),
            })
            .collect();
        runtime.message_sweep.removed = Some(BoundedVec::from_slice(&removed, bound).unwrap());
        runtime.packet(generation, 0xC0, Vec::new()).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            runtime.inputs.is_empty(),
            "the ordinary lane is served: {:?}",
            runtime.inputs
        );
        assert!(
            runtime.message_sweep.removed.is_none(),
            "a full sweep's removal is applied"
        );
        assert_eq!(served_frame(runtime, &mut client).0, 0xD0);
    });
}

/// The core has room for the deliveries that the store removed, whatever else it
/// holds. It would be wrong to refuse them: the run ends, and says why.
#[test]
fn removed_deliveries_that_the_core_refuses_end_the_run() {
    with_runtime(128, |runtime, _| {
        runtime.test_controls.force_result_slots =
            Some(|input| matches!(input, Input::MessagesExpired { .. }));
        runtime.message_sweep.removed = Some(BoundedVec::from_slice(&[], 1).unwrap());
        let ended = runtime.drain_inputs().expect_err("the run ends");
        assert_eq!(ended.code, "message_expiry_refused");
    });
}
