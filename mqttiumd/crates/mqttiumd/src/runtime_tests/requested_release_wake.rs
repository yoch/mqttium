//! A PUBREL whose release finds the effect box full is consumed into a
//! requested release (record 0074): nothing hands the PUBREL back, so the
//! runtime must ask for the owner's wake once a dispatch hands effects on,
//! and the PUBCOMP follows.
use super::*;

#[test]
fn a_pubrel_recorded_for_want_of_effect_slots_gets_its_pubcomp_once_room_returns() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = connected(runtime, b"requested");
        let (filler, mut filler_client) = connected(runtime, b"filler");
        let session = runtime.sessions[b"requested".as_slice()].id;
        runtime.packet(generation, 0x34, publish_body(1)).unwrap();
        loop {
            let (kind, _) = served_frame(runtime, &mut client);
            if kind == 0x50 {
                break;
            }
        }
        let id = InboundPacketId::new(1).unwrap();
        until(runtime, |r| {
            r.owner
                .exchange(session, id)
                .is_some_and(|(_, phase)| phase == ExchangePhase::AwaitPubrel)
        });
        // The box is filled by another session's PINGRESPs, stepped on the
        // owner directly, until a step finds no room.
        let mut order = 1000;
        let mut stepped = 0;
        loop {
            let outcome = runtime.owner.step(
                Input::Packet {
                    connection: filler,
                    ingress_order: order,
                    packet: InboundPacket::Pingreq,
                },
                TurnGrant {
                    work_limit: WorkUnits::new(65536),
                },
            );
            order += 1;
            if !matches!(outcome, StepOutcome::Applied { .. }) {
                break;
            }
            stepped += 1;
        }
        let filled = runtime.owner.outbox().len();
        runtime.packet(generation, 0x62, vec![0, 1]).unwrap();
        runtime.drain_inputs().unwrap();
        assert_eq!(
            runtime.owner.exchange(session, id).map(|(_, phase)| phase),
            Some(ExchangePhase::ReleaseRequested),
            "the PUBREL found the box full ({filled} effects): {}",
            runtime.rest_report()
        );
        // The PINGRESPs leave; the requested release is submitted and its
        // PUBCOMP sent once committed.
        let mut pingresps = 0;
        while pingresps < stepped {
            let (kind, _) = served_frame(runtime, &mut filler_client);
            if kind == 0xd0 {
                pingresps += 1;
            }
        }
        loop {
            let (kind, body) = served_frame(runtime, &mut client);
            if kind == 0x70 {
                assert_eq!(&body[..2], &[0, 1]);
                break;
            }
        }
    });
}
