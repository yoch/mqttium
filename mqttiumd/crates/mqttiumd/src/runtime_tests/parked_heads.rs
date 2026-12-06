//! Inputs the core refuses for a resource (`Runtime::drain_inputs`).
//!
//! A refused input must neither burn the selections of the inputs that
//! may release it, nor lose its place relative to the later inputs it
//! orders, nor wait for a release that no event announces.
use super::settled_wait::{connected, quiesce, unmatched_publication, with_settling_runtime};
use super::*;
use mqttiumd_contract::packet::Qos2Ack;

fn session_of(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> SessionId {
    runtime
        .owner
        .connections()
        .find_map(|(session, connection)| (connection == generation).then_some(session))
        .expect("the connection's session")
}

/// 32 768 observed PUBRECs that the core refuses for want of a receipt
/// slot (as a full receipt window does while its oldest result is
/// outstanding), ahead of one ordinary input, at the allowance of 4 096
/// connections, whose pass is capped at 32 768 selections. With no new
/// traffic and no clock advance, the ordinary input, which in the product
/// is the result that releases the window, is stepped within two passes:
/// the refused acknowledgements do not take every selection of each pass.
#[test]
fn sustained_refused_acknowledgements_leave_the_ordinary_input_a_bounded_delay() {
    const ACKS: usize = 32_768;
    let limits = Limits::new(4_096);
    assert_eq!(limits.drain_steps, ACKS);
    with_settling_runtime(limits, |runtime, _| {
        let (subscriber, _socket) = connected(runtime, b"acks-refused", SessionExpiry::Never);
        let (other, _other_socket) = connected(runtime, b"acks-other", SessionExpiry::Never);
        quiesce(runtime);
        let connection = ConnectionKey {
            session: session_of(runtime, subscriber),
            generation: subscriber,
        };
        runtime.force_pubrec_capacity = Some((subscriber, None, Resource::ReceiptSlots));
        for n in 0..ACKS {
            let id = u16::try_from(n % 65_535 + 1).unwrap();
            runtime
                .queue(Input::ObservedQos2Ack {
                    connection,
                    kind: Qos2Ack::Pubrec,
                    packet_id: OutboundPacketId::new(id).unwrap(),
                    reason: 0,
                    target: None,
                })
                .unwrap();
        }
        runtime
            .packet(other, 0x30, unmatched_publication(0))
            .unwrap();
        let mut served = None;
        for pass in 1..=4 {
            runtime.turn_at(Instant::now()).unwrap();
            if runtime.inputs.is_empty() {
                served = Some(pass);
                break;
            }
        }
        let report = runtime.rest_report();
        runtime.force_pubrec_capacity = None;
        runtime.ack_inputs.clear();
        assert!(
            served.is_some_and(|pass| pass <= 2),
            "the ordinary input was stepped after {served:?} passes: {report}"
        );
    });
}
