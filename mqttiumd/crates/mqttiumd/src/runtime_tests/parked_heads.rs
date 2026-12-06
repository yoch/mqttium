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

/// The identifier of a PUBLISH the subscriber read.
fn publish_id(kind: u8, body: &[u8]) -> u16 {
    assert_eq!(kind & 0xf0, 0x30, "a PUBLISH expected, got {kind:#x}");
    // Topic `t` (three bytes), then the packet identifier.
    u16::from_be_bytes([body[3], body[4]])
}

/// One QoS 2 publication of `publisher` to `t`, its exchange completed.
fn publish_qos2(
    runtime: &mut Runtime<'_>,
    publisher: ConnectionGeneration,
    socket: &mut TcpStream,
    id: u8,
    properties: &[u8],
) {
    let body = [&[0, 1, b't', 0, id][..], properties, &[id]].concat();
    runtime.packet(publisher, 0x34, body).unwrap();
    assert_eq!(served_frame(runtime, socket), (0x50, vec![0, id]));
    runtime.packet(publisher, 0x62, vec![0, id]).unwrap();
    assert_eq!(served_frame(runtime, socket).0, 0x70);
}

/// On one connection, PUBREC A is refused for a receipt slot, then PUBREC
/// B arrives for a delivery whose start is still being stored
/// (`StartPending`), which records its rank without a receipt slot. When
/// the slot is released, the PUBRELs leave in the order of the PUBRECs: A
/// then B (MQTT-4.6.0-6 of 3.1.1, MQTT-4.6.0-5 of 5).
#[test]
fn a_refused_pubrec_keeps_its_rank_before_a_later_early_pubrec() {
    with_settling_runtime(Limits::BOUNDED, |runtime, _| {
        let (subscriber, mut client) = connected(runtime, b"pubrec-order", SessionExpiry::Never);
        let (publisher, mut publishing) =
            connected(runtime, b"pubrec-publisher", SessionExpiry::Never);
        runtime
            .packet(subscriber, 0x82, vec![0, 1, 0, 0, 1, b't', 2])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90);
        // A has no expiry: its PUBREC prepares the PUBREL at once, which
        // takes a receipt slot.
        publish_qos2(runtime, publisher, &mut publishing, 1, &[0]);
        let (kind, body) = served_frame(runtime, &mut client);
        let a = publish_id(kind, &body);
        // B expires: its start is stored when its frame starts, and the
        // result of that command is held back.
        runtime.hold_delivery_started = true;
        publish_qos2(runtime, publisher, &mut publishing, 2, &[5, 0x02, 0, 0, 0, 60]);
        let (kind, body) = served_frame(runtime, &mut client);
        let b = publish_id(kind, &body);
        until(runtime, |r| !r.held_results.is_empty());
        runtime.force_pubrec_capacity = Some((subscriber, OutboundPacketId::new(a), Resource::ReceiptSlots));
        runtime
            .packet(subscriber, 0x50, a.to_be_bytes().to_vec())
            .unwrap();
        runtime
            .packet(subscriber, 0x50, b.to_be_bytes().to_vec())
            .unwrap();
        for _ in 0..3 {
            runtime.turn_at(Instant::now()).unwrap();
        }
        runtime.force_pubrec_capacity = None;
        runtime.release_for_test(Resource::ReceiptSlots);
        for held in std::mem::take(&mut runtime.held_results) {
            runtime.queue(held).unwrap();
        }
        let mut released = Vec::new();
        while released.len() < 2 {
            let (kind, body) = served_frame(runtime, &mut client);
            assert_eq!(kind, 0x62, "a PUBREL expected, got {kind:#x} {body:?}");
            released.push(u16::from_be_bytes([body[0], body[1]]));
            runtime.packet(subscriber, 0x70, body[..2].to_vec()).unwrap();
        }
        assert_eq!(released, [a, b], "PUBREL in the order of the PUBRECs");
    });
}
