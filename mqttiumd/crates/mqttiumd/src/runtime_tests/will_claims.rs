//! A device is lost, its broker publishes its Will, `offline`, at QoS 1. The
//! device comes back and says `online` at QoS 0 at once. A reader at QoS 1
//! reads them in that order (MQTT-4.6.0-5 of MQTT 5): the copy of the Will is
//! claimed with its commit, and leaves before the CONNACK of the device.
use super::*;
use qos0_order::{KEPT, PLAIN, TOPIC, client, payloads, publish, settle, subscribe};

/// `device`, its Will at QoS 1, retained or not.
fn device(runtime: &mut Runtime<'_>, retain: bool) -> (ConnectionGeneration, TcpStream) {
    let (generation, socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        clean_start: true,
        expiry: SessionExpiry::OnDisconnect,
        will: Some(mqttiumd_contract::will::WillSpec {
            retain,
            qos: mqttiumd_contract::packet::Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(&[TOPIC], 1).unwrap(),
            payload: SharedBytes::copy_from(b"f", 1).unwrap(),
        }),
        ..connect_packet(b"device")
    };
    runtime.connect(generation, connect).unwrap();
    (generation, socket)
}

/// The store is slow: a command that follows another one has a commit of its
/// own, and the CONNACK would not wait for it.
#[test]
fn a_client_that_comes_back_speaks_behind_its_will_at_qos1() {
    let mut wrong = Vec::new();
    for retain in [false, true] {
        for shards in [None, NonZeroUsize::new(2)] {
            let gate = Arc::new(TurnGate::default());
            gate.slow_down(Duration::from_millis(5));
            let writer = match shards {
                Some(count) => TestWriter::ShardedLogGated(count, gate),
                None => TestWriter::DurableGated(gate),
            };
            with_runtime_layout(128, writer, Hooks::default(), |runtime, _| {
                let (reader, mut reading) = client(runtime, b"reader", 8);
                subscribe(runtime, reader, TOPIC, 1);
                settle(runtime);
                assert_eq!(read_frame(&mut reading).0, 0x90);
                let (mut lost, mut socket) = device(runtime, retain);
                assert_eq!(served_frame(runtime, &mut socket).0, 0x20);
                for round in 0..5 {
                    runtime.close(lost, "test_close").unwrap();
                    (lost, socket) = device(runtime, retain);
                    assert_eq!(served_frame(runtime, &mut socket).0, 0x20);
                    let online = if retain { KEPT } else { PLAIN };
                    publish(runtime, lost, online, TOPIC, b'n');
                    let read = payloads(runtime, &mut reading, 2, true);
                    if read != "fn" {
                        wrong.push(format!("{shards:?}, {retain}, {round}: {read}"));
                    }
                }
            });
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
