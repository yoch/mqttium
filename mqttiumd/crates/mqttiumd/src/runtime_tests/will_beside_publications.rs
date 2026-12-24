//! A Will that is due on a broker at work: two clients publish at QoS 1, each
//! its next message before the answer to the last, so one is always with the
//! store. The Will goes among them, not after them. On the real writer and
//! the log store.
use super::*;

const TOPIC: &[u8] = b"atelier/sensor/status";
/// How long the two clients publish if the Will does not come.
const TRAFFIC: Duration = Duration::from_secs(3);
/// The messages a client leaves without an answer, fewer than it may.
const UNANSWERED: u16 = 4;

/// Whether a frame waits in `client`.
fn heard(client: &TcpStream) -> bool {
    client.set_nonblocking(true).unwrap();
    let heard = matches!(client.peek(&mut [0]), Ok(1..));
    client.set_nonblocking(false).unwrap();
    heard
}

#[test]
fn a_will_goes_while_two_clients_publish() {
    with_runtime_layout(128, TestWriter::Log, Hooks::default(), |runtime, _| {
        let (watcher, mut watching) = connected(runtime, b"dashboard");
        let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
        subscribe.extend_from_slice(TOPIC);
        subscribe.push(1);
        runtime.packet(watcher, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut watching).0, 0x90);
        let mut publishers = [connected(runtime, b"one"), connected(runtime, b"two")];

        let (dying, mut client) = peer(runtime);
        let sensor = will_connect(b"sensor", SessionExpiry::After(600));
        runtime.connect(dying, sensor).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);

        let mut sent = 0;
        let mut publish = |runtime: &mut Runtime<'_>| {
            sent += 1;
            for (generation, client) in &mut publishers {
                if sent > UNANSWERED {
                    assert_eq!(served_frame(runtime, client).0, 0x40);
                }
                let message = publish_body(sent);
                runtime.packet(*generation, 0x32, message).unwrap();
            }
            pump(runtime);
            sent
        };
        publish(runtime);
        runtime.close(dying, "test_close").unwrap();
        let started = Instant::now();
        let mut messages = 0;
        while !heard(&watching) && started.elapsed() < TRAFFIC {
            messages = publish(runtime);
        }
        let amid = heard(&watching);
        let (first, body) = served_frame(runtime, &mut watching);
        assert_eq!((first >> 4, &body[2..2 + TOPIC.len()]), (3, TOPIC));
        assert!(
            amid,
            "each client published {messages} messages in {TRAFFIC:?} and the Will did not come; it came {:?} after the last",
            started.elapsed().saturating_sub(TRAFFIC)
        );
    });
}
