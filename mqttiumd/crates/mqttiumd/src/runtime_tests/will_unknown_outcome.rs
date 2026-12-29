//! A Will whose outcome is unknown, as when its answer is lost: the store may
//! have published it, and the broker asks for its receipt ten seconds later.
//! It holds its client, and nobody else at the door. On the real writer and
//! durable store.
use super::*;

const TOPIC: &[u8] = b"atelier/sensor/status";

/// `test` once `sensor` is lost, with a retained Will that the store has
/// published and whose answer was lost.
fn unknown(test: impl FnOnce(&mut Runtime<'_>)) {
    let controls = Directory::new();
    let clock = Arc::new(crate::session_time::SystemClock::new().unwrap());
    let hooks = Hooks {
        directory: Some(controls.0.clone()),
        pause: vec![],
    };
    with_runtime_clock_hooks(128, clock, hooks, |runtime, _| {
        let (lost, mut client) = peer(runtime);
        let mut connect = will_connect(b"sensor", SessionExpiry::After(600));
        connect.keep_alive = 0;
        connect.will.as_mut().unwrap().retain = true;
        runtime.connect(lost, connect).unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        std::fs::write(controls.0.join("drop-next-will-admission-result"), b"").unwrap();
        runtime.close(lost, "test_close").unwrap();
        until(runtime, |r| {
            r.owner.will_status().admission_pending
                && r.inflight.is_empty()
                && r.lifecycle_inflight.is_empty()
        });
        test(runtime);
    });
}

/// The ten seconds are over: the receipt of the Will is asked for.
fn receipt(runtime: &mut Runtime<'_>) {
    let (_, token) = runtime.owner.will_dispatch().expect("a Will");
    let now = LogicalTime::new(0);
    runtime.queue(Input::Deadline { token, now }).unwrap();
}

/// `sensor` returns, without a Will.
fn returned(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (again, client) = peer(runtime);
    runtime.connect(again, connect_packet(b"sensor")).unwrap();
    until(runtime, |r| awaits_its_will(r, again));
    (again, client)
}

fn publish(runtime: &mut Runtime<'_>, from: ConnectionGeneration, first: u8, payload: &[u8]) {
    let mut body = vec![0, TOPIC.len() as u8];
    body.extend_from_slice(TOPIC);
    body.push(0);
    body.extend_from_slice(payload);
    runtime.packet(from, first, body).unwrap();
}

/// The store has the Will no more: that says nothing to the broker, which has
/// not given it to its receivers yet. The client that returns waits.
#[test]
fn a_connect_waits_for_the_answer_of_its_will() {
    unknown(|runtime| {
        let (again, mut client) = returned(runtime);
        for _ in 0..20 {
            pump(runtime);
            assert!(runtime.will_connects.contains_key(&again), "it goes on");
        }
        assert!(
            (runtime.will_barrier_due(runtime.clock_now())).is_none(),
            "it asks the store again and again"
        );
        receipt(runtime);
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
        assert!(!runtime.owner.will_status().admission_pending);
    });
}

/// The store did not publish a Will, and its answer was lost. The user loses
/// its access meanwhile, and its Wills with it, then has it again. Its client
/// waits for the last answer of that Will, which is a refusal, and which
/// nothing follows: it goes on all the same.
#[test]
fn a_connect_goes_on_once_its_will_is_refused() {
    with_runtime(128, |runtime, directory| {
        let (other, _other) = peer(runtime);
        let mut connect = connect_packet(b"other");
        connect.expiry = SessionExpiry::After(600);
        runtime.connect(other, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        runtime.close(other, "test_close").unwrap();
        until(runtime, |r| !r.peers.contains_key(&other));
        let will = fenced_will::fenced_in_the_box(runtime, b"sensor").without_its_answer(runtime);
        until(runtime, |r| r.peers.is_empty() && r.inflight.is_empty());
        let [guard] = (runtime.owner.session_owners())
            .map(|(guard, ..)| guard)
            .collect::<Vec<_>>()[..]
        else {
            panic!("the session of `other` alone");
        };
        runtime
            .queue(Input::EndAbsentSession {
                guard,
                reason: SessionEndReason::PolicyRevoked,
            })
            .unwrap();
        until(runtime, |r| r.owner.session_owners().len() == 0);
        assert!(runtime.owner.will_operation_is_live(will));
        let state =
            mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert!(state.wills.is_empty(), "the store has the Will");
        let (_, mut client) = returned(runtime);
        receipt(runtime);
        let (first, body) = served_frame(runtime, &mut client);
        assert_eq!((first, body[1]), (0x20, 0), "it is refused");
        assert!(!runtime.owner.will_operation_is_live(will));
    });
}

/// A client does not wait longer than a CONNECT may. It tries again, and gets
/// in once the receipt is there.
#[test]
fn a_client_refused_for_its_will_gets_in_later() {
    unknown(|runtime| {
        let (refused, _client) = returned(runtime);
        runtime.close(refused, "connect_deadline").unwrap();
        until(runtime, |r| !r.peers.contains_key(&refused));
        let (_, mut client) = returned(runtime);
        receipt(runtime);
        assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    });
}

/// A retained message on the topic of the Will, and the next one of its client,
/// are taken at once. Their receiver gets them after the receipt, in their
/// order.
#[test]
fn a_publication_behind_an_unknown_will_is_given_after_it() {
    unknown(|runtime| {
        let (watcher, mut watching) = qos0_order::client(runtime, b"watcher", 8);
        let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
        subscribe.extend_from_slice(TOPIC);
        subscribe.push(0);
        runtime.packet(watcher, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut watching).0, 0x90);
        // The store has published the Will: it is the value found.
        let (first, _) = served_frame(runtime, &mut watching);
        assert_eq!(first, 0x31);
        let (behind, _behind) = connected(runtime, b"behind");
        publish(runtime, behind, 0x31, b"one");
        publish(runtime, behind, 0x30, b"two");
        until(runtime, |r| r.inflight.is_empty());
        for _ in 0..20 {
            pump(runtime);
        }
        assert!(runtime.deferred_inputs.is_empty(), "it waits at the door");
        watching.set_nonblocking(true).unwrap();
        let early = watching.peek(&mut [0]);
        assert!(early.is_err(), "it passes the Will");
        watching.set_nonblocking(false).unwrap();
        receipt(runtime);
        for payload in [&b"one"[..], b"two"] {
            let (first, body) = served_frame(runtime, &mut watching);
            assert_eq!(first >> 4, 3);
            assert_eq!(&body[3 + TOPIC.len()..], payload);
        }
    });
}
