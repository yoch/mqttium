//! `progress-batched-will-overdue-starved` of
//! `models/lifecycle-batch/MLifecycleBatch.tla`: a client with a Will loses
//! its transport while unrelated clients keep connecting, each open
//! admitted beside the one before it, so the lifecycle never empties; no
//! client reconnects for the Will. Once the owed read of the Will
//! inventory is overdue, the drain barrier holds the next open, the
//! lifecycle drains, the read starts and the Will reaches its subscriber
//! within a few rounds, not after the stream of opens.
use super::*;

/// The rounds of overlapping opens given to the Will's publication.
const ROUNDS: usize = 12;
/// The rounds, after the one whose answers leave the Will owed, within
/// which the subscriber receives it: the drain the overdue read raises,
/// the read, the publication's admission, its commit and its delivery,
/// each handed on at the next round's dispatch (6 measured).
const WITHIN: usize = 8;

const TOPIC: &[u8] = b"atelier/sensor/status";

/// Whether `client` has a frame to read now.
fn frame_waits(client: &TcpStream) -> bool {
    client
        .set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    let mut first = [0u8; 1];
    let waits = matches!(client.peek(&mut first), Ok(n) if n > 0);
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    waits
}

/// One pass of the coordinator, the writer's answers taken, nothing
/// dispatched (the effects are held in the box meanwhile).
fn serve(runtime: &mut Runtime<'_>) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.discover_work();
    runtime.drain_inputs().unwrap();
}

/// `serve` until `done`.
#[track_caller]
fn serve_until(runtime: &mut Runtime<'_>, what: &str, done: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done(runtime) {
        assert!(
            Instant::now() < deadline,
            "{what}: {}; box {:?}",
            runtime.rest_report(),
            runtime
                .owner
                .outbox()
                .pending()
                .map(|p| format!("{:?}", p.effect())
                    .chars()
                    .take(90)
                    .collect::<String>())
                .collect::<Vec<_>>()
        );
        serve(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// Hands on what the box holds, the transports served meanwhile so that
/// a frame at its head finds room, no answer of the writer taken; the box
/// is held again after.
fn hand_on_the_box(runtime: &mut Runtime<'_>) {
    runtime.hold_effects = false;
    for _ in 0..200 {
        runtime.connections().unwrap();
        runtime.dispatch().unwrap();
        if runtime.owner.outbox_is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    runtime.hold_effects = true;
}

/// A new client's CONNECT, its open left unplanned once its Will check
/// is answered.
fn connect_unplanned(runtime: &mut Runtime<'_>, n: usize) -> (ConnectionGeneration, TcpStream) {
    runtime.hold_lifecycle_plan = true;
    let (generation, client) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 0,
                ..connect_packet(format!("overlap-{n}").as_bytes())
            },
        )
        .unwrap();
    serve_until(runtime, "the Will check never answered", |r| {
        !r.will_connects.contains_key(&generation)
    });
    (generation, client)
}

/// Runs the rounds. Every effect is held in the box but at one dispatch
/// per round. In each round a new client connects, the box is dispatched
/// (the flights the previous round admitted go to the writer), the new
/// client's open is planned before any answer is taken, so that it joins
/// those flights, and then they are answered. The Will holder's
/// transport is lost in round 1, its end beside the first open. The round
/// in which the Will became owed, and the one in which the subscriber holds
/// the Will's PUBLISH, if any.
fn overlapping_opens(runtime: &mut Runtime<'_>) -> (usize, Option<usize>) {
    // S subscribes to the Will's topic, QoS 1.
    let (subscriber, mut receiver) = peer(runtime);
    runtime
        .connect(
            subscriber,
            codec::Connect {
                keep_alive: 0,
                ..connect_packet(b"overdue-will-watcher")
            },
        )
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut receiver).0, 0x20);
    let mut subscribe = vec![0, 1, 0, 0, TOPIC.len() as u8];
    subscribe.extend_from_slice(TOPIC);
    subscribe.push(1);
    runtime.packet(subscriber, 0x82, subscribe).unwrap();
    assert_eq!(served_frame(runtime, &mut receiver).0, 0x90);
    // W connects with a Will; nothing owed once its open is answered.
    let (holder, holder_client) = peer(runtime);
    runtime
        .connect(
            holder,
            codec::Connect {
                keep_alive: 0,
                ..will_connect(b"overdue-will", SessionExpiry::After(600))
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && !r.owner.will_discovery_owed()
    });
    let mut clients = vec![holder_client];
    // The first open, planned into the held box.
    runtime.hold_effects = true;
    let (_, client) = connect_unplanned(runtime, 0);
    clients.push(client);
    runtime.hold_lifecycle_plan = false;
    runtime.drain_inputs().unwrap();
    assert_eq!(runtime.owner.lifecycle_count(), 1);
    let mut owed_from = None;
    for round in 1..=ROUNDS {
        let (_, client) = connect_unplanned(runtime, round);
        clients.push(client);
        // The previous round's flights go to the writer; their answers
        // are not taken before the new open is planned.
        hand_on_the_box(runtime);
        let dispatched = runtime.owner.lifecycle_count();
        runtime.hold_lifecycle_plan = false;
        runtime.drain_inputs().unwrap();
        if round == 1 {
            // W's transport is lost: its end joins the live flights.
            runtime.close(holder, "test_lost").unwrap();
            runtime.drain_inputs().unwrap();
        }
        let boxed = runtime.owner.lifecycle_count() - dispatched;
        serve_until(runtime, "the dispatched flights were never answered", |r| {
            r.owner.lifecycle_count() <= boxed
        });
        // The CONNACKs sent so far are read.
        for client in &mut clients[1..] {
            while frame_waits(client) {
                assert_eq!(read_frame(client).0, 0x20);
            }
        }
        if owed_from.is_none() && runtime.owner.will_discovery_owed() {
            // From the end's answer the Will is owed: the read is made due
            // at once, as once the discovery's throttle has passed.
            owed_from = Some(round);
            runtime.last_will_scan = Instant::now().checked_sub(Duration::from_secs(1)).unwrap();
        }
        if frame_waits(&receiver) {
            let (first, body) = read_frame(&mut receiver);
            assert_eq!(first >> 4, 3, "not a PUBLISH");
            assert_eq!(&body[2..2 + TOPIC.len()], TOPIC);
            runtime.hold_effects = false;
            return (
                owed_from.expect("published before it was owed"),
                Some(round),
            );
        }
    }
    runtime.hold_effects = false;
    (owed_from.expect("the Will was never owed"), None)
}

#[test]
fn an_overdue_will_read_drains_a_lifecycle_kept_live_by_unrelated_opens() {
    with_runtime(128, |runtime, _| {
        let (owed, round) = overlapping_opens(runtime);
        assert!(
            round.is_some_and(|round| round <= owed + WITHIN),
            "the Will, owed from round {owed}, was not published within {WITHIN} more rounds of overlapping opens: {round:?}"
        );
        println!("the Will, owed from round {owed}, reached its subscriber in round {round:?}");
    });
}

/// The plant: an owed read never judged overdue (the code before the
/// repair). The lifecycle never empties, and the Will waits for every
/// round.
#[test]
fn an_owed_will_read_never_overdue_waits_for_the_stream_of_opens() {
    WILL_OVERDUE_NEVER.with(|never| never.set(true));
    with_runtime(128, |runtime, _| {
        assert_eq!(overlapping_opens(runtime).1, None);
    });
    WILL_OVERDUE_NEVER.with(|never| never.set(false));
}
