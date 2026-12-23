//! A persistent subscriber with a Receive Maximum of 1 resumes; the store
//! kept m0 (QoS 1, Message Expiry Interval 1 s) and m1 (QoS 1) for it, and
//! one page loads both. m0's claim is submitted and waits in the store's
//! lane; the session clock passes m0's interval and the message-expiry
//! sweep, served first, removes the copy; the store then refuses the
//! claim. m0's slot of the window is free and m1 is sendable:
//! m1 reaches the subscriber on the connection it resumed on, with no
//! other packet, reconnect or scan (MQTT-4.5.0-1, ADR 0033). Nothing
//! periodic rescans a session. Each case runs without delivery shards and
//! with two, on an injected session clock.
#![cfg(feature = "test-hooks")]
use super::*;
use crate::session_time::testing::FakeClock;

const DOMAIN: [u8; 32] = [0x5e; 32];
const START: u64 = 1_000_000_000_000;

fn reading(tick: u64) -> SessionClockReading {
    SessionClockReading {
        domain: DOMAIN,
        tick,
        civil: 0,
    }
}

/// The runs of a layout until the store refuses a claim of m0: with
/// threads, a claim can join a turn of the store before the sweep.
const ATTEMPTS: usize = 6;

/// Runs `test` without delivery shards and with two, each with its own
/// session clock and control directory, again on a fresh runtime while it
/// says the store refused no claim of m0 (the shape was not reached).
fn each_layout(test: impl Fn(&str, &mut Runtime<'_>, &Path, &Path, &FakeClock) -> bool + Sync) {
    std::thread::scope(|cases| {
        for shards in [0usize, 2] {
            let test = &test;
            cases.spawn(move || {
                let case = if shards == 0 { "K=0" } else { "K=2" };
                let reached = (0..ATTEMPTS).any(|_| {
                    let controls = Directory::new();
                    let clock = Arc::new(FakeClock::new(reading(START)));
                    let writer = match NonZeroUsize::new(shards) {
                        None => TestWriter::Single(clock.clone()),
                        Some(count) => TestWriter::ShardedClock(count, clock.clone()),
                    };
                    let hooks = Hooks {
                        directory: Some(controls.0.clone()),
                        pause: vec![],
                    };
                    let mut reached = false;
                    with_runtime_layout(128, writer, hooks, |runtime, directory| {
                        reached = test(case, runtime, directory, &controls.0, &clock);
                    });
                    reached
                });
                assert!(
                    reached,
                    "{case}: in {ATTEMPTS} runs the store never refused a claim of m0"
                );
            });
        }
    });
}

/// A client connected with no Keep Alive and a session that outlives its
/// connections, with this Receive Maximum.
fn persistent(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    receive_maximum: u16,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        receive_maximum,
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    (generation, client)
}

/// The CONNACK `client` reads, the runtime served meanwhile.
fn connack(runtime: &mut Runtime<'_>, client: &mut TcpStream, case: &str) {
    assert_eq!(served_frame(runtime, client).0, 0x20, "{case}: CONNACK");
}

fn journal(directory: &Path) -> String {
    super::journal_file_text(directory.join("events.jsonl"))
}

fn work_reads(directory: &Path) -> usize {
    journal(directory)
        .lines()
        .filter(|line| line.contains("\"work_read\""))
        .count()
}

/// The claims the store refused.
fn refused_claims(directory: &Path) -> usize {
    journal(directory)
        .lines()
        .filter(|line| {
            line.contains("\"store_result\"")
                && line.contains("\"Claim\"")
                && line.contains("\"RejectedCertain\"")
        })
        .count()
}

/// Subscribes `subscribers` to `t` at QoS 1 and closes their connections,
/// then a publisher sends m0 (QoS 1, Message Expiry Interval 1 s, payload
/// `A`) and m1 (QoS 1, payload `B`), each acknowledged. The publisher,
/// still connected.
fn stored_for_offline(
    runtime: &mut Runtime<'_>,
    case: &str,
    subscribers: &[&[u8]],
) -> (ConnectionGeneration, TcpStream) {
    for client_id in subscribers {
        let (generation, mut client) = persistent(runtime, client_id, 1);
        connack(runtime, &mut client, case);
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(served_frame(runtime, &mut client).0, 0x90, "{case}: SUBACK");
        let session = runtime.peers[&generation].session.unwrap();
        drop(client);
        until(runtime, |r| r.owner.connection_of(session).is_none());
    }
    let (publisher, mut publishing) = persistent(runtime, b"expiry-publisher", 8);
    connack(runtime, &mut publishing, case);
    let m0 = vec![0, 1, b't', 0, 1, 5, 0x02, 0, 0, 0, 1, b'A'];
    let m1 = vec![0, 1, b't', 0, 2, 0, b'B'];
    for body in [m0, m1] {
        runtime.packet(publisher, 0x32, body).unwrap();
        assert_eq!(
            served_frame(runtime, &mut publishing).0,
            0x40,
            "{case}: PUBACK"
        );
    }
    (publisher, publishing)
}

/// Resumes `subscribers` with a Receive Maximum of 1 while the writer is
/// held before each of its turns, each let go once as the writer reaches
/// it. Once one read of their work is left, before a held turn is let go,
/// one unrelated QoS 1 publication of `publisher` is submitted: it forms
/// the writer's next turn, so the turn that follows the last read holds
/// only such a publication, and m0's claims, submitted once the pages are
/// applied, wait behind it in the store's lane. The turn after a
/// publication's own is let go without one: a turn formed with the
/// coordinator's lane empty takes what the shards submitted, a read
/// included. The runtime is served meanwhile. The session clock then
/// passes m0's interval and a message-expiry sweep is requested: the
/// store serves it before the claims, which it refuses. The resumed
/// connections, in order.
#[allow(clippy::too_many_arguments)]
fn resumed_while_m0_claim_waits(
    runtime: &mut Runtime<'_>,
    case: &str,
    controls: &Path,
    directory: &Path,
    clock: &FakeClock,
    publisher: ConnectionGeneration,
    subscribers: &[&[u8]],
) -> Vec<TcpStream> {
    /// The writer's turns a resume may take before its reads are served.
    const TURNS: u8 = 64;
    std::fs::write(controls.join("journal-work-reads"), []).unwrap();
    let reads_before = work_reads(directory);
    std::fs::write(controls.join("hold-ordinary"), []).unwrap();
    let mut clients = Vec::new();
    for client_id in subscribers {
        let (_, client) = persistent(runtime, client_id, 1);
        clients.push(client);
    }
    let deadline = Instant::now() + PATIENCE;
    let mut released = 0u8;
    let mut published = 0u8;
    // The held turn is the one a publication formed.
    let mut publication_turn = false;
    loop {
        assert!(Instant::now() < deadline, "{case}: the reads never came");
        let held =
            controls.join("held-ordinary").exists() && !controls.join("release-ordinary").exists();
        if held {
            let reads = work_reads(directory) - reads_before;
            if reads >= subscribers.len() {
                break;
            }
            assert!(
                released < TURNS,
                "{case}: {TURNS} turns let go before the reads"
            );
            released += 1;
            let publish = reads + 1 == subscribers.len() && !publication_turn;
            if publish {
                published += 1;
                runtime
                    .packet(
                        publisher,
                        0x32,
                        vec![0, 1, b'x', 0, 10 + published, 0, b'x'],
                    )
                    .unwrap();
                runtime.dispatch().unwrap();
            }
            publication_turn = publish;
            std::fs::write(controls.join("release-ordinary"), []).unwrap();
        }
        pump(runtime);
        runtime.wake.wait(Duration::from_millis(1));
    }
    // The pages are applied and m0's claims submitted, behind the held turn.
    let settle = Instant::now() + Duration::from_millis(200);
    while Instant::now() < settle {
        pump(runtime);
        runtime.wake.wait(Duration::from_millis(1));
    }
    clock.set(reading(START + 2_000_000_000));
    runtime.expire_messages().unwrap();
    std::fs::remove_file(controls.join("hold-ordinary")).unwrap();
    std::fs::write(controls.join("release-ordinary"), []).unwrap();
    for client in &mut clients {
        connack(runtime, client, case);
    }
    clients
}

/// The PUBLISH payloads `client` reads while whole turns run, until `done`
/// holds of them, the connection ends, or `within` has passed; each
/// PUBLISH acknowledged.
fn publishes_turning(
    runtime: &mut Runtime<'_>,
    client: &mut TcpStream,
    within: Duration,
    done: impl Fn(&[u8]) -> bool,
) -> Vec<u8> {
    let deadline = Instant::now() + within;
    let mut read = Vec::new();
    let mut first = [0u8; 1];
    while !done(&read) && Instant::now() < deadline {
        runtime.turn_at(Instant::now()).unwrap();
        if let Some(stranded) = runtime.stranded_work() {
            panic!("{stranded}");
        }
        client
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        match client.peek(&mut first) {
            Ok(0) => break,
            Ok(_) => {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                let (kind, body) = read_frame(client);
                if kind & 0xf0 == 0x30 {
                    let at = 2 + usize::from(body[1]);
                    client
                        .write_all(&[0x40, 2, body[at], body[at + 1]])
                        .unwrap();
                    read.push(*body.last().unwrap());
                }
            }
            Err(_) => {}
        }
    }
    read
}

/// The shape above, one subscriber: m1 follows on its connection.
#[test]
fn an_expired_claim_frees_the_window_for_the_next_loaded_row() {
    each_layout(|case, runtime, directory, controls, clock| {
        let subscribers: [&[u8]; 1] = [b"expiry-subscriber"];
        let (publisher, _publishing) = stored_for_offline(runtime, case, &subscribers);
        let mut clients = resumed_while_m0_claim_waits(
            runtime,
            case,
            controls,
            directory,
            clock,
            publisher,
            &subscribers,
        );
        let read = publishes_turning(runtime, &mut clients[0], Duration::from_secs(3), |read| {
            read.contains(&b'B')
        });
        if refused_claims(directory) == 0 {
            // m0's claim was served before the sweep: m0 went out alive.
            assert!(read.ends_with(b"B"), "{case}: m1 stayed stranded: {read:?}");
            return false;
        }
        assert!(
            !read.contains(&b'A'),
            "{case}: an expired message was sent: {read:?}"
        );
        assert_eq!(
            read,
            [b'B'],
            "{case}: m1 stayed stranded on a connected session with an empty window"
        );
        true
    });
}

/// The shape above for two subscribers at once, each with its own m0
/// claim refused: both receive m1, including when one step frees both
/// windows.
#[test]
fn expired_claims_of_two_sessions_free_both_windows() {
    each_layout(|case, runtime, directory, controls, clock| {
        let subscribers: [&[u8]; 2] = [b"expiry-subscriber-1", b"expiry-subscriber-2"];
        let (publisher, _publishing) = stored_for_offline(runtime, case, &subscribers);
        let mut clients = resumed_while_m0_claim_waits(
            runtime,
            case,
            controls,
            directory,
            clock,
            publisher,
            &subscribers,
        );
        let mut reads = Vec::new();
        for client in &mut clients {
            reads.push(publishes_turning(
                runtime,
                client,
                Duration::from_secs(3),
                |read| read.contains(&b'B'),
            ));
        }
        for (index, read) in reads.iter().enumerate() {
            // m0 may have been sent before it expired, when its claim
            // was committed first.
            assert!(
                read.ends_with(b"B"),
                "{case}: subscriber {index}: m1 stayed stranded: {reads:?}"
            );
        }
        // A claim may join a turn of the store before the sweep and be
        // sent while m0 lives: m1 follows either way.
        refused_claims(directory) >= 1
    });
}
