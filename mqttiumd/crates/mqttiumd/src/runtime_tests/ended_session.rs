//! A session its connection explicitly ended is not resumed by a successor
//! whose CONNECT arrives while that end waits for an unrelated lifecycle
//! command: the end enters the lifecycle order before the successor's open.
use super::*;

fn round(runtime: &mut Runtime<'_>) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.due_deadlines_at(Instant::now()).unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// Serves the runtime for `within`, or until `done` holds for the frames
/// each client read; returns those frames.
fn serve(
    runtime: &mut Runtime<'_>,
    clients: &mut [&mut TcpStream],
    within: Duration,
    done: impl Fn(&[Vec<(u8, Vec<u8>)>]) -> bool,
) -> Vec<Vec<(u8, Vec<u8>)>> {
    let mut frames = vec![Vec::new(); clients.len()];
    let deadline = Instant::now() + within;
    while !done(&frames) && Instant::now() < deadline {
        round(runtime);
        for (client, seen) in clients.iter_mut().zip(frames.iter_mut()) {
            seen.extend(super::page_admission::received(client));
        }
        thread::sleep(Duration::from_millis(1));
    }
    frames
}

fn connack(frames: &[(u8, Vec<u8>)]) -> Option<Vec<u8>> {
    frames
        .iter()
        .find(|(kind, _)| *kind == 0x20)
        .map(|(_, body)| body.clone())
}

/// A, a persistent session with a subscription to `t` and no Will. The
/// effects are then held in the owner's box, and C, an unrelated Client
/// Identifier, opens a new persistent session (a batch-safe open): its
/// answer is held. A sends DISCONNECT with Session Expiry Interval 0: its
/// end waits for C's open, while its transport's close is applied. B then
/// requests A's Client Identifier with Clean Start false. Once the box is
/// released, B gets Session Present 0, and a publication of C to `t`
/// does not reach B: A's session and its subscription were ended, not
/// resumed.
#[test]
fn a_successor_does_not_resume_a_session_its_predecessor_ended() {
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = peer(runtime);
        runtime.connect(a, connect_packet(b"ended-a")).unwrap();
        let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
            connack(&frames[0]).is_some()
        });
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0])
        );
        runtime
            .packet(a, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        let frames = serve(runtime, &mut [&mut a_client], PATIENCE, |frames| {
            frames[0].iter().any(|(kind, _)| *kind == 0x90)
        });
        assert!(
            frames[0].iter().any(|(kind, _)| *kind == 0x90),
            "A's SUBACK: {frames:?}"
        );

        runtime.hold_effects = true;
        let (c, mut c_client) = peer(runtime);
        runtime.connect(c, connect_packet(b"ended-c")).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime
            .session_requests
            .values()
            .any(|request| request.connection == c && request.operation.is_some())
        {
            assert!(
                Instant::now() < deadline,
                "C's open was never submitted; {}",
                runtime.rest_report()
            );
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        runtime
            .packet(a, 0xe0, vec![0, 5, 0x11, 0, 0, 0, 0])
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers.contains_key(&a) {
            assert!(Instant::now() < deadline, "A's transport never closed");
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..20 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        let (b, mut b_client) = peer(runtime);
        runtime.connect(b, connect_packet(b"ended-a")).unwrap();
        for _ in 0..50 {
            round(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        runtime.hold_effects = false;

        let frames = serve(
            runtime,
            &mut [&mut b_client, &mut c_client],
            PATIENCE,
            |frames| connack(&frames[0]).is_some() && connack(&frames[1]).is_some(),
        );
        assert_eq!(
            connack(&frames[1]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "C's CONNACK: {frames:?}; {}",
            runtime.rest_report()
        );
        assert_eq!(
            connack(&frames[0]).map(|body| body[..2].to_vec()),
            Some(vec![0, 0]),
            "B resumed the session A ended: {frames:?}; {}",
            runtime.rest_report()
        );
        runtime.packet(c, 0x30, vec![0, 1, b't', 0, b'x']).unwrap();
        let frames = serve(
            runtime,
            &mut [&mut b_client],
            Duration::from_millis(300),
            |frames| frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
        );
        assert!(
            !frames[0].iter().any(|(kind, _)| *kind & 0xf0 == 0x30),
            "B received a publication through A's ended subscription: {frames:?}"
        );
        assert!(runtime.peers.contains_key(&b), "B closed");
    });
}
