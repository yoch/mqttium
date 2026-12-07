//! Contending CONNECTs of one Client Identifier: they are ordered by the
//! arrival of their CONNECTs, not by the order in which their sockets were
//! accepted. A CONNECT waits for every earlier CONNECT of its Client
//! Identifier whose open is outstanding, and takes over the connection
//! that open made only once that connection is closed and settled.
use super::business_room::round;
use super::release_close::connack;
use super::*;

/// Whether `connection`'s Will barrier was sent (or its pending connect
/// is gone, its open begun).
fn barrier_sent(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> bool {
    runtime
        .will_connects
        .get(&connection)
        .is_none_or(|pending| pending.awaiting)
}

/// Whether `connection`'s session request is outstanding.
fn requesting(runtime: &Runtime<'_>, connection: ConnectionGeneration) -> bool {
    runtime
        .session_requests
        .values()
        .any(|request| request.connection == connection)
}

/// Sockets A then B; B's CONNECT arrives first, its open is submitted and
/// held (every effect stays in the owner's box). A's CONNECT, for the same
/// Client Identifier, arrives then: A's socket is older, its CONNECT
/// later. A waits for B: its barrier is not sent while B's open is
/// outstanding, so two opens of one session are never in flight. Once the
/// box is released, B opens and A takes it over: B reads its CONNACK then
/// DISCONNECT 0x8E, A opens only once B is gone, and A stays connected.
#[test]
fn a_later_connect_on_an_older_socket_waits_for_the_outstanding_open() {
    with_runtime(128, |runtime, _| {
        let (a, mut a_client) = peer(runtime);
        let (b, mut b_client) = peer(runtime);
        assert!(a < b, "the sockets were accepted A then B");
        runtime.hold_effects = true;
        runtime.connect(b, connect_packet(b"reversed")).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !runtime
            .session_requests
            .values()
            .any(|request| request.connection == b && request.operation.is_some())
        {
            assert!(
                Instant::now() < deadline,
                "B's open was never submitted; {}",
                runtime.rest_report()
            );
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        runtime.connect(a, connect_packet(b"reversed")).unwrap();
        for _ in 0..50 {
            assert!(
                !(barrier_sent(runtime, a) && requesting(runtime, b)),
                "A's barrier was sent while B's earlier open was outstanding; {}",
                runtime.rest_report()
            );
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        runtime.hold_effects = false;
        let mut frames = [Vec::new(), Vec::new()];
        let deadline = Instant::now() + Duration::from_secs(5);
        while connack(&frames[0]).is_none() && Instant::now() < deadline {
            assert!(
                !(barrier_sent(runtime, a) && requesting(runtime, b)),
                "A's barrier was sent while B's earlier open was outstanding; {}",
                runtime.rest_report()
            );
            round(runtime, Instant::now());
            let new = super::page_admission::received(&mut a_client);
            if connack(&new).is_some() {
                assert!(
                    !runtime.peers.contains_key(&b),
                    "A opened while B was open: {frames:?}"
                );
            }
            frames[0].extend(new);
            frames[1].extend(super::page_admission::received(&mut b_client));
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..20 {
            round(runtime, Instant::now());
            frames[0].extend(super::page_admission::received(&mut a_client));
            frames[1].extend(super::page_admission::received(&mut b_client));
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            connack(&frames[1]).is_some(),
            "B, the earlier CONNECT, never opened: {frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            frames[1]
                .iter()
                .any(|(kind, body)| *kind == 0xe0 && body.first() == Some(&0x8e)),
            "B was not taken over by A, the later CONNECT: {frames:?}"
        );
        assert!(
            connack(&frames[0]).is_some(),
            "A never opened: {frames:?}; {}",
            runtime.rest_report()
        );
        assert!(
            runtime.peers.get(&a).is_some_and(|peer| peer.connected),
            "A, the later CONNECT, was not left connected: {frames:?}"
        );
    });
}
