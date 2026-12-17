//! The rules of an empty ClientID that read only the CONNECT and its
//! listener's settings are judged before its password check is queued: a
//! CONNECT those rules refuse causes no check at all, whatever its
//! credentials. A CONNECT whose empty ClientID the listener serves is
//! checked first, and is refused on its credentials with nothing assigned.
use super::reconcile_schedules::{ALICE, configure, write_config_of};
use super::*;

/// A CONNECT body (no fixed header) at protocol `level`, user `alice` and
/// `password`, Keep Alive 60 s.
fn connect_body(level: u8, client: &[u8], clean: bool, password: &[u8]) -> Vec<u8> {
    let mut body = vec![
        0,
        4,
        b'M',
        b'Q',
        b'T',
        b'T',
        level,
        0xc0 | u8::from(clean) << 1,
        0,
        60,
    ];
    if level == 5 {
        body.push(0);
    }
    for field in [client, b"alice", password] {
        body.extend_from_slice(&u16::try_from(field.len()).unwrap().to_be_bytes());
        body.extend_from_slice(field);
    }
    body
}

/// The longest a CONNECT of these tests may wait for its answer. The run
/// answers one within its CONNECT deadline and one hash (a check that cannot
/// start in time is answered busy at the deadline), and the test turns it
/// every millisecond: an answer this late is a defect, reported with where
/// its time went, not waited for until the harness's patience runs out.
const SLOW_ANSWER: Duration = Duration::from_secs(10);

/// Turns of the run until `client` has bytes to read, then its next packet.
/// Fails at `SLOW_ANSWER` with the phase that held the answer: the verdict
/// not yet taken (with the pool's counts), a turn that blocked, or the
/// verdict taken and its answer not on the socket.
fn answer(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    client: &mut TcpStream,
) -> (u8, Vec<u8>) {
    let start = Instant::now();
    let mut taken = None;
    let mut longest_turn = Duration::ZERO;
    let mut turns = 0_u64;
    client.set_nonblocking(true).unwrap();
    loop {
        match client.peek(&mut [0u8; 1]) {
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("the client's socket failed: {error}"),
        }
        let elapsed = start.elapsed();
        if elapsed >= SLOW_ANSWER {
            let (hashed, dropped) = runtime.auth.pool_counts();
            panic!(
                "no answer after {elapsed:?} ({turns} turns, the longest {longest_turn:?}): \
                 verdict taken after {taken:?}, still waiting {}, checks hashed {hashed}, \
                 dropped {dropped}, connection known {}",
                runtime.auth.is_waiting(generation),
                runtime.peers.contains_key(&generation),
            );
        }
        let before = Instant::now();
        runtime.turn_at(before).unwrap();
        longest_turn = longest_turn.max(before.elapsed());
        turns += 1;
        if taken.is_none() && !runtime.auth.is_waiting(generation) {
            taken = Some(start.elapsed());
        }
        thread::sleep(Duration::from_millis(1));
    }
    client.set_nonblocking(false).unwrap();
    read_frame(client)
}

/// The CONNACK of `body` read through the CONNECT path of the run (its
/// admission included), and the password checks computed or dropped since
/// the start.
fn ask(runtime: &mut Runtime<'_>, body: Vec<u8>) -> ((u8, Vec<u8>), ConnectionGeneration, u64) {
    let (generation, mut client) = peer(runtime);
    runtime.packet(generation, 0x10, body).unwrap();
    let answer = answer(runtime, generation, &mut client);
    let (hashed, dropped) = runtime.auth.pool_counts();
    (answer, generation, hashed + dropped)
}

#[test]
fn an_empty_client_id_its_rules_refuse_causes_no_password_check() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        // MQTT 3.1.1, CleanSession 0, on a listener that serves empty
        // ClientIDs: return code 2, whatever the password.
        runtime.listeners[0].scope.allow_zero_length_clientid = Some(true);
        for password in [&b"wrong"[..], b"alice-pw"] {
            let ((kind, body), _, checks) = ask(runtime, connect_body(4, b"", false, password));
            assert_eq!((kind, body), (0x20, vec![0, 2]), "3.1.1");
            assert_eq!(
                checks, 0,
                "a password check for a CONNECT its ClientID refuses"
            );
            assert!(!runtime.auth.has_waiting());
        }
        // MQTT 5 under `allow_zero_length_clientid false`: reason 0x85.
        runtime.listeners[0].scope.allow_zero_length_clientid = Some(false);
        for password in [&b"wrong"[..], b"alice-pw"] {
            let ((kind, body), _, checks) = ask(runtime, connect_body(5, b"", true, password));
            assert_eq!((kind, body.get(..2)), (0x20, Some(&[0, 0x85][..])), "5");
            assert_eq!(
                checks, 0,
                "a password check for a CONNECT its ClientID refuses"
            );
            assert!(!runtime.auth.has_waiting());
        }
        // The guards: an empty ClientID the listener serves, and an
        // ordinary one, are checked; failing credentials are refused on
        // them, and nothing is assigned or requested before.
        runtime.listeners[0].scope.allow_zero_length_clientid = Some(true);
        let cases: [(u8, &[u8], bool, &[u8]); 3] = [
            (5, b"", true, &[0, 0x87]),
            (4, b"", true, &[0, 5]),
            (4, b"ordinary", false, &[0, 5]),
        ];
        for (n, (level, client, clean, refused)) in cases.into_iter().enumerate() {
            let ((kind, body), generation, checks) =
                ask(runtime, connect_body(level, client, clean, b"wrong"));
            assert_eq!(
                (kind, body.get(..2)),
                (0x20, Some(refused)),
                "{level} {client:?}"
            );
            assert_eq!(checks, n as u64 + 1, "the credentials were not checked");
            assert!(
                !body.get(3..).unwrap_or_default().contains(&0x12),
                "an identifier was told to a client not admitted: {body:02x?}"
            );
            assert!(
                runtime.peers.get(&generation).is_none_or(|peer| peer
                    .cold
                    .as_deref()
                    .is_none_or(|cold| cold.assigned_client_id.is_none())),
                "an identifier was assigned to a client not admitted"
            );
            assert!(runtime.session_requests.is_empty());
        }
    });
}
