//! What Linux knows of a TCP socket: the question that `ss` puts to it, and its
//! answer (`sock_diag(7)`).

use super::unread::{Look, Unanswered};
use nix::libc;
use socket2::{Domain, Protocol, Socket, Type};
use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const NETLINK_SOCK_DIAG: i32 = 4;
const SOCK_DIAG_BY_FAMILY: u16 = 20;
/// The attributes of the answer: a `struct tcp_info`, and the memory of the
/// socket (`SK_MEMINFO_VARS`).
const INFO: u16 = 2;
const MEMORY: u16 = 7;
/// What comes before them: a `struct nlmsghdr`, a `struct inet_diag_msg`.
const HEADERS: usize = 16 + 72;
/// The place of the state of the socket there, and `TCP_ESTABLISHED`.
const STATE: usize = 16 + 1;
const ESTABLISHED: u8 = 1;

/// The system has no answer (`answers`).
static MUTE: AtomicBool = AtomicBool::new(false);

/// The longest wait of Linux before it asks once more for room (`tcp_rto_max_ms`,
/// since Linux 6.15). The connections have the one of their listener, read at the
/// start.
fn longest_wait() -> Duration {
    static WAIT: OnceLock<Duration> = OnceLock::new();
    *WAIT.get_or_init(|| {
        let set = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_rto_max_ms").ok();
        let set = set.and_then(|value| value.trim().parse().ok());
        set.map_or(Duration::from_secs(120), Duration::from_millis)
    })
}

/// Whether the system answers for `listener`, asked once, at the start. Where it
/// does not, it is asked no more: each question looks for its module again, for
/// milliseconds.
pub(crate) fn answers(listener: &TcpListener) -> bool {
    longest_wait();
    let none = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0));
    let mut answer = [0; 2_048];
    let answers = (listener.local_addr().ok())
        .and_then(|local| ask(&question(local, none), &mut answer))
        .is_some_and(|answer| kind(answer) == Some(SOCK_DIAG_BY_FAMILY));
    MUTE.store(!answers, Ordering::Relaxed);
    answers
}

/// What the system says of the socket of `stream`. `None`: it does not know, does
/// not let the broker ask, or the connection has ended, from one side at least.
pub(super) fn look(stream: &TcpStream) -> Option<Look> {
    if MUTE.load(Ordering::Relaxed) {
        return None;
    }
    let question = question(stream.local_addr().ok()?, stream.peer_addr().ok()?);
    read(ask(&question, &mut [0; 2_048])?)
}

/// The answer waits when the question returns.
fn ask<'a>(question: &[u8], answer: &'a mut [u8]) -> Option<&'a [u8]> {
    let system = Socket::new(
        Domain::from(libc::AF_NETLINK),
        Type::DGRAM,
        Some(Protocol::from(NETLINK_SOCK_DIAG)),
    )
    .ok()?;
    system.set_nonblocking(true).ok()?;
    system.send(question).ok()?;
    let length = (&system).read(answer).ok()?;
    answer.get(..length)
}

/// A `struct nlmsghdr` and a `struct inet_diag_req_v2`.
fn question(local: SocketAddr, peer: SocketAddr) -> Vec<u8> {
    const REQUEST: u16 = 1;
    const ANY: [u8; 4] = [0xff; 4];
    let family = match local.ip().to_canonical() {
        IpAddr::V4(_) => libc::AF_INET,
        IpAddr::V6(_) => libc::AF_INET6,
    };
    let interface = match local {
        SocketAddr::V4(_) => 0,
        SocketAddr::V6(local) => local.scope_id(),
    };
    let mut bytes = Vec::with_capacity(72);
    bytes.extend(72_u32.to_ne_bytes());
    bytes.extend(SOCK_DIAG_BY_FAMILY.to_ne_bytes());
    bytes.extend(REQUEST.to_ne_bytes());
    // No number, nor sender.
    bytes.extend([0; 8]);
    let attributes = 1 << (INFO - 1) | 1 << (MEMORY - 1);
    bytes.extend([family as u8, libc::IPPROTO_TCP as u8, attributes, 0]);
    // In any state.
    bytes.extend(ANY);
    bytes.extend(local.port().to_be_bytes());
    bytes.extend(peer.port().to_be_bytes());
    for address in [local, peer] {
        let mut field = [0; 16];
        match address.ip().to_canonical() {
            IpAddr::V4(ip) => field[..4].copy_from_slice(&ip.octets()),
            IpAddr::V6(ip) => field = ip.octets(),
        }
        bytes.extend(field);
    }
    bytes.extend(interface.to_ne_bytes());
    // Without its cookie.
    bytes.extend([ANY, ANY].concat());
    bytes
}

fn two(bytes: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_ne_bytes(*bytes.get(at..)?.first_chunk()?))
}

fn four(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_ne_bytes(*bytes.get(at..)?.first_chunk()?))
}

/// What the message is: the answer, or an error.
fn kind(answer: &[u8]) -> Option<u16> {
    two(answer, 4)
}

fn read(answer: &[u8]) -> Option<Look> {
    // A client that has ended its input is not silent: what it said last, a
    // DISCONNECT perhaps, may wait.
    if kind(answer)? != SOCK_DIAG_BY_FAMILY || *answer.get(STATE)? != ESTABLISHED {
        return None;
    }
    let (mut info, mut memory) = (None, None);
    let mut rest = answer.get(HEADERS..)?;
    while let (Some(length), Some(kind)) = (two(rest, 0), two(rest, 2)) {
        let value = rest.get(4..usize::from(length))?;
        match kind {
            INFO => info = Some(value),
            MEMORY => memory = Some(value),
            _ => {}
        }
        let next = usize::from(length).next_multiple_of(4);
        rest = rest.get(next..).unwrap_or_default();
    }
    let (info, memory) = (info?, memory?);
    let since = |at| Some(Duration::from_millis(four(info, at)?.into()));
    Some(Look {
        bytes: since(52)?,
        answer: since(56)?,
        taken: four(memory, 0)?,
        most: four(memory, 4)?,
        refused: four(memory, 32)?,
        unanswered: unanswered(info, longest_wait())?,
    })
}

/// Linux asks nothing while some output waits for the peer. It sends that again, or
/// asks for room if the peer has none, each time after twice as long.
fn unanswered(info: &[u8], longest: Duration) -> Option<Unanswered> {
    let [again, asked, doubled] = [2, 3, 4].map(|at| info.get(at).copied().map(u32::from));
    let (again, asked, doubled) = (again?, asked?, doubled?);
    let (unacknowledged, unsent) = (four(info, 24)?, four(info, 144)?);
    if unacknowledged == 0 && unsent == 0 {
        return Some(Unanswered::Questions(asked));
    }
    let wait = Duration::from_micros(four(info, 8)?.into());
    let (times, next) = if unacknowledged != 0 {
        (again + 1, wait)
    } else {
        let next = wait * 2_u32.saturating_pow(doubled);
        (asked, next.min(longest))
    };
    // From the first of these times to the last one: each wait is the double of the
    // one before, so `next` is their sum and the first of them once more.
    let first = next / 2_u32.saturating_pow(times.saturating_sub(1));
    Some(Unanswered::Output(next - first))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::Shutdown;
    use std::thread;

    /// The figures follow what the client does, whatever the addresses: IPv4,
    /// IPv6, and IPv4 on a listener of both.
    #[test]
    fn the_system_tells_when_bytes_came_and_the_memory_that_they_take() {
        for (listens, reaches) in [
            ("127.0.0.1:0", "127.0.0.1"),
            ("[::1]:0", "::1"),
            ("[::]:0", "127.0.0.1"),
        ] {
            let listener = TcpListener::bind(listens).unwrap();
            let port = listener.local_addr().unwrap().port();
            let mut client = TcpStream::connect((reaches, port)).unwrap();
            let (server, _) = listener.accept().unwrap();
            client.write_all(&[0; 3_000]).unwrap();
            let mut ends = TcpStream::connect((reaches, port)).unwrap();
            let (ended, _) = listener.accept().unwrap();
            ends.write_all(&[0; 3_000]).unwrap();
            ends.shutdown(Shutdown::Write).unwrap();
            thread::sleep(Duration::from_millis(300));
            assert_eq!(look(&ended), None, "its end waits behind what it sent");
            let before = look(&server).expect("no answer of the system");
            assert!(before.bytes >= Duration::from_millis(280), "{before:?}");
            assert!((3_000..before.most / 2).contains(&before.taken));
            assert_eq!(before.refused, 0);
            assert_eq!(before.unanswered, Unanswered::Questions(0));
            client.set_nonblocking(true).unwrap();
            while client.write(&[0; 65_536]).is_ok() {}
            let after = look(&server).expect("no answer of the system");
            assert!(after.bytes < before.bytes, "{after:?}");
            assert!(after.taken > after.most / 2, "{after:?}");
            assert!(answers(&listener), "asked for a listener");
        }
    }

    /// An answer cut anywhere, or an error in its place, tells nothing.
    #[test]
    fn an_answer_that_is_not_whole_tells_nothing() {
        let mut answer = vec![0; HEADERS];
        answer[4..6].copy_from_slice(&SOCK_DIAG_BY_FAMILY.to_ne_bytes());
        answer[STATE] = ESTABLISHED;
        for (kind, length) in [(MEMORY, 36_u16), (INFO, 148)] {
            answer.extend((length + 4).to_ne_bytes());
            answer.extend(kind.to_ne_bytes());
            answer.extend((0..length).map(|at| at as u8));
        }
        let word = |at: u8| u32::from_ne_bytes([at, at + 1, at + 2, at + 3]);
        let look = read(&answer).unwrap();
        assert_eq!(look.bytes, Duration::from_millis(word(52).into()));
        assert_eq!(look.answer, Duration::from_millis(word(56).into()));
        assert_eq!((look.taken, look.most), (word(0), word(4)));
        assert_eq!(look.refused, word(32));
        for length in 0..answer.len() {
            assert_eq!(read(&answer[..length]), None, "{length}");
        }
        for (at, other) in [(STATE, 8), (4, 2)] {
            let kept = std::mem::replace(&mut answer[at], other);
            assert_eq!(read(&answer), None, "byte {at}");
            answer[at] = kept;
        }
    }

    /// What Linux counted for clients whose link was cut, and how long a cut must be
    /// to explain it. The first wait is 200 ms.
    #[test]
    fn what_is_sent_again_tells_how_long_nobody_has_answered() {
        let output = |ms| Unanswered::Output(Duration::from_millis(ms));
        for (what, counts, unacknowledged, unsent, wait, expected) in [
            ("asked", [0, 5, 0], 0, 0, 200, Unanswered::Questions(5)),
            ("sent once", [0, 0, 0], 1, 0, 200, output(0)),
            ("sent again", [4, 0, 4], 1, 0, 3_200, output(3_000)),
            // The peer has no room: the wait has grown while it answered.
            ("no room", [0, 0, 3], 0, 117_080, 200, output(0)),
            ("no room, once", [0, 1, 4], 0, 117_080, 200, output(0)),
            ("no room, twice", [0, 2, 5], 0, 117_080, 200, output(3_200)),
            ("the longest wait", [0, 3, 15], 0, 1, 200, output(90_000)),
        ] {
            let mut info = [0; 148];
            info[2..5].copy_from_slice(&counts);
            for (at, value) in [(8, wait * 1_000), (24, unacknowledged), (144, unsent)] {
                info[at..at + 4].copy_from_slice(&u32::to_ne_bytes(value));
            }
            let longest = Duration::from_secs(120);
            assert_eq!(unanswered(&info, longest), Some(expected), "{what}");
        }
    }
}
