//! What Linux knows of a TCP socket: the question that `ss` puts to it, and its
//! answer (`sock_diag(7)`).

use super::unread::Look;
use nix::libc;
use socket2::{Domain, Protocol, Socket, Type};
use std::io::Read;
use std::net::{IpAddr, SocketAddr, TcpStream};
use std::time::Duration;

const NETLINK_SOCK_DIAG: i32 = 4;
const SOCK_DIAG_BY_FAMILY: u16 = 20;
/// The attributes of the answer: a `struct tcp_info`, and the memory of the
/// socket (`SK_MEMINFO_VARS`).
const INFO: u16 = 2;
const MEMORY: u16 = 7;
/// What comes before them: a `struct nlmsghdr`, a `struct inet_diag_msg`.
const HEADERS: usize = 16 + 72;

/// Asks for the socket of `stream`: its answer waits when the question returns.
/// `None`: the system does not know, or does not let the broker ask.
pub(super) fn look(stream: &TcpStream) -> Option<Look> {
    let system = Socket::new(
        Domain::from(libc::AF_NETLINK),
        Type::DGRAM,
        Some(Protocol::from(NETLINK_SOCK_DIAG)),
    )
    .ok()?;
    system.set_nonblocking(true).ok()?;
    let question = question(stream.local_addr().ok()?, stream.peer_addr().ok()?);
    system.send(&question).ok()?;
    let mut answer = [0; 2_048];
    let length = (&system).read(&mut answer).ok()?;
    read(&answer[..length])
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

fn read(answer: &[u8]) -> Option<Look> {
    let two = |bytes: &[u8], at: usize| Some(u16::from_ne_bytes(*bytes.get(at..)?.first_chunk()?));
    let four = |bytes: &[u8], at: usize| Some(u32::from_ne_bytes(*bytes.get(at..)?.first_chunk()?));
    if two(answer, 4)? != SOCK_DIAG_BY_FAMILY {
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
        // Sent again, or asked of a peer that owes nothing.
        unanswered: (*info.get(2)?).max(*info.get(3)?).into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::TcpListener;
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
            thread::sleep(Duration::from_millis(300));
            let before = look(&server).expect("no answer of the system");
            assert!(before.bytes >= Duration::from_millis(280), "{before:?}");
            assert!((3_000..before.most / 2).contains(&before.taken));
            assert_eq!((before.refused, before.unanswered), (0, 0));
            client.set_nonblocking(true).unwrap();
            while client.write(&[0; 65_536]).is_ok() {}
            let after = look(&server).expect("no answer of the system");
            assert!(after.bytes < before.bytes, "{after:?}");
            assert!(after.taken > after.most / 2, "{after:?}");
        }
    }

    /// An answer cut anywhere, or an error in its place, tells nothing.
    #[test]
    fn an_answer_that_is_not_whole_tells_nothing() {
        let mut answer = vec![0; HEADERS];
        answer[4..6].copy_from_slice(&SOCK_DIAG_BY_FAMILY.to_ne_bytes());
        for (kind, length) in [(MEMORY, 36_u16), (INFO, 60)] {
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
        assert_eq!(look.unanswered, 3);
        for length in 0..answer.len() {
            assert_eq!(read(&answer[..length]), None, "{length}");
        }
        answer[4] = 2;
        assert_eq!(read(&answer), None);
    }
}
