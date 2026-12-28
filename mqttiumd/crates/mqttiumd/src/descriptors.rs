//! The file descriptors of a run: what it holds beside its connections,
//! and the limit the process gives it.
//!
//! A service commonly starts with a soft limit of 1,024 descriptors, fewer
//! than the default `max_connections`. The start raises the soft limit to
//! the hard limit before it opens anything. Where that is not enough, the
//! run serves the connections there is room for: the
//! descriptors reserved here stay out of the clients' reach, so that the
//! store, the journal, a reload and the stop still open their files with
//! every connection taken.
use nix::fcntl::{FcntlArg, fcntl};
use nix::sys::resource::{Resource, getrlimit, rlim_t, setrlimit};
use nix::unistd::close;

/// Held at once by a run beside its threads, sockets and connections:
/// - the standard input, output and error (3);
/// - the journal's file and its next segment, the syslog socket (3);
/// - the store (9): its lease and its directory; the SQLite database and
///   its two sidecars, or the log's segment and the next one; a
///   checkpoint or snapshot image, its SQLite journal, and a file or
///   directory opened to sync it, or the database, its journal and the
///   directory for what a checkpoint of the log changes in it;
/// - the timer of the boot-time clock (1), a file read at a reload (1), the
///   `pid_file` or the connection that ends an accept, at the stop (1).
///
/// The rest is for what the process inherited.
const BASE: usize = 32;
/// Each poll of the sockets: its `epoll` instance and its `eventfd`.
const PER_POLL: usize = 2;
/// Each listening socket: itself, the connection its acceptor waits for,
/// the four its lane holds, and one being taken or refused.
const PER_LISTENER: usize = 7;

/// The descriptors reserved from the connections of a run with `polls`
/// polls and `listeners` listening sockets.
const fn reserved(polls: usize, listeners: usize) -> usize {
    BASE + PER_POLL * polls + PER_LISTENER * listeners
}

/// The connections `limit` descriptors leave room for beside `reserved`,
/// at most `connections` and at least one: too low a limit never refuses
/// the start.
fn room(limit: rlim_t, reserved: usize, connections: usize) -> usize {
    usize::try_from(limit)
        .unwrap_or(usize::MAX)
        .saturating_sub(reserved)
        .clamp(1, connections.max(1))
}

/// Raises the process's soft limit to its hard limit: the limit in force,
/// none known where the system does not tell it.
pub(crate) fn raise() -> rlim_t {
    let Ok((soft, hard)) = getrlimit(Resource::RLIMIT_NOFILE) else {
        return rlim_t::MAX;
    };
    if soft < hard && setrlimit(Resource::RLIMIT_NOFILE, hard, hard).is_ok() {
        hard
    } else {
        soft
    }
}

/// Gives the kernel's table of this process's descriptors, before its
/// threads exist, the size a run may need: `connections` and the reserve of
/// `polls` polls and `listeners` listeners, within `limit`.
///
/// The table doubles as descriptors are opened, and never shrinks. Once the
/// process has threads, the one whose descriptor makes it double waits until
/// no processor can still read the old table, 10 to 25 milliseconds: the
/// acceptor, while the clients come. One descriptor opened at the highest
/// number and closed at once leaves the table at its size. Nothing depends on
/// it: where it cannot be opened, the table grows as it did.
pub(crate) fn size_table(limit: rlim_t, connections: usize, polls: usize, listeners: usize) {
    // A listener without an address has two sockets.
    let needed = connections.saturating_add(reserved(polls, 2 * listeners));
    let highest = usize::try_from(limit)
        .unwrap_or(usize::MAX)
        .min(needed)
        .saturating_sub(1);
    let Ok(highest) = i32::try_from(highest) else {
        return;
    };
    if let Ok(opened) = fcntl(std::io::stderr(), FcntlArg::F_DUPFD_CLOEXEC(highest)) {
        let _ = close(opened);
    }
}

/// The connections of the `connections` configured that `limit` leaves room
/// for with `polls` polls and `listeners` listening sockets, and why they
/// are fewer when they are.
pub(crate) fn fit(
    limit: rlim_t,
    connections: usize,
    polls: usize,
    listeners: usize,
) -> (usize, Option<String>) {
    let reserved = reserved(polls, listeners);
    let needed = connections.saturating_add(reserved);
    let room = room(limit, reserved, connections);
    let warning = (room < connections).then(|| {
        format!(
            "the limit of {limit} open files leaves room for {room} connections of the {connections} configured (max_connections or global_max_connections): at most {room} are served; {connections} need a hard limit of {needed} (systemd: LimitNOFILE={needed})"
        )
    });
    (room, warning)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_room_is_what_the_limit_leaves_beside_the_reserve() {
        // One listener on the single-owner poll.
        assert_eq!(reserved(1, 1), 41);
        assert_eq!(room(1_024, 41, 4_096), 983);
        assert_eq!(room(4_136, 41, 4_096), 4_095);
        assert_eq!(room(4_137, 41, 4_096), 4_096);
        assert_eq!(room(rlim_t::MAX, 41, 4_096), 4_096);
        // Too low a limit still leaves one connection.
        assert_eq!(room(41, 41, 4_096), 1);
        assert_eq!(room(3, 41, 16), 1);
    }
}
