//! How many connections a run serves, and what bounds them.
use crate::runtime::Limits;

/// What an idle connection takes of the memory, that of the kernel included:
/// 5.4 KiB were measured, on the average of 2,000.
const PLAIN_BYTES: u64 = 6 * 1024;
/// The same with TLS: 12.9 KiB were measured, and the certificates that a
/// client sends come on top.
const TLS_BYTES: u64 = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConnectionLimit {
    pub(crate) connections: usize,
    /// What bounds them, as the start says it.
    pub(crate) bound: &'static str,
}

impl ConnectionLimit {
    /// The connections of `limits`, no more than the open files leave room
    /// for (`files`). Where the configuration gives no number, an eighth of
    /// the `memory` bounds them too: it never lowers one that is written,
    /// since what a connection takes is an estimate. One number is for all the
    /// listeners, so with `tls` on one of them each connection counts as such.
    pub(crate) fn of(limits: &Limits, files: usize, memory: Option<u64>, tls: bool) -> Self {
        let connections = limits.connections;
        let bound = if limits.written && connections < limits.capacities().sessions() {
            "written"
        } else {
            "global_max_clients"
        };
        let mut limit = Self { connections, bound };
        limit.at_most(files, "open files");
        if let Some(memory) = memory.filter(|_| !limits.written) {
            let each = if tls { TLS_BYTES } else { PLAIN_BYTES };
            let held = usize::try_from(memory / 8 / each).unwrap_or(usize::MAX);
            limit.at_most(held.max(1), "memory");
        }
        limit
    }

    fn at_most(&mut self, connections: usize, bound: &'static str) {
        if connections < self.connections {
            *self = Self { connections, bound };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capacities::Capacities;
    use crate::settings::Applied;

    #[test]
    fn the_connections_are_those_the_run_has_room_for() {
        const GIB: u64 = 1 << 30;
        let sessions = |sessions| Applied {
            capacities: Capacities {
                sessions,
                ..Capacities::DEFAULT
            },
            ..Applied::DEFAULT
        };
        let mut unset = Limits::new(100_000).with_settings(sessions(100_000));
        unset.written = false;
        let plain = usize::try_from(GIB / 8 / PLAIN_BYTES).unwrap();
        let tls = usize::try_from(GIB / 8 / TLS_BYTES).unwrap();
        for (files, memory, with_tls, connections, bound) in [
            (100_000, None, false, 100_000, "global_max_clients"),
            (100_000, Some(64 * GIB), true, 100_000, "global_max_clients"),
            (100_000, Some(GIB), false, plain, "memory"),
            (100_000, Some(GIB), true, tls, "memory"),
            (900, Some(GIB), true, 900, "open files"),
            (100_000, Some(0), true, 1, "memory"),
        ] {
            assert_eq!(
                ConnectionLimit::of(&unset, files, memory, with_tls),
                ConnectionLimit { connections, bound }
            );
        }
        // A number that is written gives way to the open files alone.
        let written = Limits::new(50_000).with_settings(sessions(100_000));
        for (files, connections, bound) in [(50_000, 50_000, "written"), (900, 900, "open files")] {
            assert_eq!(
                ConnectionLimit::of(&written, files, Some(GIB), true),
                ConnectionLimit { connections, bound }
            );
        }
    }
}
