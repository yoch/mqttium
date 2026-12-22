//! The CONNECTs that wait for a place in the password check pool, and whose
//! turn it is.
//!
//! One queue per source address, in the order of the takes; the addresses
//! that have one take turns. A queue is never empty here: its address leaves
//! the rotation with its last CONNECT. The coordinator owns it; the CONNECTs
//! themselves stay in `AuthState::waiting`.

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;

use mqttiumd_contract::ids::ConnectionGeneration;

use super::pool::MAX_DEPTH;

/// The fewest CONNECTs that may wait, whatever the pool's depth.
const MIN_WAITING: usize = 128;
/// The fewest CONNECTs one address may have waiting.
const MIN_WAITING_PER_SOURCE: usize = 64;

/// How many CONNECTs may wait for a place in the pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Bounds {
    /// Of every address together.
    pub total: usize,
    /// Of one address: at most half of `total`, so that one address alone
    /// never keeps the others out.
    pub per_source: usize,
}

impl Bounds {
    /// The bounds for a pool of `depth` places where one address may hold
    /// `per_source`.
    #[must_use]
    pub fn of(depth: usize, per_source: u8) -> Self {
        let total = depth.saturating_mul(2).clamp(MIN_WAITING, MAX_DEPTH);
        Self {
            total,
            per_source: (4 * usize::from(per_source))
                .max(MIN_WAITING_PER_SOURCE)
                .min(total / 2),
        }
    }
}

/// The waiting CONNECTs, by source address (`None`: a transport that has
/// none, one queue for all of them).
#[derive(Debug, Default)]
pub struct Room {
    queues: HashMap<Option<IpAddr>, VecDeque<ConnectionGeneration>>,
    /// The addresses that have a queue, the one whose turn it is first.
    rotation: VecDeque<Option<IpAddr>>,
    total: usize,
}

impl Room {
    /// Whether nothing waits.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// The CONNECTs that wait.
    #[must_use]
    pub fn total(&self) -> usize {
        self.total
    }

    /// The CONNECTs of `source` that wait.
    #[must_use]
    pub fn held(&self, source: Option<IpAddr>) -> usize {
        self.queues.get(&source).map_or(0, VecDeque::len)
    }

    /// The addresses that have a CONNECT waiting.
    #[must_use]
    pub fn sources(&self) -> usize {
        self.rotation.len()
    }

    /// `connection` waits behind the others of `source`; a new address takes
    /// its turn after the others.
    pub fn push(&mut self, source: Option<IpAddr>, connection: ConnectionGeneration) {
        let queue = self.queues.entry(source).or_default();
        if queue.is_empty() {
            self.rotation.push_back(source);
        }
        queue.push_back(connection);
        self.total += 1;
    }

    /// `connection`, which gave its place in the pool up, waits again: before
    /// those of `source` taken after it (`later`), and `source`, when none of
    /// its others waits, has the next turn.
    pub fn put_back(
        &mut self,
        source: Option<IpAddr>,
        connection: ConnectionGeneration,
        later: impl Fn(ConnectionGeneration) -> bool,
    ) {
        let queue = self.queues.entry(source).or_default();
        if queue.is_empty() {
            self.rotation.push_front(source);
        }
        let at = queue
            .iter()
            .position(|other| later(*other))
            .unwrap_or(queue.len());
        queue.insert(at, connection);
        self.total += 1;
    }

    /// The CONNECT whose turn it is: the oldest of the address in turn.
    #[must_use]
    pub fn next(&self) -> Option<ConnectionGeneration> {
        let source = self.rotation.front()?;
        self.queues.get(source)?.front().copied()
    }

    /// The CONNECT whose turn it was leaves; its address, when others of it
    /// wait, takes its next turn after the other addresses.
    pub fn pop(&mut self) {
        let Some(source) = self.rotation.pop_front() else {
            return;
        };
        let Some(queue) = self.queues.get_mut(&source) else {
            return;
        };
        if queue.pop_front().is_some() {
            self.total -= 1;
        }
        if queue.is_empty() {
            self.queues.remove(&source);
        } else {
            self.rotation.push_back(source);
        }
    }

    /// The address in turn lets the others go first.
    pub fn pass(&mut self) {
        if !self.rotation.is_empty() {
            self.rotation.rotate_left(1);
        }
    }

    /// `connection` of `source` waits no more.
    pub fn remove(&mut self, source: Option<IpAddr>, connection: ConnectionGeneration) {
        let Some(queue) = self.queues.get_mut(&source) else {
            return;
        };
        let Some(at) = queue.iter().position(|other| *other == connection) else {
            return;
        };
        queue.remove(at);
        self.total -= 1;
        if queue.is_empty() {
            self.queues.remove(&source);
            self.rotation.retain(|other| *other != source);
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
