//! What the connections have carried, for the topics of the broker.
//!
//! The thread that serves connections adds up in its own scratch what it reads
//! and writes. It stores the sums once a pass, where the coordinator reads
//! them: a message costs no operation that threads share.

use std::sync::atomic::{AtomicU64, Ordering};

/// Sums since the start of the thread, or of all of them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Traffic {
    /// The bytes of MQTT, without those of TLS nor of the frames of WebSocket.
    pub bytes_received: u64,
    pub bytes_sent: u64,
    /// The packets, of every kind. One that a connection had not finished to
    /// write as it ended is not counted.
    pub packets_received: u64,
    pub packets_sent: u64,
    /// The PUBLISH packets sent, and the bytes of their payloads. Those received
    /// are counted where they are decoded: the payload of one begins at a place
    /// that depends on the version.
    pub publishes_sent: u64,
    pub payload_sent: u64,
}

impl Traffic {
    /// A parser that had taken `before` bytes has taken `consumed`: its count
    /// wraps.
    #[inline]
    pub(super) fn read(&mut self, before: usize, consumed: usize) {
        let bytes = consumed.wrapping_sub(before) as u64;
        self.bytes_received = self.bytes_received.wrapping_add(bytes);
    }

    /// A packet of `bytes` was written. `payload`: the length of that of a
    /// PUBLISH.
    #[inline]
    pub(super) fn sent(&mut self, bytes: usize, payload: Option<usize>) {
        self.bytes_sent = self.bytes_sent.wrapping_add(bytes as u64);
        self.packets_sent = self.packets_sent.wrapping_add(1);
        if let Some(payload) = payload {
            self.publishes_sent = self.publishes_sent.wrapping_add(1);
            self.payload_sent = self.payload_sent.wrapping_add(payload as u64);
        }
    }

    fn fields(self) -> [u64; FIELDS] {
        [
            self.bytes_received,
            self.bytes_sent,
            self.packets_received,
            self.packets_sent,
            self.publishes_sent,
            self.payload_sent,
        ]
    }

    fn of(fields: [u64; FIELDS]) -> Self {
        let [
            bytes_received,
            bytes_sent,
            packets_received,
            packets_sent,
            publishes_sent,
            payload_sent,
        ] = fields;
        Self {
            bytes_received,
            bytes_sent,
            packets_received,
            packets_sent,
            publishes_sent,
            payload_sent,
        }
    }

    /// What was carried since the sums were `before`.
    #[must_use]
    pub(crate) fn since(self, before: Self) -> Self {
        let (now, before) = (self.fields(), before.fields());
        Self::of(std::array::from_fn(|at| now[at].wrapping_sub(before[at])))
    }

    #[must_use]
    pub(crate) fn plus(self, other: Self) -> Self {
        let (one, other) = (self.fields(), other.fields());
        Self::of(std::array::from_fn(|at| one[at].wrapping_add(other[at])))
    }
}

const FIELDS: usize = 6;

/// The sums of one thread as it last said them. On a line of its own: the
/// thread writes it at each pass.
#[derive(Default)]
#[repr(align(64))]
pub(super) struct Said([AtomicU64; FIELDS]);

impl Said {
    /// Called by the thread the sums are of, and by no other.
    #[inline]
    pub(super) fn say(&self, traffic: Traffic) {
        for (said, field) in self.0.iter().zip(traffic.fields()) {
            said.store(field, Ordering::Relaxed);
        }
    }

    pub(super) fn read(&self) -> Traffic {
        Traffic::of(std::array::from_fn(|at| self.0[at].load(Ordering::Relaxed)))
    }
}
