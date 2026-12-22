//! What each listener holds of the transports it accepted: how many of its
//! connections are open (`max_connections`) and which of its TLS transports
//! are in their handshake (record 0082).
//!
//! Both are kept as the transports come and go: an accept, and the look
//! each turn takes at a quiet TLS listener, would otherwise read every open
//! connection of the broker.

use super::note_end_visited;
use crate::net::{Connection, HandshakeWatch};
use crate::security::ListenerId;

#[derive(Default)]
pub(super) struct ListenerLoad(Vec<Held>);

#[derive(Default)]
struct Held {
    open: usize,
    /// The TLS transports taken and not yet seen out of their handshake,
    /// the retiring ones included.
    handshakes: Vec<HandshakeWatch>,
}

impl ListenerLoad {
    /// `listener` accepted `io`, a connection from now on.
    pub(super) fn opened(&mut self, listener: ListenerId, io: &Connection) {
        self.of(listener).open += 1;
        self.watch(listener, io);
    }

    /// The handshake of `io`, if it is in one, counts against `listener`.
    pub(super) fn watch(&mut self, listener: ListenerId, io: &Connection) {
        if io.is_authenticating() {
            self.of(listener).handshakes.push(io.handshake_watch());
        }
    }

    fn of(&mut self, listener: ListenerId) -> &mut Held {
        let index = listener.index();
        if self.0.len() <= index {
            self.0.resize_with(index + 1, Held::default);
        }
        &mut self.0[index]
    }

    /// A connection of `listener` left the table of connections. Its
    /// transport, retiring, may still be in its handshake.
    pub(super) fn left(&mut self, listener: ListenerId) {
        if let Some(held) = self.0.get_mut(listener.index()) {
            held.open = held.open.saturating_sub(1);
        }
    }

    /// The open connections of `listener`.
    pub(super) fn open(&self, listener: ListenerId) -> usize {
        self.0.get(listener.index()).map_or(0, |held| held.open)
    }

    /// At most as many transports of `listener` as this are in their
    /// handshake: those never seen out of it.
    pub(super) fn watched(&self, listener: ListenerId) -> usize {
        self.0
            .get(listener.index())
            .map_or(0, |held| held.handshakes.len())
    }

    /// The transports of `listener` in their handshake. Those seen out of
    /// it are never read again.
    pub(super) fn handshakes(&mut self, listener: ListenerId) -> usize {
        let Some(held) = self.0.get_mut(listener.index()) else {
            return 0;
        };
        note_end_visited(held.handshakes.len());
        held.handshakes.retain(HandshakeWatch::is_pending);
        held.handshakes.len()
    }
}
