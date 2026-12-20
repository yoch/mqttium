//! The transports closed whose threads have not ended yet, each with the
//! listener that accepted it: a retiring transport still in its TLS
//! handshake counts against that listener's handshake budget alone
//! (`Runtime::handshakes`, record 0082).

use crate::net::Connection;
use crate::security::ListenerId;

#[derive(Default)]
pub(super) struct Retiring(Vec<(Option<ListenerId>, Connection)>);

impl Retiring {
    /// `io`, closed, accepted by `listener`.
    pub(super) fn retire(&mut self, listener: ListenerId, io: Connection) {
        self.0.push((Some(listener), io));
    }

    /// A transport a test made, of no listener: it counts against none.
    #[cfg(test)]
    pub(super) fn push(&mut self, io: Connection) {
        self.0.push((None, io));
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Connection> {
        self.0.iter().map(|(_, io)| io)
    }

    /// The retiring transports of `listener` still in their handshake.
    pub(super) fn handshakes(&self, listener: ListenerId) -> usize {
        self.0
            .iter()
            .filter(|(of, io)| *of == Some(listener) && io.is_authenticating())
            .count()
    }

    /// Joins and drops the transports whose threads ended; `false` at the
    /// first whose thread panicked, the rest left for a later pass.
    pub(super) fn reap(&mut self) -> bool {
        for n in (0..self.0.len()).rev() {
            if self.0[n].1.is_finished() {
                if !self.0[n].1.join_finished() {
                    return false;
                }
                self.0.swap_remove(n);
            }
        }
        true
    }
}

impl IntoIterator for Retiring {
    type Item = Connection;
    type IntoIter = std::iter::Map<
        std::vec::IntoIter<(Option<ListenerId>, Connection)>,
        fn((Option<ListenerId>, Connection)) -> Connection,
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter().map(|(_, io)| io)
    }
}

#[cfg(test)]
impl<'a> IntoIterator for &'a Retiring {
    type Item = &'a Connection;
    type IntoIter = std::iter::Map<
        std::slice::Iter<'a, (Option<ListenerId>, Connection)>,
        fn(&'a (Option<ListenerId>, Connection)) -> &'a Connection,
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter().map(|(_, io)| io)
    }
}
