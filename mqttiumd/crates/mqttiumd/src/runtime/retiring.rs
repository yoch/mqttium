//! The transports closed whose threads have not ended yet, each with the
//! connection it was: it counts among the broker's until then.

use crate::net::Connection;
use mqttiumd_contract::ids::ConnectionGeneration;

#[derive(Default)]
pub(super) struct Retiring(Vec<(Option<ConnectionGeneration>, Connection)>);

impl Retiring {
    /// `io`, closed, of the connection `generation`.
    pub(super) fn retire(&mut self, generation: ConnectionGeneration, io: Connection) {
        self.0.push((Some(generation), io));
    }

    /// A transport a test made, of no connection.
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

    /// Whether the transport of `generation` has not ended yet.
    pub(super) fn holds(&self, generation: ConnectionGeneration) -> bool {
        self.0.iter().any(|(of, _)| *of == Some(generation))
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
        std::vec::IntoIter<(Option<ConnectionGeneration>, Connection)>,
        fn((Option<ConnectionGeneration>, Connection)) -> Connection,
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter().map(|(_, io)| io)
    }
}

#[cfg(test)]
impl<'a> IntoIterator for &'a Retiring {
    type Item = &'a Connection;
    type IntoIter = std::iter::Map<
        std::slice::Iter<'a, (Option<ConnectionGeneration>, Connection)>,
        fn(&'a (Option<ConnectionGeneration>, Connection)) -> &'a Connection,
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter().map(|(_, io)| io)
    }
}
