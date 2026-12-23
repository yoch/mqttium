//! The transports closed whose threads have not ended yet.

use crate::net::Connection;

#[derive(Default)]
pub(super) struct Retiring(Vec<Connection>);

impl Retiring {
    /// `io`, closed.
    pub(super) fn push(&mut self, io: Connection) {
        self.0.push(io);
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Connection> {
        self.0.iter()
    }

    /// Joins and drops the transports whose threads ended; `false` at the
    /// first whose thread panicked, the rest left for a later pass.
    pub(super) fn reap(&mut self) -> bool {
        for n in (0..self.0.len()).rev() {
            if self.0[n].is_finished() {
                if !self.0[n].join_finished() {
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
    type IntoIter = std::vec::IntoIter<Connection>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

#[cfg(test)]
impl<'a> IntoIterator for &'a Retiring {
    type Item = &'a Connection;
    type IntoIter = std::slice::Iter<'a, Connection>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}
