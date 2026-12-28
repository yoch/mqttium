//! A part of a map, which one map owns or two share.

use core::mem;

use super::Arc;

/// A part of a map. The map owns it until [`Part::share`] gives a second map
/// the same part. Whichever of the two then changes it first copies it, or
/// takes it back where the other has dropped its share: what one reads never
/// changes by the other.
#[derive(Clone, Debug)]
pub enum Part<T> {
    Own(T),
    /// With the way to copy it, so that a map asks nothing of its entries
    /// before it shares them, and whether it changed since [`Part::settle`].
    Shared(Arc<T>, fn(&T) -> T, bool),
}

impl<T: Default> Part<T> {
    /// The same part, for a second map. Nothing in it is copied.
    pub fn share(&mut self) -> Self
    where
        T: Clone,
    {
        let (shared, changed) = match mem::replace(self, Self::Own(T::default())) {
            Self::Own(part) => (Arc::new(part), true),
            Self::Shared(part, _, changed) => (part, changed),
        };
        *self = Self::Shared(Arc::clone(&shared), T::clone, changed);
        Self::Shared(shared, T::clone, changed)
    }

    /// What changed so far is known: only what changes from now on is
    /// [`changed`](Self::changed). For a part that was just shared.
    pub fn settle(&mut self) {
        if let Self::Shared(_, _, changed) = self {
            *changed = false;
        }
    }

    /// Whether a row of it may have changed since the last
    /// [`settle`](Self::settle).
    #[inline]
    #[must_use]
    pub fn changed(&self) -> bool {
        match self {
            Self::Own(_) => true,
            Self::Shared(_, _, changed) => *changed,
        }
    }

    #[inline]
    pub fn is_shared(&self) -> bool {
        matches!(self, Self::Shared(..))
    }

    #[inline]
    pub fn read(&self) -> &T {
        match self {
            Self::Own(part) => part,
            Self::Shared(part, ..) => part,
        }
    }

    /// The part, to change it: its own from now on.
    #[inline]
    pub fn write(&mut self) -> &mut T {
        if self.is_shared() {
            self.take_back();
        }
        match self {
            Self::Own(part) => part,
            Self::Shared(..) => unreachable!("taken back above"),
        }
    }

    #[cold]
    #[inline(never)]
    fn take_back(&mut self) {
        let part = mem::replace(self, Self::Own(T::default()));
        *self = Self::Own(part.into_inner());
    }

    /// The part itself, or a copy of it where another map has a share. If
    /// that map lets it go during the copy, the part copied is freed here.
    pub fn into_inner(self) -> T {
        match self {
            Self::Own(part) => part,
            Self::Shared(part, copy, _) => Arc::try_unwrap(part).unwrap_or_else(|part| copy(&part)),
        }
    }
}
