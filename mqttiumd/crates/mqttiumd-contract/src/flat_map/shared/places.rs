//! A row of places, whose rows a second one can read while it changes.

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use super::part::Part;
use super::{View, Walk};

/// The places of a part. Every part but the last has them all.
const PLACES: usize = 64;

/// Places numbered from 0, each with a row or none. New ones go at the end;
/// those at the front go once they are empty, and the others then count from
/// there.
#[derive(Debug)]
pub struct SharedPlaces<V> {
    pub(super) parts: VecDeque<Part<Vec<Option<V>>>>,
    /// The places gone from the first part.
    gone: usize,
    len: usize,
    /// An empty part, for the next one.
    spare: Vec<Option<V>>,
}

impl<V> Default for SharedPlaces<V> {
    fn default() -> Self {
        Self {
            parts: VecDeque::new(),
            gone: 0,
            len: 0,
            spare: Vec::new(),
        }
    }
}

impl<V> SharedPlaces<V> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The places, with a row or not.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn at(&self, place: usize) -> (usize, usize) {
        let place = self.gone + place;
        (place / PLACES, place % PLACES)
    }

    #[inline]
    #[must_use]
    pub fn get(&self, place: usize) -> Option<&V> {
        let (part, at) = self.at(place);
        self.parts.get(part)?.read().get(at)?.as_ref()
    }

    #[inline]
    pub fn get_mut(&mut self, place: usize) -> Option<&mut V> {
        self.get(place)?;
        let (part, at) = self.at(place);
        self.parts[part].write()[at].as_mut()
    }

    /// `row` in `place`, which is one of the places. The row it had.
    ///
    /// # Panics
    ///
    /// When it is not one of them.
    #[inline]
    pub fn put(&mut self, place: usize, row: V) -> Option<V> {
        let (part, at) = self.at(place);
        self.parts[part].write()[at].replace(row)
    }

    /// The row of `place`, which is empty from now on.
    #[inline]
    pub fn take(&mut self, place: usize) -> Option<V> {
        self.get(place)?;
        let (part, at) = self.at(place);
        self.parts[part].write()[at].take()
    }

    /// The row of `place` is dropped where it is.
    #[inline]
    pub fn clear(&mut self, place: usize) {
        if self.get(place).is_some() {
            let (part, at) = self.at(place);
            self.parts[part].write()[at] = None;
        }
    }

    /// One more place at the end.
    #[inline]
    pub fn push(&mut self, row: Option<V>) {
        let place = self.gone + self.len;
        if place.is_multiple_of(PLACES) {
            let mut part = core::mem::take(&mut self.spare);
            part.reserve_exact(PLACES);
            self.parts.push_back(Part::Own(part));
        }
        self.parts[place / PLACES].write().push(row);
        self.len += 1;
    }

    /// The empty places at the front go. How many there were.
    #[inline]
    pub fn trim(&mut self) -> usize {
        let before = self.len;
        while let Some(part) = self.parts.front() {
            let places = &part.read()[self.gone..];
            if let Some(first) = places.iter().position(Option::is_some) {
                self.gone += first;
                self.len -= first;
                break;
            }
            self.len -= places.len();
            self.gone = 0;
            if let Some(Part::Own(mut part)) = self.parts.pop_front() {
                part.clear();
                self.spare = part;
            }
        }
        before - self.len
    }

    /// Each row with its place.
    pub fn iter(&self) -> impl Iterator<Item = (usize, &V)> + '_ {
        self.iter_of(Walk::All)
    }

    /// The rows of the parts that `walk` visits, each with its place.
    pub fn iter_of(&self, walk: Walk) -> impl Iterator<Item = (usize, &V)> + '_ {
        let parts = (0usize..).step_by(PLACES).zip(&self.parts);
        parts
            .filter(move |(_, part)| walk.visits(part))
            .flat_map(|(first, part)| (first..).zip(part.read()))
            // An empty place is one that is gone too.
            .filter_map(|(at, row)| Some((at.checked_sub(self.gone)?, row.as_ref()?)))
    }

    /// What changed so far is known ([`Walk::Changed`]). To call once shared.
    pub fn settle(&mut self) {
        self.parts.iter_mut().for_each(Part::settle);
    }

    /// The same rows, to read only. This one copies a part when it first
    /// changes it, or takes it back where the view is gone by then.
    pub fn share(&mut self) -> View<Self>
    where
        V: Clone,
    {
        View(Self {
            parts: self.parts.iter_mut().map(Part::share).collect(),
            gone: self.gone,
            len: self.len,
            spare: Vec::new(),
        })
    }
}
