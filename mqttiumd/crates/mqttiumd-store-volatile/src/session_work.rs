//! The deliveries that a session waits for, in the order it is served.

use std::collections::VecDeque;

use mqttiumd_contract::ids::{DeliveryId, Revision};
use mqttiumd_contract::pubsub::WorkCursor;
use mqttiumd_contract::scoped_map::ScopedKey;

/// The pending deliveries of a session, in the order it is served
/// (`WorkCursor`).
///
/// Live traffic, whose deliveries commit one after the other, stays in
/// `Small` with O(1) push-back and pop-front, and no allocation once warm. A
/// session with more than `FEW` has them in `Large`, by half the bytes.
#[derive(Clone, Debug)]
pub(crate) enum SessionObligations {
    Small(VecDeque<WorkCursor>),
    Large(Runs),
}

impl Default for SessionObligations {
    #[inline]
    fn default() -> Self {
        Self::Small(VecDeque::new())
    }
}

impl SessionObligations {
    const FEW: usize = 32;

    #[inline]
    pub(crate) fn insert(&mut self, place: WorkCursor) {
        match self {
            Self::Small(q) => {
                if q.back().is_none_or(|b| *b < place) {
                    q.push_back(place);
                } else {
                    let pos = q.partition_point(|x| *x < place);
                    if q.get(pos) == Some(&place) {
                        return;
                    }
                    q.insert(pos, place);
                }
                if q.len() > Self::FEW {
                    let mut runs = Runs::default();
                    for place in q.drain(..) {
                        runs.insert(place);
                    }
                    *self = Self::Large(runs);
                }
            }
            Self::Large(runs) => runs.insert(place),
        }
    }

    #[inline]
    pub(crate) fn remove(&mut self, place: &WorkCursor) -> bool {
        match self {
            Self::Small(q) => {
                if q.front() == Some(place) {
                    q.pop_front();
                    return true;
                }
                if q.back() == Some(place) {
                    q.pop_back();
                    return true;
                }
                let pos = q.partition_point(|x| x < place);
                if q.get(pos) == Some(place) {
                    q.remove(pos);
                    true
                } else {
                    false
                }
            }
            Self::Large(runs) => runs.remove(place),
        }
    }

    pub(crate) fn deliveries(&self) -> Vec<DeliveryId> {
        self.iter_after(None).map(|place| place.delivery).collect()
    }

    pub(crate) fn iter_after(&self, after: Option<WorkCursor>) -> SessionObligationIter<'_> {
        match self {
            Self::Small(q) => {
                let start = after.map_or(0, |prev| q.partition_point(|x| *x <= prev));
                SessionObligationIter::Small(q, start)
            }
            Self::Large(runs) => {
                let (run, start) = after.map_or((0, 0), |prev| runs.first_after(&prev));
                SessionObligationIter::Large(runs, run, start)
            }
        }
    }
}

pub(crate) enum SessionObligationIter<'a> {
    Small(&'a VecDeque<WorkCursor>, usize),
    /// The run and the place in it that come next.
    Large(&'a Runs, usize, usize),
}

impl Iterator for SessionObligationIter<'_> {
    type Item = WorkCursor;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        #[cfg(test)]
        crate::order::STEPS.with(|steps| steps.set(steps.get() + 1));
        match self {
            Self::Small(q, next) => {
                let item = q.get(*next).copied()?;
                *next += 1;
                Some(item)
            }
            Self::Large(runs, run, next) => {
                let item = runs.0.get(*run)?.get(*next)?;
                *next += 1;
                if *next == runs.0[*run].places.len() {
                    (*run, *next) = (*run + 1, 0);
                }
                Some(item)
            }
        }
    }
}

type Scope = <DeliveryId as ScopedKey>::Scope;

/// A place, its scope apart.
#[derive(Clone, Copy, Debug)]
struct Place {
    order_rev: Revision,
    delivery: <DeliveryId as ScopedKey>::Local,
}

/// Places that follow each other, of publications of one scope.
#[derive(Clone, Debug)]
struct Run {
    scope: Scope,
    places: VecDeque<Place>,
}

impl Run {
    fn of(place: WorkCursor) -> Self {
        let mut run = Self {
            scope: place.delivery.scope(),
            places: VecDeque::new(),
        };
        run.places.push_back(Self::local(place));
        run
    }

    fn local(place: WorkCursor) -> Place {
        Place {
            order_rev: place.order_rev,
            delivery: place.delivery.local(),
        }
    }

    fn whole(&self, place: Place) -> WorkCursor {
        WorkCursor {
            order_rev: place.order_rev,
            delivery: DeliveryId::from_parts(self.scope, place.delivery),
        }
    }

    #[inline]
    fn get(&self, at: usize) -> Option<WorkCursor> {
        self.places.get(at).map(|place| self.whole(*place))
    }

    #[inline]
    fn last(&self) -> Option<WorkCursor> {
        self.places.back().map(|place| self.whole(*place))
    }

    /// How many of its places come before `place`.
    fn before(&self, place: &WorkCursor) -> usize {
        self.places.partition_point(|x| self.whole(*x) < *place)
    }

    /// Gives back the room that is several times what it holds.
    fn leave_room(&mut self) {
        let held = self.places.len();
        if held * 4 <= self.places.capacity() {
            self.places.shrink_to(held * 2);
        }
    }

    /// Whether `place`, which comes after its last one, can join it.
    fn takes(&self, place: &WorkCursor) -> bool {
        self.places.len() < Runs::FULL && self.scope == place.delivery.scope()
    }
}

/// Runs that follow each other. None is empty, unless it is the only one.
#[derive(Clone, Debug, Default)]
pub(crate) struct Runs(VecDeque<Run>);

impl Runs {
    /// The most places in a run.
    const FULL: usize = 128;

    #[inline]
    fn insert(&mut self, place: WorkCursor) {
        let Some(last) = self.0.back_mut() else {
            self.0.push_back(Run::of(place));
            return;
        };
        if last.places.is_empty() {
            last.scope = place.delivery.scope();
        }
        if last.last().is_some_and(|last| place <= last) {
            self.insert_among(place);
        } else if last.takes(&place) {
            last.places.push_back(Run::local(place));
        } else {
            self.0.push_back(Run::of(place));
        }
    }

    /// `place` does not come after every other.
    #[cold]
    fn insert_among(&mut self, place: WorkCursor) {
        let (at, before) = self.find(&place);
        let run = &mut self.0[at];
        if run.get(before) == Some(place) {
            return;
        }
        if run.scope == place.delivery.scope() {
            if run.places.len() < Self::FULL {
                run.places.insert(before, Run::local(place));
            } else {
                self.split(at, Self::FULL / 2);
                self.insert_among(place);
            }
        } else if before > 0 {
            self.split(at, before);
            self.0.insert(at + 1, Run::of(place));
        } else if at > 0 && self.0[at - 1].takes(&place) {
            self.0[at - 1].places.push_back(Run::local(place));
        } else {
            self.0.insert(at, Run::of(place));
        }
    }

    /// The run `at` keeps its first places, the next one has the others.
    fn split(&mut self, at: usize, first: usize) {
        let run = &mut self.0[at];
        let (scope, places) = (run.scope, run.places.split_off(first));
        run.leave_room();
        self.0.insert(at + 1, Run { scope, places });
    }

    #[inline]
    fn remove(&mut self, place: &WorkCursor) -> bool {
        let first = self.0.front().and_then(|run| run.get(0));
        let (at, before) = if first == Some(*place) {
            (0, 0)
        } else {
            self.find(place)
        };
        let alone = self.0.len() == 1;
        let Some(run) = self.0.get_mut(at) else {
            return false;
        };
        if run.get(before) != Some(*place) {
            return false;
        }
        run.places.remove(before);
        if alone {
            // Kept, for the places that come next.
        } else if run.places.is_empty() {
            self.0.remove(at);
        } else {
            run.leave_room();
        }
        true
    }

    /// The first run that ends at `place` or after it, and how many of its
    /// places come before.
    fn find(&self, place: &WorkCursor) -> (usize, usize) {
        let ends_before = |run: &Run| run.last().is_none_or(|last| last < *place);
        let at = self.0.partition_point(ends_before);
        (at, self.0.get(at).map_or(0, |run| run.before(place)))
    }

    /// The run and the place in it of the first one after `prev`.
    fn first_after(&self, prev: &WorkCursor) -> (usize, usize) {
        let (at, before) = self.find(prev);
        match self.0.get(at) {
            Some(run) if run.get(before) == Some(*prev) => {
                if before + 1 == run.places.len() {
                    (at + 1, 0)
                } else {
                    (at, before + 1)
                }
            }
            _ => (at, before),
        }
    }
}

#[cfg(test)]
mod tests;
