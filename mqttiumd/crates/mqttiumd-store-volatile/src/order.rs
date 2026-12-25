//! The order of the publications and of the live deliveries.
//!
//! The tables find a row by its identity and hold it in no order, while the
//! purge of a policy reconcile and the message expiry sweep page through
//! every row in the order of identities. The sets below keep that order, so
//! a page reads its own rows and not the whole state. They hold no identity:
//! a publication is one bit of its scope, a delivery one bit of its
//! publication.
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ops::Bound;

use mqttiumd_contract::ids::{
    DeliveryId, LogicalOwnerId, PublicationId, PublicationSeq, RunEpoch, StoreIncarnation,
};

use crate::VolatileStore;

/// A set of numbers in order, 64 to a word. The highest word is in place:
/// identities are issued in ascending order, so that is where most numbers
/// arrive.
#[derive(Clone, Debug, Default)]
pub(crate) struct NumberSet {
    /// The highest word used, above every word of `lower`.
    word: u64,
    bits: u64,
    /// The other words in use, none of them zero.
    lower: BTreeMap<u64, u64>,
}

impl NumberSet {
    #[inline]
    pub(crate) fn insert(&mut self, number: u64) {
        let (word, bit) = (number / 64, 1 << (number % 64));
        if word == self.word {
            self.bits |= bit;
        } else if word > self.word {
            let left = (self.word, self.bits);
            (self.word, self.bits) = (word, bit);
            if left.1 != 0 {
                self.lower.insert(left.0, left.1);
            }
        } else {
            *self.lower.entry(word).or_default() |= bit;
        }
    }

    #[inline]
    pub(crate) fn remove(&mut self, number: u64) {
        let (word, bit) = (number / 64, 1 << (number % 64));
        if word == self.word {
            self.bits &= !bit;
        } else if let Entry::Occupied(mut bits) = self.lower.entry(word) {
            *bits.get_mut() &= !bit;
            if *bits.get() == 0 {
                bits.remove();
            }
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.bits == 0 && self.lower.is_empty()
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        let lower: u32 = self.lower.values().map(|bits| bits.count_ones()).sum();
        (self.bits.count_ones() + lower) as usize
    }

    /// The numbers from `first` on, ascending.
    fn from(&self, first: u64) -> impl Iterator<Item = u64> + '_ {
        self.lower
            .range(first / 64..)
            .map(|(&word, &bits)| (word, bits))
            .chain((self.word >= first / 64).then_some((self.word, self.bits)))
            .flat_map(move |(word, mut bits)| {
                if word == first / 64 {
                    bits &= u64::MAX << (first % 64);
                }
                numbers(word, bits)
            })
    }
}

/// The indexes of the live deliveries of a publication: a word for the first
/// 64, and a set for those of a message to more targets.
#[derive(Clone, Debug, Default)]
pub(crate) struct Deliveries {
    first: u64,
    further: Option<Box<NumberSet>>,
}

impl FromIterator<u32> for Deliveries {
    #[inline]
    fn from_iter<I: IntoIterator<Item = u32>>(indexes: I) -> Self {
        let mut deliveries = Self::default();
        indexes
            .into_iter()
            .for_each(|index| deliveries.insert(index));
        deliveries
    }
}

impl Deliveries {
    #[inline]
    pub(crate) fn insert(&mut self, index: u32) {
        if index < 64 {
            self.first |= 1 << index;
        } else {
            let further = self.further.get_or_insert_default();
            further.insert(u64::from(index));
        }
    }

    #[inline]
    pub(crate) fn remove(&mut self, index: u32) {
        if index < 64 {
            self.first &= !(1 << index);
        } else if let Some(further) = &mut self.further {
            further.remove(u64::from(index));
            if further.is_empty() {
                self.further = None;
            }
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.first == 0 && self.further.is_none()
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        let further = self.further.as_deref().map_or(0, NumberSet::len);
        self.first.count_ones() as usize + further
    }

    /// The indexes from `first` on, ascending.
    fn from(&self, first: u64) -> impl Iterator<Item = u64> + '_ {
        let further = self.further.iter().flat_map(move |set| set.from(first));
        (first < 64)
            .then(|| numbers(0, self.first & (u64::MAX << first)))
            .into_iter()
            .flatten()
            .chain(further)
    }
}

/// The numbers of a word, ascending.
fn numbers(word: u64, mut bits: u64) -> impl Iterator<Item = u64> {
    std::iter::from_fn(move || {
        #[cfg(test)]
        STEPS.with(|steps| steps.set(steps.get() + 1));
        let bit = (bits != 0).then(|| bits.trailing_zeros())?;
        bits &= bits - 1;
        Some(word * 64 + u64::from(bit))
    })
}

#[cfg(test)]
thread_local! {
    /// The numbers and the ends of words the walks of this thread met.
    pub(crate) static STEPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// What comes before its sequence in the order of a publication's identity.
type Scope = (StoreIncarnation, RunEpoch, LogicalOwnerId);

fn scope(id: PublicationId) -> Scope {
    (id.incarnation(), id.epoch(), id.owner())
}

/// The publications of the general tables, in the order of their identities.
#[derive(Debug, Default)]
pub(crate) struct PublicationOrder {
    /// A scope stays once used, empty or not: there is one per epoch and
    /// owner, and the current one empties at each quiet moment.
    scopes: BTreeMap<Scope, NumberSet>,
}

impl PublicationOrder {
    #[inline]
    pub(crate) fn insert(&mut self, id: PublicationId) {
        self.scopes
            .entry(scope(id))
            .or_default()
            .insert(id.sequence().get());
    }

    #[inline]
    pub(crate) fn remove(&mut self, id: PublicationId) {
        if let Some(numbers) = self.scopes.get_mut(&scope(id)) {
            numbers.remove(id.sequence().get());
        }
    }

    /// The publications from `first` on (itself included), or all of them.
    pub(crate) fn from(
        &self,
        first: Option<PublicationId>,
    ) -> impl Iterator<Item = PublicationId> + '_ {
        let start = first.map_or(Bound::Unbounded, |first| Bound::Included(scope(first)));
        self.scopes
            .range((start, Bound::Unbounded))
            .flat_map(move |(&within, numbers)| {
                let from = first
                    .filter(|first| scope(*first) == within)
                    .map_or(0, |first| first.sequence().get());
                let (incarnation, epoch, owner) = within;
                numbers.from(from).map(move |number| {
                    PublicationId::new(incarnation, epoch, owner, PublicationSeq::new(number))
                })
            })
    }
}

impl VolatileStore {
    /// The live deliveries of the general tables after `after`, in the order
    /// of their identities.
    pub(crate) fn deliveries_after(
        &self,
        after: Option<DeliveryId>,
    ) -> impl Iterator<Item = DeliveryId> + '_ {
        self.publication_order
            .from(after.map(|after| after.publication))
            .flat_map(move |publication| {
                let first = after
                    .filter(|after| after.publication == publication)
                    .map_or(0, |after| u64::from(after.index) + 1);
                self.deliveries_of(publication, first)
            })
    }

    /// The live deliveries of `publication` in the general tables whose index
    /// is `first` or more, in order.
    pub(crate) fn deliveries_of(
        &self,
        publication: PublicationId,
        first: u64,
    ) -> impl Iterator<Item = DeliveryId> + '_ {
        self.live_deliveries(&publication)
            .into_iter()
            .flat_map(move |indexes| indexes.from(first))
            .map(move |index| DeliveryId {
                publication,
                index: u32::try_from(index).expect("the index of a delivery"),
            })
    }
}

#[cfg(test)]
mod tests;
