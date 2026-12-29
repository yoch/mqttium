//! Subscription Identifiers (MQTT 5.0, 3.8.2.1.2 and 3.3.2.3.8): the one that a
//! SUBSCRIBE gives to its filters, and those that a copy of a message carries.
//!
//! A copy carries the identifier of each subscription of its receiver that
//! matches the topic (MQTT-3.3.4-3, MQTT-3.3.4-4). They are chosen with the
//! receivers and never read again: a later SUBSCRIBE changes none that is in a
//! message.

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::num::NonZeroU32;

use crate::command::{Reader, RecipeError, Sink};
use crate::properties::varint_len;

/// The greatest value of an identifier.
pub const MAX_SUBSCRIPTION_ID: u32 = 268_435_455;

/// The most identifiers of one copy.
pub const MAX_IDS: usize = 128;

/// The most filters of one session that have a wildcard and an identifier and
/// match one topic. The topic itself, as a filter, makes the last one of a copy.
pub const MAX_WILDCARD_IDS: usize = MAX_IDS - 1;

/// The most bytes of the identifiers of one copy ([`SubscriptionIds`]).
pub const MAX_IDS_BYTES: usize = MAX_IDS * (1 + varint_len(MAX_SUBSCRIPTION_ID as usize));

/// The property that says one, in a SUBSCRIBE as in a PUBLISH.
const SUBSCRIPTION_IDENTIFIER: u8 = 0x0b;

/// The identifier of a subscription: from 1 to [`MAX_SUBSCRIPTION_ID`].
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct SubscriptionId(NonZeroU32);

impl SubscriptionId {
    /// None for a value that no identifier has.
    #[must_use]
    pub const fn new(value: u32) -> Option<Self> {
        if value > MAX_SUBSCRIPTION_ID {
            return None;
        }
        match NonZeroU32::new(value) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0.get()
    }

    /// The bytes that it takes in a copy.
    const fn len(self) -> usize {
        1 + varint_len(self.get() as usize)
    }

    /// Writes it as in a packet.
    pub fn encode(self, out: &mut impl Sink) {
        out.push(SUBSCRIPTION_IDENTIFIER);
        let mut left = self.get();
        while left > 0x7f {
            out.push(left as u8 | 0x80);
            left >>= 7;
        }
        out.push(left as u8);
    }

    /// Takes the first one of a block.
    pub fn take(block: &mut &[u8]) -> Option<Self> {
        let mut rest = block.strip_prefix(&[SUBSCRIPTION_IDENTIFIER])?;
        let (mut value, mut shift) = (0, 0);
        loop {
            let (byte, after) = rest.split_first()?;
            rest = after;
            value |= u32::from(byte & 0x7f) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
            if shift == 28 {
                return None;
            }
        }
        let id = Self::new(value)?;
        // It has one form only.
        (id.len() == block.len() - rest.len()).then(|| {
            *block = rest;
            id
        })
    }
}

/// What a recipe or a table says of the identifier of a subscription: 0 without
/// one.
#[must_use]
pub const fn to_number(id: Option<SubscriptionId>) -> u32 {
    match id {
        Some(id) => id.get(),
        None => 0,
    }
}

/// What [`to_number`] gave.
pub fn from_number(number: u32) -> Result<Option<SubscriptionId>, RecipeError> {
    if number == 0 {
        return Ok(None);
    }
    let id = SubscriptionId::new(number);
    id.map(Some).ok_or(NOT_ONE)
}

const NOT_ONE: RecipeError = RecipeError::InvalidField("subscription_identifier");

/// The identifiers of one copy: in ascending order, equal ones repeated, one at
/// least and [`MAX_IDS`] at most. One block, encoded as in the packet.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SubscriptionIds(Arc<[u8]>);

impl SubscriptionIds {
    #[must_use]
    pub fn one(id: SubscriptionId) -> Self {
        Self::of([id].into_iter())
    }

    /// Those of `ids`, which are as the type says.
    fn of(ids: impl Iterator<Item = SubscriptionId>) -> Self {
        let mut block = Vec::new();
        ids.for_each(|id| id.encode(&mut block));
        Self(block.into())
    }

    /// Reads a block, refusing any that is not as the type says.
    pub fn from_block(block: &[u8]) -> Result<Self, RecipeError> {
        let (mut rest, mut last, mut count) = (block, None, 0);
        while !rest.is_empty() {
            let id = SubscriptionId::take(&mut rest).ok_or(NOT_ONE)?;
            count += 1;
            if last > Some(id) || count > MAX_IDS {
                return Err(NOT_ONE);
            }
            last = Some(id);
        }
        if count == 0 {
            return Err(NOT_ONE);
        }
        Ok(Self(block.into()))
    }

    /// The identifiers as in the packet.
    #[must_use]
    pub fn as_block(&self) -> &[u8] {
        &self.0
    }

    pub fn iter(&self) -> impl Iterator<Item = SubscriptionId> {
        let mut rest = self.as_block();
        core::iter::from_fn(move || SubscriptionId::take(&mut rest))
    }
}

/// A copy of a message for a group that chose its receiver (MQTT 5.0, 4.8.2),
/// beside the one that a session gets for its own subscriptions: it has the
/// identifier of its subscription to the group, if that one has any, and no
/// other.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct GroupCopy(NonZeroU32);

impl GroupCopy {
    #[must_use]
    pub const fn new(identifier: Option<SubscriptionId>) -> Self {
        Self(NonZeroU32::MIN.saturating_add(to_number(identifier)))
    }

    #[must_use]
    pub const fn identifier(self) -> Option<SubscriptionId> {
        SubscriptionId::new(self.0.get() - 1)
    }

    /// The bytes that its identifier takes in the copy.
    #[must_use]
    pub const fn wire_len(self) -> usize {
        match self.identifier() {
            Some(id) => id.len(),
            None => 0,
        }
    }
}

/// The identifiers that the receivers of a message get, those without any left
/// out: by receiver, then as in a copy. `K` names a receiver: its session, or its
/// place in the list of a recipe.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ReceiverIds<K>(Arc<[(K, SubscriptionId)]>);

impl<K: Copy + Ord> ReceiverIds<K> {
    /// `ids`, one for each subscription that matches, in any order. None without
    /// any; refused if a receiver has more than [`MAX_IDS`].
    pub fn new(mut ids: Vec<(K, SubscriptionId)>) -> Result<Option<Self>, RecipeError> {
        if ids.is_empty() {
            return Ok(None);
        }
        ids.sort_unstable();
        let ids = Self(ids.into());
        if ids.by_receiver().any(|ids| ids.len() > MAX_IDS) {
            return Err(NOT_ONE);
        }
        Ok(Some(ids))
    }

    fn by_receiver(&self) -> impl Iterator<Item = &[(K, SubscriptionId)]> {
        self.0.chunk_by(|(one, _), (other, _)| one == other)
    }

    fn ids_of(&self, receiver: K) -> impl ExactSizeIterator<Item = SubscriptionId> {
        let ids = &self.0[self.0.partition_point(|(of, _)| *of < receiver)..];
        let ids = &ids[..ids.partition_point(|(of, _)| *of == receiver)];
        ids.iter().map(|&(_, id)| id)
    }

    /// Those of `receiver`, if it has any.
    #[must_use]
    pub fn of(&self, receiver: K) -> Option<SubscriptionIds> {
        let ids = self.ids_of(receiver);
        (ids.len() > 0).then(|| SubscriptionIds::of(ids))
    }

    /// The bytes of those of `receiver` in its copy.
    #[must_use]
    pub fn len_of(&self, receiver: K) -> usize {
        self.ids_of(receiver).map(SubscriptionId::len).sum()
    }

    /// For each receiver that has some, the bytes of them in its copy.
    pub fn lengths(&self) -> impl Iterator<Item = usize> {
        let length = |ids: &[(K, SubscriptionId)]| ids.iter().map(|(_, id)| id.len()).sum();
        self.by_receiver().map(length)
    }

    /// What those of one receiver take at most: in its copy, and here.
    #[must_use]
    pub fn most_of_one(&self) -> usize {
        let taken = |(_, id): &(K, SubscriptionId)| id.len() + size_of::<(K, SubscriptionId)>();
        let of_one = |ids: &[(K, SubscriptionId)]| ids.iter().map(taken).sum();
        self.by_receiver().map(of_one).max().unwrap_or(0)
    }

    /// Adds to `renamed` the same ones, for the receivers that `place` still has,
    /// by the name that it gives them.
    pub fn rename<N: Copy>(
        &self,
        mut place: impl FnMut(K) -> Option<N>,
        renamed: &mut Vec<(N, SubscriptionId)>,
    ) {
        renamed.reserve(self.0.len());
        for ids in self.by_receiver() {
            if let Some(name) = ids.first().and_then(|&(of, _)| place(of)) {
                renamed.extend(ids.iter().map(|&(_, id)| (name, id)));
            }
        }
    }
}

/// In a recipe a receiver is its place in the list. All integers are big-endian.
///
/// ```text
/// receiver_count:u32, then per receiver with an identifier, by ascending place:
///   place:u32 block_len:u16 block
/// ```
impl ReceiverIds<u32> {
    /// The bytes of a receiver beside its block.
    const RECEIVER: usize = 6;
    /// The most bytes of a receiver.
    pub(crate) const MOST: usize = Self::RECEIVER + MAX_IDS_BYTES;

    /// All of them are of the `count` receivers of the recipe.
    pub(crate) fn check(&self, count: usize) -> Result<(), RecipeError> {
        match self.0.last() {
            Some(&(place, _)) if (place as usize) < count => Ok(()),
            _ => Err(RecipeError::InvalidField("identifier_place")),
        }
    }

    pub(crate) fn encode(&self, out: &mut impl Sink) {
        let count = self.by_receiver().count();
        out.extend_from_slice(&(count as u32).to_be_bytes());
        for ids in self.by_receiver() {
            out.extend_from_slice(&ids[0].0.to_be_bytes());
            let length = out.position();
            out.extend_from_slice(&[0; 2]);
            ids.iter().for_each(|(_, id)| id.encode(out));
            let block = (out.position() - length - 2) as u16;
            out.put_at(length, &block.to_be_bytes());
        }
    }

    /// The bytes that [`encode`](Self::encode) writes after its count.
    pub(crate) fn encoded_len(&self) -> usize {
        let blocks: usize = self.0.iter().map(|(_, id)| id.len()).sum();
        self.by_receiver().count() * Self::RECEIVER + blocks
    }

    /// Reads those of a recipe with `max_targets` receivers at most.
    pub(crate) fn decode(r: &mut Reader<'_>, max_targets: usize) -> Result<Self, RecipeError> {
        let count = r.u32()? as usize;
        if count > max_targets {
            return Err(RecipeError::TooManyTargets {
                count,
                max: max_targets,
            });
        }
        let mut ids = Vec::new();
        let mut last = None;
        for _ in 0..count {
            let place = r.u32()?;
            if last >= Some(place) {
                return Err(RecipeError::InvalidField("identifier_place"));
            }
            last = Some(place);
            let length = usize::from(r.u16()?);
            let block = SubscriptionIds::from_block(r.take(length)?)?;
            ids.extend(block.iter().map(|id| (place, id)));
        }
        Self::new(ids)?.ok_or(RecipeError::InvalidField("no_identifier"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;

    fn id(value: u32) -> SubscriptionId {
        SubscriptionId::new(value).unwrap()
    }

    fn values(ids: Option<SubscriptionIds>) -> Vec<u32> {
        ids.iter()
            .flat_map(|ids| ids.iter())
            .map(|id| id.get())
            .collect()
    }

    /// An identifier has the bytes of the standard (1.5.5), at both ends of each
    /// length, and only these.
    #[test]
    fn an_identifier_has_one_form() {
        assert_eq!(SubscriptionId::new(0), None);
        assert_eq!(SubscriptionId::new(MAX_SUBSCRIPTION_ID + 1), None);
        for (value, bytes) in [
            (1, &[0x01][..]),
            (127, &[0x7f]),
            (128, &[0x80, 0x01]),
            (16_383, &[0xff, 0x7f]),
            (16_384, &[0x80, 0x80, 0x01]),
            (2_097_151, &[0xff, 0xff, 0x7f]),
            (2_097_152, &[0x80, 0x80, 0x80, 0x01]),
            (MAX_SUBSCRIPTION_ID, &[0xff, 0xff, 0xff, 0x7f]),
        ] {
            let block = [&[0x0b][..], bytes].concat();
            let ids = SubscriptionIds::one(id(value));
            assert_eq!(ids.as_block(), block);
            assert_eq!(SubscriptionIds::from_block(&block), Ok(ids));
        }
        for wrong in [
            &[][..],
            &[0x0b],
            &[0x0b, 0x00],
            &[0x0b, 0x80],
            // One in two bytes.
            &[0x0b, 0x81, 0x00],
            &[0x0b, 0xff, 0xff, 0xff, 0xff, 0x01],
            &[0x26, 0x01],
            &[0x0b, 0x01, 0x26],
            // Not in order.
            &[0x0b, 0x02, 0x0b, 0x01],
        ] {
            assert_eq!(
                SubscriptionIds::from_block(wrong),
                Err(NOT_ONE),
                "{wrong:?}"
            );
        }
    }

    /// Each receiver finds its own identifiers, equal ones as many times as they
    /// were given, and nobody finds those of another.
    #[test]
    fn a_receiver_finds_its_identifiers_and_no_other() {
        let given = vec![(7, id(9)), (3, id(2)), (7, id(300)), (3, id(2)), (7, id(1))];
        let ids = ReceiverIds::new(given).unwrap().unwrap();
        assert_eq!(values(ids.of(3)), [2, 2]);
        assert_eq!(values(ids.of(7)), [1, 9, 300]);
        for other in [0, 5, 8] {
            assert_eq!(ids.of(other), None);
        }
        // 0x0b before each: 1 and 9 in a byte, 300 in two.
        assert_eq!([3, 5, 7].map(|of| ids.len_of(of)), [4, 0, 7]);
        assert_eq!(ids.most_of_one(), 7 + 3 * size_of::<(i32, u32)>());
        let renamed = |place: fn(u32) -> Option<u8>| {
            let mut renamed = Vec::new();
            ids.rename(place, &mut renamed);
            ReceiverIds::new(renamed)
        };
        let only = renamed(|of| (of == 7).then_some(0));
        assert_eq!(values(only.unwrap().unwrap().of(0)), [1, 9, 300]);
        assert_eq!(renamed(|_| None), Ok(None));
        assert_eq!(ReceiverIds::<u32>::new(vec![]), Ok(None));
    }

    /// A copy has 128 of them at most, whatever the others have.
    #[test]
    fn a_receiver_has_no_more_identifiers_than_a_copy_takes() {
        let full = |of: u32| vec![(of, id(MAX_SUBSCRIPTION_ID)); MAX_IDS];
        let both = ReceiverIds::new([full(1), full(2)].concat())
            .unwrap()
            .unwrap();
        assert_eq!(both.len_of(1), MAX_IDS_BYTES);
        assert_eq!(both.of(2).unwrap().as_block().len(), MAX_IDS_BYTES);
        assert_eq!(both.encoded_len(), 2 * ReceiverIds::MOST);
        let more = [full(1), vec![(1, id(1))]].concat();
        assert_eq!(ReceiverIds::new(more), Err(NOT_ONE));
        let block = both.of(1).unwrap();
        let more = [&[0x0b, 0x01][..], block.as_block()].concat();
        assert_eq!(SubscriptionIds::from_block(&more), Err(NOT_ONE));
    }

    /// What a recipe says is read back as it was, and has one form.
    #[test]
    fn the_identifiers_of_a_recipe_have_one_encoding() {
        let given = vec![(4, id(1)), (4, id(1)), (1_000, id(200))];
        let ids = ReceiverIds::new(given).unwrap().unwrap();
        let mut bytes = Vec::new();
        ids.encode(&mut bytes);
        assert_eq!(
            bytes,
            [
                0, 0, 0, 2, 0, 0, 0, 4, 0, 4, 0x0b, 1, 0x0b, 1, 0, 0, 0x03, 0xe8, 0, 3, 0x0b, 0xc8,
                0x01
            ]
        );
        assert_eq!(4 + ids.encoded_len(), bytes.len());
        let read = |bytes: &[u8]| ReceiverIds::decode(&mut Reader { bytes }, 2);
        assert_eq!(read(&bytes), Ok(ids.clone()));
        assert!((0..bytes.len()).all(|cut| read(&bytes[..cut]).is_err()));
        assert!(ids.check(1_001).is_ok() && ids.check(1_000).is_err());
        // The same receiver twice, none at all, one more than there are.
        let again = [&[0, 0, 0, 2], &bytes[4..14], &bytes[4..14]].concat();
        assert!(read(&again).is_err());
        assert!(read(&[0; 4]).is_err());
        assert!(ReceiverIds::decode(&mut Reader { bytes: &bytes }, 1).is_err());
    }
}
