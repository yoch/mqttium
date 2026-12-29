//! The values that retained messages no longer have, and that a replay under
//! way still owes: it serves what was retained at its cut-off, however long
//! ago that was.
//!
//! A value has the interval of the revisions at which it was the one of its
//! topic, from the commit that stored it to the one that replaced or cleared
//! it. It is kept while the cut-off of a replay is in there. Of a topic that
//! changes all the time, one value at most is kept for each cut-off.
//!
//! What the commands do never depends on them: not even the accounts, which
//! count them apart. So the values that leave do so between two commands
//! (`VolatileStore::trim_kept`), a few at a time, and no log says which.

use std::collections::BTreeMap;

use mqttiumd_contract::ids::{PublicationId, Revision};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_store_api::{KeptRecord, RetainedRecord};

/// The kept values looked at at once, before a group of commands. A commit adds
/// one at most, and a group has no more commands than that.
const LOOKED_AT: usize = 256;

#[derive(Debug, Default)]
pub(crate) struct KeptValues {
    /// By the revision that ended them: a commit ends one value at most.
    rows: OrderedMap<Revision, KeptRecord>,
    /// The ends of the values of each topic.
    by_topic: RetainedTrie<Vec<Revision>>,
    /// The cut-offs of the replays under way. Each answers for the values whose
    /// last cut-off it was when they came to it, by their ends.
    cutoffs: BTreeMap<Revision, Vec<Revision>>,
    /// The values that a cut-off which has ended answered for, to look at.
    unanswered: Vec<Vec<Revision>>,
}

impl KeptValues {
    pub(crate) fn rows(&self) -> &OrderedMap<Revision, KeptRecord> {
        &self.rows
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The ends of the values of each topic.
    pub(crate) fn by_topic(&self) -> &RetainedTrie<Vec<Revision>> {
        &self.by_topic
    }

    /// A replay starts at `cutoff`.
    pub(crate) fn open(&mut self, cutoff: Revision) {
        self.cutoffs.entry(cutoff).or_default();
    }

    /// No replay has the cut-off `cutoff` any more.
    pub(crate) fn close(&mut self, cutoff: Revision) {
        let values = self.cutoffs.remove(&cutoff).unwrap_or_default();
        if !values.is_empty() {
            self.unanswered.push(values);
        }
    }

    /// Whether a replay under way owes the present value of a topic, stored at
    /// `stored`.
    pub(crate) fn owes(&self, stored: Revision) -> bool {
        let last = self.cutoffs.last_key_value();
        last.is_some_and(|(cutoff, _)| *cutoff >= stored)
    }

    /// The commit `end` has replaced or cleared the value `value` of `topic`.
    pub(crate) fn keep(&mut self, end: Revision, topic: SharedBytes, value: RetainedRecord) {
        match self.by_topic.get_mut(topic.as_slice()) {
            Some(ends) => ends.push(end),
            None => {
                self.by_topic.insert_shared(topic.clone(), vec![end]);
            }
        }
        self.rows.insert(end, KeptRecord { topic, value });
        if !self.answered(end) {
            self.unanswered.push(vec![end]);
        }
    }

    /// Whether a replay under way owes the value that `end` ended: the last
    /// cut-off of its interval then answers for it.
    fn answered(&mut self, end: Revision) -> bool {
        let Some(row) = self.rows.get(&end) else {
            return true;
        };
        let interval = row.value.stored_rev..end;
        let last = self.cutoffs.range_mut(interval).next_back();
        last.map(|(_, values)| values.push(end)).is_some()
    }

    pub(crate) fn remove(&mut self, end: Revision) -> Option<KeptRecord> {
        let row = self.rows.remove(&end)?;
        let topic = row.topic.as_slice();
        if let Some(ends) = self.by_topic.get_mut(topic) {
            ends.retain(|other| *other != end);
            if ends.is_empty() {
                self.by_topic.remove(topic);
            }
        }
        Some(row)
    }

    /// The value that `end` ended of a topic, as `KeptValues::by_topic` names it, if
    /// it was the one of its topic at `cutoff`.
    pub(crate) fn at(&self, ends: &[Revision], cutoff: Revision) -> Option<&RetainedRecord> {
        let end = ends.iter().find(|end| **end > cutoff)?;
        let value = &self.rows.get(end)?.value;
        (value.stored_rev <= cutoff).then_some(value)
    }

    /// The end of the value `publication` of `topic`, if it is kept.
    pub(crate) fn end_of(&self, topic: &[u8], publication: PublicationId) -> Option<Revision> {
        let is_it = |end: &Revision| {
            let row = self.rows.get(end);
            row.is_some_and(|row| row.value.publication == publication)
        };
        self.by_topic.get(topic)?.iter().copied().find(is_it)
    }

    /// The values that no replay owes any more, among some of those to look at.
    pub(crate) fn unowed(&mut self) -> Vec<Revision> {
        let mut unowed = Vec::new();
        for _ in 0..LOOKED_AT {
            let Some(values) = self.unanswered.last_mut() else {
                break;
            };
            match values.pop() {
                Some(end) if self.answered(end) => {}
                Some(end) => unowed.push(end),
                None => drop(self.unanswered.pop()),
            }
        }
        unowed
    }

    /// Whether some are still to look at.
    pub(crate) fn to_look_at(&self) -> bool {
        !self.unanswered.is_empty()
    }

    /// The oldest of them.
    pub(crate) fn oldest(&self) -> Option<Revision> {
        self.rows.keys().next().copied()
    }
}
