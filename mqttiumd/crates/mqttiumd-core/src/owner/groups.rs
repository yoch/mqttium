//! The groups of the shared subscriptions (MQTT 5.0, 4.8.2).
//!
//! The sessions that subscribe to one `$share/{ShareName}/{filter}` are a
//! group. It gets one copy of each message that the filter matches, beside
//! those of the other subscriptions and of the other groups. Its routes stand in
//! the table with the others, and here by group: a broker without any pays one
//! branch for a message.
//!
//! The member that gets the copy is chosen in one pass, which begins after the
//! last one chosen ([`Place`]): the first that is connected and has room in its
//! window, else the first that is connected and has room in its queue, else the
//! first that is away and has room in its queue. A member is never chosen if it
//! may not read the topic, if its session ends with the connection that it has no
//! more, or if it is away and would get the message at QoS 0. The message is lost
//! for the group if nobody can take it, and counts as one that a full queue
//! refused if there is one. Without a bound on the queues nothing is counted
//! ([`queue_bound`](super::queue_bound)): the first that is connected is chosen,
//! else the first that is away.
//!
//! The choice of a plan that is refused leaves no trace: the turn of a group
//! passes when the change is applied, with the counts of the queues.

use super::queue_bound::QueuePlan;
use super::routing::{FilterIndex, ReadRights, Refusal, Selected, Selection};
use super::*;
use crate::contract::session::SessionExpiry;
use crate::contract::subscription_id::GroupCopy;
use crate::contract::topic::matched;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

/// The groups that have a member.
#[derive(Debug)]
pub(super) struct Groups {
    /// Those of each filter, by their place in `groups`.
    filters: FilterIndex,
    by_name: BTreeMap<SharedBytes, usize>,
    groups: Vec<Group>,
}

#[derive(Debug)]
struct Group {
    /// The whole text of the subscription of its members.
    name: SharedBytes,
    filter: SharedBytes,
    /// Where the list of that filter has this group.
    place: usize,
    /// Their routes, by their place in the table.
    members: Vec<usize>,
    /// Where the next pass begins.
    turn: usize,
}

/// Where a message goes for a member, the better place first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Place {
    /// To its client at once.
    Window,
    /// Behind the messages that wait for its window.
    Queue,
    /// To the store, until its client comes back.
    Store,
}

/// What a member can do with a message.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Standing {
    Never,
    /// Its queue is full.
    Full,
    Takes(Place),
}

/// What the choice of the receivers of a message did.
#[derive(Debug, Default)]
pub(super) struct Choice {
    /// How many sessions and groups it was for, those among them that a full
    /// queue left out too.
    pub(super) matched: usize,
    pub(super) queue: QueuePlan,
}

/// The message that receivers are chosen for.
#[derive(Clone, Copy)]
pub(super) struct Published<'a> {
    /// Its client, if it has one, whose subscriptions with No Local it does not go
    /// to.
    pub(super) source: Option<&'a [u8]>,
    pub(super) topic: &'a [u8],
    pub(super) qos: Qos,
    /// The most receivers that it may have.
    pub(super) maximum: u32,
}

impl Groups {
    pub(super) fn new(key: FilterKey, max_routes: usize) -> Self {
        Self {
            filters: FilterIndex::new(key, max_routes),
            by_name: BTreeMap::new(),
            groups: Vec::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// Lets `edit` change the members of the group `name`, none if there is no
    /// such group. It exists after that if it has a member.
    pub(super) fn edit<R>(
        &mut self,
        name: &SharedBytes,
        edit: impl FnOnce(&mut Vec<usize>) -> R,
    ) -> R {
        let index = match self.by_name.get(name) {
            Some(&index) => index,
            None => self.add(name.clone()),
        };
        let members = &mut self.groups[index].members;
        let result = edit(members);
        if members.is_empty() {
            self.remove(index);
        }
        result
    }

    fn add(&mut self, name: SharedBytes) -> usize {
        let index = self.groups.len();
        let filter = matched(name.as_slice());
        let filter = SharedBytes::copy_from(filter, filter.len()).expect("as long as it is");
        let place = self.filters.edit(&filter, |groups| {
            groups.push(index);
            groups.len() - 1
        });
        self.by_name.insert(name.clone(), index);
        self.groups.push(Group {
            name,
            filter,
            place,
            members: Vec::with_capacity(1),
            turn: 0,
        });
        index
    }

    /// Removes the group at `index`, where the last one takes its place. Its
    /// filter may have thousands of groups: none of the others is looked at.
    fn remove(&mut self, index: usize) {
        let Group {
            name,
            filter,
            place,
            ..
        } = self.groups.swap_remove(index);
        self.by_name.remove(&name);
        if let Some(moved) = self.groups.get(index) {
            self.by_name.insert(moved.name.clone(), index);
            (self.filters).edit(&moved.filter, |groups| groups[moved.place] = index);
        }
        let follower = self.filters.edit(&filter, |groups| {
            groups.swap_remove(place);
            groups.get(place).copied()
        });
        if let Some(follower) = follower {
            self.groups[follower].place = place;
        }
    }

    /// The next pass over the group at `index` begins at `turn`.
    pub(super) fn pass_turn(&mut self, index: usize, turn: usize) {
        if let Some(group) = self.groups.get_mut(index) {
            group.turn = turn;
        }
    }
}

impl Group {
    /// The members with their places, from the one whose turn it is.
    fn in_turn(&self) -> impl Iterator<Item = (usize, usize)> {
        // Members may have left since.
        let turn = if self.turn < self.members.len() {
            self.turn
        } else {
            0
        };
        let (passed, first) = self.members.split_at(turn);
        let first = (turn..).zip(first.iter().copied());
        first.chain((0..).zip(passed.iter().copied()))
    }
}

impl Owner {
    /// Chooses the receivers of a message into the empty `selected`: the sessions
    /// whose own subscriptions match its topic, without those whose queue is full
    /// ([`queue_bound`](super::queue_bound)), and a member of each group whose
    /// filter does.
    pub(super) fn choose_receivers(
        &self,
        message: Published<'_>,
        selected: &mut Selection,
        draft: &mut Draft,
    ) -> Result<Choice, Refusal> {
        let mut rights = ReadRights::default();
        self.route_index.select_client_into(
            self.routes.as_slice(),
            self.sessions.as_slice(),
            &self.session_by_id,
            message.source,
            message.topic,
            message.qos,
            message.maximum,
            &mut rights,
            selected,
        )?;
        let matched = selected.len();
        let queue = if message.qos == Qos::AtMostOnce {
            QueuePlan::default()
        } else {
            self.plan_queue(selected)
        };
        let choice = Choice { matched, queue };
        let groups = &self.route_index.groups;
        if groups.is_empty() {
            return Ok(choice);
        }
        let mut choosing = Choosing {
            owner: self,
            message,
            rights,
            own: selected.len(),
            choice,
            lost: Vec::new(),
            selected,
            draft,
        };
        let mut outcome = Ok(());
        groups.filters.visit(message.topic, &mut |found| {
            for &group in found {
                if outcome.is_ok() {
                    outcome = choosing.group(group);
                }
            }
        });
        if let Err(refusal) = outcome {
            choosing.draft.turns.clear();
            return Err(refusal);
        }
        for session in core::mem::take(&mut choosing.lost) {
            Self::lose_for_group(choosing.draft, session);
        }
        choosing.selected.sort_copies();
        Ok(choosing.choice)
    }
}

impl Owner {
    /// Each group that chose a member goes on after it.
    pub(super) fn pass_turns(&mut self, draft: &mut Draft) {
        for (group, turn) in draft.turns.drain(..) {
            self.route_index.groups.pass_turn(group, turn);
        }
    }
}

/// The choice of a member in each group, once the other receivers are chosen.
struct Choosing<'a, 'p> {
    owner: &'a Owner,
    message: Published<'a>,
    rights: ReadRights,
    /// How many receivers there were before the first group, by session.
    own: usize,
    choice: Choice,
    /// The sessions in memory that lose the message of a group.
    lost: Vec<SessionId>,
    selected: &'p mut Selection,
    draft: &'p mut Draft,
}

impl Choosing<'_, '_> {
    /// The group at `index` chooses its member.
    fn group(&mut self, index: usize) -> Result<(), Refusal> {
        let owner = self.owner;
        let mut best: Option<(Place, usize, &Route, (usize, bool))> = None;
        let mut full = None;
        for (at, route) in owner.route_index.groups.groups[index].in_turn() {
            let route = &owner.routes.as_slice()[route];
            let session = (owner.session_by_id.get(&route.target).copied())
                .filter(|&row| owner.sessions.as_slice()[row].revision == route.target_revision)
                .ok_or(Refusal::Revision)?;
            let in_memory = owner.sessions.as_slice()[session].in_memory;
            if !route.fully_covered
                && !self.rights.of(route.target, || {
                    let session = &owner.sessions.as_slice()[session];
                    owner.route_index.can_read(session, self.message.topic)
                })
            {
                continue;
            }
            match self.standing(session, route.max_qos.min(self.message.qos)) {
                Standing::Never => {}
                Standing::Full => full = full.or(Some((route.target, in_memory))),
                Standing::Takes(place) => {
                    if best.is_none_or(|(held, ..)| place < held) {
                        best = Some((place, at, route, (session, in_memory)));
                    }
                    if place == Place::Window {
                        break;
                    }
                }
            }
        }
        if best.is_none() && full.is_none() {
            return Ok(());
        }
        self.choice.matched += 1;
        if self.choice.matched > self.message.maximum as usize {
            return Err(Refusal::Capacity);
        }
        let queue = &mut self.choice.queue;
        let Some((_, at, route, (row, in_memory))) = best else {
            match full {
                Some((session, true)) => self.lost.push(session),
                Some((session, false)) => queue.skipped.push(session),
                None => {}
            }
            return Ok(());
        };
        let qos = route.max_qos.min(self.message.qos);
        if qos != Qos::AtMostOnce && !in_memory && owner.queue_bounded() {
            queue.counted.push(route.target);
        }
        self.selected.push_for_group(Selected {
            session: route.target,
            row,
            revision: route.target_revision,
            qos,
            rap: route.options.retain_as_published(),
            group: Some(GroupCopy::new(route.identifier)),
        });
        self.draft.turns.push((index, at + 1));
        Ok(())
    }

    /// What the session at `index` can do with the message at `qos`.
    fn standing(&self, index: usize, qos: Qos) -> Standing {
        let owner = self.owner;
        let session = &owner.sessions.as_slice()[index];
        let generation = owner.settled_connection(session.id);
        let window = generation
            .and_then(|generation| owner.pubsub.connection(generation))
            .map(|row| u32::from(owner.pubsub.connections.as_slice()[row].receive_maximum));
        let place = window.map_or(Place::Store, |_| Place::Window);
        let is_ending =
            session.connection.is_none() && session.expiry == SessionExpiry::OnDisconnect;
        // The store keeps no copy at QoS 0 for a group: the second issue of a
        // retained message (`Owner::reissue_targets`) would leave it out.
        if is_ending || (place == Place::Store && qos == Qos::AtMostOnce) {
            return Standing::Never;
        }
        if qos == Qos::AtMostOnce {
            return Standing::Takes(place);
        }
        let (held, cap) = if !session.in_memory {
            (session.queued_messages, owner.queue_cap(index))
        } else if let Some(fill) = generation.and_then(|of| owner.line_fill(of)) {
            fill
        } else {
            return Standing::Never;
        };
        let Some(cap) = cap else {
            return Standing::Takes(place);
        };
        let held = held.saturating_add(self.selected.copies_for(session.id, self.own));
        if held >= cap {
            Standing::Full
        } else if place == Place::Window && window.is_some_and(|window| held >= window) {
            Standing::Takes(Place::Queue)
        } else {
            Standing::Takes(place)
        }
    }
}

#[cfg(test)]
impl Groups {
    /// The members of each group by its name. Each group stands where its filter
    /// says.
    pub(super) fn listed(&self) -> Vec<(Vec<u8>, Vec<usize>)> {
        let mut places = Vec::new();
        for (filter, groups) in self.filters.listed() {
            for (place, of) in groups.into_iter().enumerate() {
                let group = &self.groups[of];
                assert_eq!(group.place, place);
                let kind: &[u8] = if routing::has_wildcard(group.filter.as_slice()) {
                    b"tree:/"
                } else {
                    b"exact:"
                };
                assert_eq!(filter.strip_prefix(kind), Some(group.filter.as_slice()));
                assert_eq!(self.by_name.get(&group.name), Some(&of));
                places.push(of);
            }
        }
        places.sort_unstable();
        assert!(places.into_iter().eq(0..self.groups.len()));
        assert_eq!(self.by_name.len(), self.groups.len());
        let listed = |group: &Group| {
            assert!(!group.members.is_empty());
            let name = [b"group:", group.name.as_slice()].concat();
            (name, group.members.clone())
        };
        self.groups.iter().map(listed).collect()
    }
}
