//! The subscriptions of each session that have a wildcard and a Subscription
//! Identifier, without those to a group.
//!
//! The copy of a message carries the identifiers of all those of its receiver
//! that match its topic, in one packet, and `MAX_WILDCARD_IDS` is the most: a
//! SUBSCRIBE that could pass it is refused, never a message. They are counted for
//! each session, which is enough for nearly all. A session that has about as many
//! as a copy takes has them in a tree of its own, which says how many can match
//! one topic.

use super::filter_tree::FilterTree;
use super::routing::has_wildcard;
use super::*;
use crate::contract::pubsub::MAX_FILTERS;
use crate::contract::subscription_id::MAX_WILDCARD_IDS;
use crate::contract::topic::shared;
use alloc::boxed::Box;
use alloc::collections::BTreeMap;

/// From how many the tree is held: before a SUBSCRIBE may pass the bound.
const FROM: usize = MAX_WILDCARD_IDS - MAX_FILTERS;

#[derive(Debug, Default)]
pub(super) struct Identified {
    sessions: BTreeMap<SessionId, Held>,
}

#[derive(Debug, Default)]
struct Held {
    count: usize,
    tree: Option<Box<FilterTree>>,
}

/// Whether a subscription to `filter` with `identifier` is counted here. One
/// without a wildcard has its place besides, and a copy for a group has no other
/// identifier than its own.
pub(super) fn is_counted(filter: &SharedBytes, identifier: Option<SubscriptionId>) -> bool {
    let filter = filter.as_slice();
    identifier.is_some() && has_wildcard(filter) && shared(filter).is_none()
}

impl Route {
    fn counted(&self) -> bool {
        is_counted(&self.topic, self.identifier)
    }
}

impl Held {
    fn put(tree: &mut FilterTree, filter: &SharedBytes) {
        // Its place in the table of the routes, which nothing reads here.
        tree.edit(filter.as_slice(), |routes| routes.push(0));
    }
}

impl Owner {
    /// Notes the route at `index`, new in the table or changed, where `before`
    /// says whether it was counted.
    pub(super) fn identified_route(&mut self, index: usize, before: bool) {
        let route = &self.routes.as_slice()[index];
        let (session, filter) = (route.target, route.topic.clone());
        match (before, route.counted()) {
            (true, false) => self.identified.left(session, &filter),
            (false, true) => {
                let held = self.identified.sessions.entry(session).or_default();
                held.count += 1;
                if let Some(tree) = &mut held.tree {
                    Held::put(tree, &filter);
                } else if held.count >= FROM {
                    let mut tree = Box::<FilterTree>::default();
                    let least = (session, SharedBytes::copy_from(&[], 0).expect("empty"));
                    self.route_by_key
                        .range(&least..)
                        .take_while(|((target, _), _)| *target == session)
                        .filter(|&(_, &index)| self.routes.as_slice()[index].counted())
                        .for_each(|((_, filter), _)| Held::put(&mut tree, filter));
                    held.tree = Some(tree);
                }
            }
            _ => {}
        }
    }

    /// Whether the route at `index` is counted.
    pub(super) fn is_identified(&self, index: usize) -> bool {
        self.routes.as_slice()[index].counted()
    }

    /// Whether `session` may subscribe to `filter` with an identifier, while a
    /// SUBSCRIBE adds `others` such ones that have a wildcard, as if they all
    /// matched what this one matches.
    pub(super) fn takes_identifier(
        &self,
        session: SessionId,
        filter: &SharedBytes,
        others: usize,
    ) -> bool {
        let held = self.identified.sessions.get(&session);
        let counted = held.map_or(0, |held| held.count);
        if counted + others < MAX_WILDCARD_IDS {
            return true;
        }
        let tree = held.and_then(|held| held.tree.as_deref());
        tree.is_some_and(|tree| tree.most_beside(filter.as_slice()) + others < MAX_WILDCARD_IDS)
    }
}

impl Identified {
    pub(super) fn left(&mut self, session: SessionId, filter: &SharedBytes) {
        let Some(held) = self.sessions.get_mut(&session) else {
            return;
        };
        held.count -= 1;
        if held.count == 0 {
            self.sessions.remove(&session);
        } else if held.count < FROM / 2 {
            held.tree = None;
        } else if let Some(tree) = &mut held.tree {
            tree.edit(filter.as_slice(), |routes| routes.clear());
        }
    }
}

#[cfg(test)]
impl Identified {
    /// How many each session has, and whether it has its tree.
    pub(super) fn listed(&self) -> Vec<(SessionId, usize, bool)> {
        let sessions = self.sessions.iter();
        sessions
            .map(|(&session, held)| (session, held.count, held.tree.is_some()))
            .collect()
    }
}
