//! One page of a retained replay: recipe kind 29.
//!
//! A subscription that matches many retained topics is served page by page.
//! The store keeps how far the replay of each filter of a session has come;
//! this recipe asks for the next page of one of them.
//!
//! Canonical layout, after the header that all kinds share. All integers are
//! big-endian.
//!
//! ```text
//! kind 29, ReplayPage:
//!   operation:32 session:8 session_revision:8
//!   filter_len:u16 filter
//!   expected_cutoff_rev:8 first_publication:32 limit:u16
//!   observed.domain:32 observed.tick:8
//! ```

use alloc::vec::Vec;

use crate::command::{Reader, RecipeError};
use crate::ids::{OperationId, PublicationId, Revision, SessionId};
use crate::message_expiry::MessageTime;
use crate::packet::{Qos, SharedBytes};
use crate::pubsub::GrantedSubscriptionChange;
use crate::retained::MAX_REPLAYS;
use crate::retained_trie::Node;

/// The most messages of one page.
pub const PAGE_SIZE: u16 = 64;

/// The most nodes of the topic tree a SUBSCRIBE visits for its retained
/// messages. If its filters need more, or match more than
/// [`MAX_REPLAYS`](crate::retained::MAX_REPLAYS) messages, all of them come in
/// pages.
pub const INLINE_NODE_BUDGET: u32 = 64;

/// The most nodes a page visits once it has a message.
pub const PAGE_NODE_BUDGET: u32 = 256;

/// The most nodes a page visits before its first message. It ends there with
/// nothing, and the next one goes on after it.
pub const EMPTY_PAGE_NODE_BUDGET: u32 = 4_096;

pub(crate) const KIND_REPLAY_PAGE: u8 = 29;

/// What a SUBSCRIBE serves itself of the retained messages its filters match:
/// all of them within these bounds, else none ([`inline`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct InlineBounds {
    pub nodes: u32,
    pub messages: usize,
}

impl InlineBounds {
    pub const FORMAT: Self = Self {
        nodes: INLINE_NODE_BUDGET,
        messages: PAGE_SIZE as usize,
    };

    /// Every message, however far the walk goes.
    pub const WHOLE: Self = Self {
        nodes: u32::MAX,
        messages: MAX_REPLAYS,
    };

    /// The core does not ask for pages yet, and refuses the answer that
    /// promises them.
    pub const UNTIL_THE_CORE_ASKS_FOR_PAGES: Self = Self::WHOLE;
}

/// The bounds of a store that is told of no others.
impl Default for InlineBounds {
    fn default() -> Self {
        Self::UNTIL_THE_CORE_ASKS_FOR_PAGES
    }
}

/// Whether each change of a SUBSCRIBE is owed the retained messages of its
/// filter, and then the most QoS they are sent at: with Retain Handling 0
/// always, with 1 if the session does not hold the filter yet. `held` tells
/// whether it did before the command; a change also finds what the ones before
/// it have done.
///
/// A replay of the filter that is under way ends with such a change, and starts
/// again if the messages come in pages. It ends as well with a change that
/// removes the filter, and goes on after any other.
pub fn replays<E>(
    changes: &[GrantedSubscriptionChange],
    mut held: impl FnMut(&SharedBytes) -> Result<bool, E>,
) -> Result<Vec<Option<Qos>>, E> {
    let mut replays = Vec::with_capacity(changes.len());
    for (step, change) in changes.iter().enumerate() {
        let owed = match change.options.retain_handling() {
            0 => true,
            1 => !match changes[..step].iter().rfind(|c| c.topic == change.topic) {
                Some(earlier) => earlier.granted.is_some(),
                None => held(&change.topic)?,
            },
            _ => false,
        };
        replays.push(change.granted.filter(|_| owed));
    }
    Ok(replays)
}

/// A retained message that the walk `walk` of a SUBSCRIBE has come to.
#[derive(Debug)]
pub struct Match<'a, V> {
    pub walk: usize,
    pub topic: &'a [u8],
    pub value: &'a V,
}

/// The messages that `walks` come to, one walk for each filter to replay, or
/// None if they are to come in pages: they are more than `bounds` allow, or
/// the session has a replay under way (`replaying`), whose end they would wait
/// for in the store.
///
/// The answer does not depend on who may read a message nor on whether it has
/// expired: a store that replays its commands without a policy comes to the
/// same one.
pub fn inline<'a, V, W: Iterator<Item = Node<'a, V>>>(
    walks: impl IntoIterator<Item = W>,
    bounds: InlineBounds,
    replaying: bool,
) -> Option<Vec<Match<'a, V>>> {
    let mut found = Vec::new();
    let mut nodes = 0;
    for (walk, reached) in walks.into_iter().enumerate() {
        for node in reached {
            if nodes == bounds.nodes {
                return None;
            }
            nodes += 1;
            if let Some(value) = node.value {
                if replaying || found.len() == bounds.messages {
                    return None;
                }
                found.push(Match {
                    walk,
                    topic: node.path,
                    value,
                });
            }
        }
    }
    Some(found)
}

/// The messages of a page and the place it ends at.
#[derive(Debug)]
pub struct Page<'a, V> {
    pub served: Vec<(&'a [u8], &'a V)>,
    /// The last node visited, after which the next page goes on; None when no
    /// node is left.
    pub after: Option<&'a [u8]>,
}

/// The next page of a replay: at most `limit` of the messages that `walk` comes
/// to and `serves` accepts. It visits [`PAGE_NODE_BUDGET`] nodes at most, or
/// [`EMPTY_PAGE_NODE_BUDGET`] as long as it has no message.
pub fn page<'a, V, E>(
    walk: impl Iterator<Item = Node<'a, V>>,
    limit: u16,
    mut serves: impl FnMut(&'a [u8], &'a V) -> Result<bool, E>,
) -> Result<Page<'a, V>, E> {
    let mut served = Vec::new();
    let mut last = None;
    for (nodes, node) in (0..).zip(walk) {
        let most = if served.is_empty() {
            EMPTY_PAGE_NODE_BUDGET
        } else {
            PAGE_NODE_BUDGET
        };
        if nodes >= most || served.len() == usize::from(limit) {
            return Ok(Page {
                served,
                after: last,
            });
        }
        last = Some(node.path);
        if let Some(value) = node.value
            && serves(node.path, value)?
        {
            served.push((node.path, value));
        }
    }
    Ok(Page {
        served,
        after: None,
    })
}

/// Serves the next messages of the replay of `filter` to `session`. The
/// replays of a session are served one after the other, by their cut-offs, then
/// by the bytes of their filters: a page of another than the first is refused.
#[derive(PartialEq, Eq, Debug)]
pub struct ReplayPage {
    pub operation: OperationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub filter: SharedBytes,
    /// The revision of the SUBSCRIBE that started this replay. It refuses a
    /// page asked for before the same filter was subscribed to again.
    pub expected_cutoff_rev: Revision,
    /// The first of the `limit` consecutive identities reserved for the
    /// messages of the page. Those it does not use are never used.
    pub first_publication: PublicationId,
    pub limit: u16,
    /// The clock that says which retained messages have expired. A page
    /// always has one: without it the replay would pass for good over every
    /// message that can expire.
    pub observed: MessageTime,
}

impl ReplayPage {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if !crate::topic::valid_filter(self.filter.as_slice()) {
            return Err(RecipeError::InvalidField("topic_filter"));
        }
        if self.expected_cutoff_rev.get() == 0 {
            return Err(RecipeError::InvalidField("replay_cutoff"));
        }
        if self.limit == 0 || self.limit > PAGE_SIZE {
            return Err(RecipeError::InvalidField("replay_limit"));
        }
        if self.observed.domain == [0; 32] {
            return Err(RecipeError::InvalidField("replay_clock_domain"));
        }
        crate::retained::check_identity_range(
            self.operation,
            self.first_publication,
            u64::from(self.limit),
        )
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.push(KIND_REPLAY_PAGE);
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.session.to_be_bytes());
        out.extend_from_slice(&self.session_revision.to_be_bytes());
        out.extend_from_slice(&(self.filter.len() as u16).to_be_bytes());
        out.extend_from_slice(self.filter.as_slice());
        out.extend_from_slice(&self.expected_cutoff_rev.to_be_bytes());
        out.extend_from_slice(&self.first_publication.to_be_bytes());
        out.extend_from_slice(&self.limit.to_be_bytes());
        self.observed.encode(out);
    }

    pub(crate) fn decode(r: &mut Reader<'_>, max_topic: usize) -> Result<Self, RecipeError> {
        let operation = r.operation()?;
        let session = SessionId::new(r.u64()?);
        let session_revision = Revision::new(r.u64()?);
        let filter_len = usize::from(r.u16()?);
        let filter = SharedBytes::copy_from(r.take(filter_len)?, max_topic)
            .map_err(|error| RecipeError::TopicTooLong(error.len))?;
        Ok(Self {
            operation,
            session,
            session_revision,
            filter,
            expected_cutoff_rev: Revision::new(r.u64()?),
            first_publication: PublicationId::from_be_slice(r.take(32)?)
                .map_err(|_| RecipeError::Truncated)?,
            limit: r.u16()?,
            observed: MessageTime::decode(r)?,
        })
    }
}
