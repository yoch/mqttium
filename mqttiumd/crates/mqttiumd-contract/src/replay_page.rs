//! The replays of retained messages, and one page of them: recipe kind 29.
//!
//! A SUBSCRIBE copies no retained message. For each of its filters that is
//! owed some it opens a replay: what was retained at its commit, the cut-off,
//! which the session is served page by page, as it takes them. The store keeps
//! how far each replay has come, and the values replaced since that one of
//! them still owes; this recipe asks for the next page.
//!
//! Canonical layout, after the header that all kinds share. All integers are
//! big-endian.
//!
//! ```text
//! kind 29, ReplayPage:
//!   operation:32 session:8 session_revision:8
//!   cutoff:8 change:u8 first_publication:32 limit:u16
//!   observed:8
//! ```

use alloc::vec::Vec;

use crate::command::{Reader, RecipeError, Sink, decode_whole, encode_header};
use crate::ids::{OperationId, PublicationId, Revision, SessionId};
use crate::message_expiry::MessageTime;
use crate::packet::{Qos, SharedBytes};
use crate::pubsub::{GrantedSubscriptionChange, MAX_FILTERS};
use crate::retained_trie::Node;
use crate::topic::shared;

/// The most messages of one page.
pub const PAGE_SIZE: u16 = 64;

/// The most nodes of the topic tree a SUBSCRIBE visits for each filter, to
/// know whether a retained message matches it.
pub const OPENING_NODE_BUDGET: usize = 64;

/// The most nodes a page visits once it has a message.
pub const PAGE_NODE_BUDGET: u32 = 256;

/// The most nodes a page visits before its first message. It ends there with
/// nothing, and the next one goes on after it.
pub const EMPTY_PAGE_NODE_BUDGET: u32 = 4_096;

pub(crate) const KIND_REPLAY_PAGE: u8 = 29;

/// Whether each change of a SUBSCRIBE is owed the retained messages of its
/// filter, and then the most QoS they are sent at: with Retain Handling 0
/// always, with 1 if the session does not hold the filter yet. `held` tells
/// whether it did before the command; a change also finds what the ones before
/// it have done. A shared subscription is owed none (MQTT 5.0, 4.8.2).
///
/// A change that removes a filter ends its replays. No other touches them: each
/// serves what its own SUBSCRIBE was owed, at the QoS and with the options that
/// it was granted.
pub fn replays<E>(
    changes: &[GrantedSubscriptionChange],
    mut held: impl FnMut(&SharedBytes) -> Result<bool, E>,
) -> Result<Vec<Option<Qos>>, E> {
    let mut replays = Vec::with_capacity(changes.len());
    for (step, change) in changes.iter().enumerate() {
        let owed = match change.options.retain_handling() {
            _ if shared(change.topic.as_slice()).is_some() => false,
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

/// Whether a retained message may match the filter that `walk` follows, and a
/// replay is opened for it. After [`OPENING_NODE_BUDGET`] nodes without one the
/// pages look for it.
///
/// The answer does not depend on who may read a message nor on whether it has
/// expired: a store that runs its commands again without a policy comes to the
/// same one.
pub fn opens<'a, V: 'a>(walk: impl Iterator<Item = Node<'a, V>>) -> bool {
    (0..=OPENING_NODE_BUDGET)
        .zip(walk)
        .any(|(visited, node)| node.value.is_some() || visited == OPENING_NODE_BUDGET)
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

/// Serves the next messages of the replay that the change `change` of the
/// SUBSCRIBE committed at `cutoff` opened for `session`. The replays of a
/// session are served one after the other, in the order of their cut-offs, then
/// of the changes: a page of another than the first is refused.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ReplayPage {
    pub operation: OperationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub cutoff: Revision,
    pub change: u8,
    /// The first of the `limit` consecutive identities reserved for the
    /// messages of the page. Those it does not use are never used.
    pub first_publication: PublicationId,
    pub limit: u16,
    /// The instant that says which retained messages have expired.
    pub observed: MessageTime,
}

impl ReplayPage {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if self.cutoff.get() == 0 {
            return Err(RecipeError::InvalidField("replay_cutoff"));
        }
        if usize::from(self.change) >= MAX_FILTERS {
            return Err(RecipeError::InvalidField("replay_change"));
        }
        if self.limit == 0 || self.limit > PAGE_SIZE {
            return Err(RecipeError::InvalidField("replay_limit"));
        }
        crate::retained::check_identity_range(
            self.operation,
            self.first_publication,
            u64::from(self.limit),
        )
    }

    /// Appends the canonical kind-29 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    /// Decodes a canonical kind-29 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8]) -> Result<Self, RecipeError> {
        decode_whole(bytes, Self::decode, Self::check)
    }

    pub fn encode(&self, out: &mut impl Sink) {
        out.push(KIND_REPLAY_PAGE);
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.session.to_be_bytes());
        out.extend_from_slice(&self.session_revision.to_be_bytes());
        out.extend_from_slice(&self.cutoff.to_be_bytes());
        out.push(self.change);
        out.extend_from_slice(&self.first_publication.to_be_bytes());
        out.extend_from_slice(&self.limit.to_be_bytes());
        self.observed.encode(out);
    }

    pub fn decode(r: &mut Reader<'_>) -> Result<Self, RecipeError> {
        Ok(Self {
            operation: r.operation()?,
            session: SessionId::new(r.u64()?),
            session_revision: Revision::new(r.u64()?),
            cutoff: Revision::new(r.u64()?),
            change: r.u8()?,
            first_publication: PublicationId::from_be_slice(r.take(32)?)
                .map_err(|_| RecipeError::Truncated)?,
            limit: r.u16()?,
            observed: MessageTime::decode(r)?,
        })
    }
}
