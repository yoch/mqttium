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
use crate::packet::SharedBytes;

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

/// Serves the next messages of the replay of `filter` to `session`.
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
