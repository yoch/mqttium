//! The bytes of the stored messages: in memory, or in the file alone.

use mqttiumd_contract::ids::{PayloadId, PublicationId};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_store_api::ReadError;

use mqttiumd_store_sqlite::StoredContents;

use crate::VolatileStore;
use crate::image::StateView;

/// The content of a message. What counts it needs no byte of it.
#[derive(Clone, Debug)]
pub(crate) enum Content {
    Held(SharedBytes),
    /// The file holds it for good, this long.
    Filed(u32),
}

impl Content {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Held(bytes) => bytes.len(),
            Self::Filed(length) => *length as usize,
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) const fn held(&self) -> Option<&SharedBytes> {
        match self {
            Self::Held(bytes) => Some(bytes),
            Self::Filed(_) => None,
        }
    }
}

/// Where the bytes of the messages are once a checkpoint wrote them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Contents {
    /// In memory, as every row.
    InMemory,
    /// In the file alone, where each is read when it is needed. The rows stay
    /// in memory.
    OnFile,
}

/// A content that a checkpoint brought to the file.
#[derive(Debug)]
pub(crate) struct Brought {
    id: PayloadId,
    /// The publication whose inline row had it then.
    inline: Option<PublicationId>,
}

/// How many contents leave the memory after each commit, more than it stores:
/// the messages that arrive do not wait for those of a whole checkpoint.
const LEAVE_TOGETHER: usize = 2 * crate::LOG_MAX_GROUP;

impl StateView {
    /// The contents that the file lacked of this state.
    pub(crate) fn brought(&self) -> Vec<Brought> {
        let numbers = self.new_contents();
        let general = (self.payloads.iter()).filter(|(_, row)| numbers.is_past(&row.number));
        let general = general.map(|(id, _)| Brought { id, inline: None });
        let inline = (self.inline_live.iter())
            .filter(|(_, row)| numbers.is_past(&row.order_rev.get()))
            .map(|(publication, row)| Brought {
                id: row.payload_id,
                inline: Some(publication),
            });
        general.chain(inline).collect()
    }
}

impl VolatileStore {
    /// The file holds these for good: they leave the memory, some after each
    /// commit.
    pub(crate) fn file_holds(&mut self, brought: Vec<Brought>) {
        self.leaving.extend(brought);
    }

    /// Lets go some of the contents that the file holds.
    #[inline]
    pub(crate) fn let_some_go(&mut self) {
        if !self.leaving.is_empty() {
            self.let_go(LEAVE_TOGETHER);
        }
    }

    pub(crate) fn let_go(&mut self, most: usize) {
        let from = self.leaving.len().saturating_sub(most);
        for Brought { id, inline } in self.leaving.split_off(from) {
            // The row may have gone, or left the inline ones.
            let row = match self.payloads.unwritten().get_mut(&id) {
                Some(row) => &mut row.bytes,
                None => match inline.and_then(|id| self.inline_live.get_mut(&id)) {
                    Some(row) => &mut row.payload,
                    None => continue,
                },
            };
            if let Content::Held(bytes) = row
                && let Ok(length) = u32::try_from(bytes.len())
            {
                *row = Content::Filed(length);
            }
        }
        if self.leaving.is_empty() {
            self.leaving = Vec::new();
        }
    }

    #[cfg(feature = "log-write-points")]
    pub(crate) fn contents_held_and_filed(&self) -> (usize, usize) {
        let general = self.payloads.iter().map(|(_, row)| &row.bytes);
        let inline = self.inline_live.iter().map(|(_, row)| &row.payload);
        let (held, filed): (Vec<_>, Vec<_>) =
            (general.chain(inline)).partition(|content| content.held().is_some());
        (held.len(), filed.len())
    }

    /// The contents that are not in memory are read from this file.
    pub(crate) fn read_contents_from(&mut self, file: Option<StoredContents>) {
        self.filed = file;
    }

    /// The bytes of `content`, the one of `id`, which has this number in the
    /// file.
    #[inline]
    pub(crate) fn bytes_of(
        &self,
        id: PayloadId,
        number: u64,
        content: &Content,
    ) -> Result<SharedBytes, ReadError> {
        match content {
            Content::Held(bytes) => Ok(bytes.clone()),
            Content::Filed(length) => self.read_filed(id, number, *length),
        }
    }

    #[cold]
    fn read_filed(
        &self,
        id: PayloadId,
        number: u64,
        length: u32,
    ) -> Result<SharedBytes, ReadError> {
        let file = self.filed.as_ref().ok_or(ReadError::Unavailable)?;
        file.read(number, id, length as usize)
    }
}
