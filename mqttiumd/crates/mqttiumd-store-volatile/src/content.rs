//! The bytes of the stored messages: in memory, or in the file alone.

use mqttiumd_contract::ids::{PayloadId, PublicationId};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_store_api::ReadError;

use mqttiumd_store_sqlite::StoredContents;

use crate::VolatileStore;
use crate::image::StateView;
use crate::messages::HeldContent;
#[cfg(feature = "log-write-points")]
use crate::messages::contents;

/// The content of a message. What counts it needs no byte of it.
#[derive(Clone, Debug)]
pub(crate) enum Content {
    Held(SharedBytes),
    /// The file holds it for good, this long.
    Filed(u32),
    /// It is in the table of the shared contents, or nowhere any more.
    Apart,
}

impl Content {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Held(bytes) => bytes.len(),
            Self::Filed(length) => *length as usize,
            Self::Apart => 0,
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) const fn held(&self) -> Option<&SharedBytes> {
        match self {
            Self::Held(bytes) => Some(bytes),
            Self::Filed(_) | Self::Apart => None,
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
pub(crate) enum Brought {
    Own(PublicationId),
    Shared(PayloadId),
}

/// How many contents leave the memory after each commit, more than it stores:
/// the messages that arrive do not wait for those of a whole checkpoint.
const LEAVE_TOGETHER: usize = 2 * crate::LOG_MAX_GROUP;

impl StateView {
    /// The contents that the file lacked of this state.
    pub(crate) fn brought(&self) -> Vec<Brought> {
        let numbers = self.new_contents();
        let own = (self.messages.iter())
            .filter(|(_, row)| (row.own_content()).is_some_and(|own| numbers.is_past(&own.number)));
        let shared = (self.shared.iter()).filter(|(_, row)| numbers.is_past(&row.number));
        (own.map(|(id, _)| Brought::Own(id)))
            .chain(shared.map(|(id, _)| Brought::Shared(id)))
            .collect()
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
        for brought in self.leaving.split_off(from) {
            // The row may have gone.
            let content = match brought {
                Brought::Own(id) => {
                    (self.messages.unwritten().get_mut(&id)).map(|row| &mut row.content)
                }
                Brought::Shared(id) => {
                    (self.shared.unwritten().get_mut(&id)).map(|row| &mut row.content)
                }
            };
            if let Some(content) = content
                && let Content::Held(bytes) = content
                && let Ok(length) = u32::try_from(bytes.len())
            {
                *content = Content::Filed(length);
            }
        }
        if self.leaving.is_empty() {
            self.leaving = Vec::new();
        }
    }

    #[cfg(feature = "log-write-points")]
    pub(crate) fn contents_held_and_filed(&self) -> (usize, usize) {
        let (held, filed): (Vec<_>, Vec<_>) = contents(&self.messages, &self.shared)
            .partition(|(_, held)| held.content.held().is_some());
        (held.len(), filed.len())
    }

    /// The contents that are not in memory are read from this file.
    pub(crate) fn read_contents_from(&mut self, file: Option<StoredContents>) {
        self.filed = file;
    }

    /// The bytes of the content `id`.
    #[inline]
    pub(crate) fn bytes_of(
        &self,
        id: PayloadId,
        held: HeldContent<'_>,
    ) -> Result<SharedBytes, ReadError> {
        match held.content {
            Content::Held(bytes) => Ok(bytes.clone()),
            Content::Filed(length) => self.read_filed(id, held.number, *length),
            Content::Apart => Err(ReadError::InvalidData),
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
