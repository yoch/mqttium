//! What never changes of the stored messages: in memory, or in the file alone.

use std::borrow::Cow;

use mqttiumd_contract::flat_map::shared::Walk;
use mqttiumd_contract::ids::{PayloadId, PublicationId};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_store_api::{ReadError, crc32c};

use mqttiumd_store_sqlite::StoredContents;

use crate::VolatileStore;
use crate::image::StateView;
#[cfg(feature = "log-write-points")]
use crate::messages::contents;
use crate::messages::{HeldContent, Message, Rest};

/// Where the messages are once a checkpoint wrote them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Contents {
    /// In memory, whole.
    InMemory,
    /// In the file, where what never changes of each, its topic, its
    /// properties and its content, is read when it is sent. The rows stay in
    /// memory with what ends a message.
    OnFile,
}

/// How many messages leave the memory after each commit, more than it stores:
/// those that arrive do not wait for those of a whole checkpoint.
const LEAVE_TOGETHER: usize = 2 * crate::LOG_MAX_GROUP;

impl StateView {
    /// The messages that the file lacked of this state. Each content that it
    /// lacked is that of one of them.
    pub(crate) fn brought(&self) -> Vec<PublicationId> {
        let ids = self.messages.iter_of(Walk::Changed).map(|(id, _)| id);
        ids.filter(|id| self.lacked(id)).collect()
    }
}

impl VolatileStore {
    /// The file holds these messages for good: they leave the memory, some
    /// after each commit.
    pub(crate) fn file_holds(&mut self, brought: Vec<PublicationId>) {
        self.leaving.append(&mut self.back);
        self.leaving.extend(brought);
    }

    /// What a replay copies of the retained messages it serves is in memory:
    /// read again where the file alone has it, once for all who ask for it
    /// until the next checkpoint.
    pub(crate) fn bring_back(&mut self, served: &[PublicationId]) -> Result<(), ReadError> {
        for &id in served {
            let Some(message) = self.messages.get(&id) else {
                continue;
            };
            if message.rest().is_none() {
                let rest = self.read_rest(id, message)?;
                let message = self.messages.unwritten().get_mut(&id);
                message.expect("read above").come_back(rest);
                self.back.push(id);
            }
        }
        Ok(())
    }

    /// Lets go some of the messages that the file holds.
    #[inline]
    pub(crate) fn let_some_go(&mut self) {
        if !self.leaving.is_empty() {
            self.let_go(LEAVE_TOGETHER);
        }
    }

    pub(crate) fn let_go(&mut self, most: usize) {
        let from = self.leaving.len().saturating_sub(most);
        for id in self.leaving.split_off(from) {
            self.leave_memory(id);
        }
        if self.leaving.is_empty() {
            self.leaving = Vec::new();
        }
    }

    /// The file holds the message `id` for good, unless it has gone: its
    /// content leaves the memory, with all that never changes of it.
    pub(crate) fn leave_memory(&mut self, id: PublicationId) {
        // A kept value has its topic too: `KeptValues` finds it by that.
        let has_topic = self.is_retained(id) || self.is_kept(id);
        let Some(message) = self.messages.unwritten().get_mut(&id) else {
            return;
        };
        if let Some(payload) = message.shared_payload(id)
            && let Some(shared) = self.shared.get_mut(&payload)
        {
            shared.bytes = None;
        }
        message.leave_memory(id, has_topic, self.claims.unwritten());
    }

    /// The contents in memory, those in the file alone, and the messages whose
    /// topic and properties are in memory.
    #[cfg(feature = "log-write-points")]
    pub(crate) fn held_and_filed(&self) -> (usize, usize, usize) {
        let (held, filed): (Vec<_>, Vec<_>) = contents(&self.messages, &self.shared, Walk::All)
            .partition(|(_, held)| held.bytes.is_some());
        let whole = self.messages.iter().filter(|(_, row)| row.rest().is_some());
        (held.len(), filed.len(), whole.count())
    }

    /// What is not in memory is read from this file.
    pub(crate) fn read_contents_from(&mut self, file: Option<StoredContents>) {
        self.filed = file;
    }

    /// What never changes of `message`, which is `id`.
    #[inline]
    pub(crate) fn rest_of<'a>(
        &self,
        id: PublicationId,
        message: &'a Message,
    ) -> Result<Cow<'a, Rest>, ReadError> {
        match message.rest() {
            Some(rest) => Ok(Cow::Borrowed(rest)),
            None => self.read_rest(id, message).map(Cow::Owned),
        }
    }

    #[cold]
    fn read_rest(&self, id: PublicationId, message: &Message) -> Result<Rest, ReadError> {
        let file = self.filed.as_ref().ok_or(ReadError::Unavailable)?;
        let row = file.publication(id)?;
        if row.own_bytes() != message.own_bytes() {
            return Err(ReadError::InvalidData);
        }
        Ok(Rest::of(id, &row))
    }

    /// The check of a content that is stored now. The log that has it leaves
    /// once a file has it too: a store without one needs none.
    #[inline]
    pub(crate) fn check_of(&self, bytes: &SharedBytes) -> u32 {
        if self.follows_file {
            crc32c(bytes.as_slice())
        } else {
            0
        }
    }

    /// The bytes of the content `id`.
    #[inline]
    pub(crate) fn bytes_of(
        &self,
        id: PayloadId,
        held: HeldContent<'_>,
    ) -> Result<SharedBytes, ReadError> {
        match held.bytes {
            Some(bytes) => Ok(bytes.clone()),
            None => self.read_bytes(id, held.number, held.length),
        }
    }

    #[cold]
    fn read_bytes(
        &self,
        id: PayloadId,
        number: u64,
        length: u32,
    ) -> Result<SharedBytes, ReadError> {
        let file = self.filed.as_ref().ok_or(ReadError::Unavailable)?;
        file.read(number, id, length as usize)
    }
}

#[cfg(test)]
mod tests;
