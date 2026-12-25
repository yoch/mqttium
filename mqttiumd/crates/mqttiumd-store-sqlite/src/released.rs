//! The payloads whose references this transaction releases one copy at a
//! time, kept in memory until its commit.
//!
//! The copies of one message are often acknowledged in one group: the count is
//! read by the first, and written once.
//!
//! This is part of [`Meta`], which each command of a group works on a copy
//! of: a command that is undone alone loses the references it released with
//! the rest of its accounts. What reads or writes a count by itself calls
//! [`settle`](Released::settle) first; [`write_meta`] writes what is left.

use super::*;

/// The payloads kept at once. One more takes the place of the oldest, which
/// is written: messages acknowledged in turn cost no more than one by one.
const KEPT: usize = 4;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Released {
    kept: [Option<Held>; KEPT],
    /// The place given next.
    next: usize,
}

/// A payload that references are left to, and the last of its messages.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Held {
    /// The number of the content (`contents`).
    pub(crate) content: i64,
    pub(crate) payload: [u8; 32],
    pub(crate) refs: u64,
    pub(crate) length: u64,
    pub(crate) message: Message,
}

/// What the release of a copy reads of its message.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Message {
    pub(crate) id: [u8; 32],
    pub(crate) exactly_once: bool,
    pub(crate) retain: bool,
    pub(crate) expiring: bool,
    pub(crate) own_bytes: i64,
}

impl Released {
    /// The payload of the message `publication` and its references left:
    /// what is kept, or what the rows say.
    pub(crate) fn find(
        &self,
        conn: &Connection,
        publication: &[u8],
    ) -> Result<Option<Held>, Fault> {
        let mut kept = self.kept.iter().flatten();
        if let Some(held) = kept.find(|held| held.message.id == publication) {
            return Ok(Some(*held));
        }
        let Some((content, payload, message)) = read_message(conn, publication)? else {
            return Ok(None);
        };
        // The copies that replays made of one retained message have each a
        // publication, and share its payload.
        let mut kept = self.kept.iter().flatten();
        if let Some(held) =
            kept.find(|held| Some(held.content) == content && held.payload == payload)
        {
            return Ok(Some(Held { message, ..*held }));
        }
        let held = contents::held(conn, content, &payload)?;
        Ok(held.zip(content).map(|((refs, length), content)| Held {
            content,
            payload,
            refs,
            length,
            message,
        }))
    }

    /// Keeps the references left to a payload.
    pub(crate) fn keep(&mut self, conn: &Connection, held: Held) -> Result<(), Fault> {
        let mut kept = self.kept.iter_mut().flatten();
        if let Some(place) = kept.find(|kept| kept.content == held.content) {
            *place = held;
            return Ok(());
        }
        if let Some(oldest) = self.kept[self.next].replace(held) {
            contents::count(conn, oldest.content, oldest.refs)?;
        }
        self.next = (self.next + 1) % KEPT;
        Ok(())
    }

    /// The content `number` is deleted: nothing is left to write.
    pub(crate) fn forget(&mut self, number: i64) {
        for place in &mut self.kept {
            if place.is_some_and(|held| held.content == number) {
                *place = None;
            }
        }
    }

    /// Writes what is kept, for a statement that reads or writes a count.
    pub(crate) fn settle(&mut self, conn: &Connection) -> Result<(), Fault> {
        self.write(conn)?;
        *self = Self::default();
        Ok(())
    }

    /// Writes what is kept, before the commit.
    pub(crate) fn write(&self, conn: &Connection) -> Result<(), Fault> {
        self.kept
            .iter()
            .flatten()
            .try_for_each(|held| contents::count(conn, held.content, held.refs))
    }
}

/// The message `publication`, with the number and the identity of its content.
#[allow(clippy::type_complexity)]
fn read_message(
    conn: &Connection,
    publication: &[u8],
) -> Result<Option<(Option<i64>, [u8; 32], Message)>, Fault> {
    let mut statement = conn.prepare_cached(
        "SELECT payload, qos, retain, expiry_interval IS NOT NULL, \
         length(topic)+coalesce(length(properties),0), content \
         FROM publications WHERE id = ?1",
    )?;
    let mut rows = statement.query([publication])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let payload = reader::borrow_blob(row, 0, 32)?;
    Ok(Some((
        row.get(5)?,
        payload.try_into().map_err(|_| Corrupt)?,
        Message {
            id: publication.try_into().map_err(|_| Corrupt)?,
            exactly_once: row.get::<_, i64>(1)? == qos_code(Qos::ExactlyOnce),
            retain: row.get::<_, i64>(2)? != 0,
            expiring: row.get(3)?,
            own_bytes: row.get(4)?,
        },
    )))
}
