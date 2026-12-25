//! The contents of the messages, each under a number that the rows of its
//! publications name.
//!
//! A search by a number compares numbers, and reads no row but the one it
//! finds. A table under an identity is one `WITHOUT ROWID`, in which SQLite
//! compares whole rows: it would read the bytes of each content it passes.
//!
//! SQLite gives the numbers, each one more than the greatest that is stored.
//! That of the last content is thus given again once it has left, and a
//! publication may outlive its content: at QoS 2 it waits for a PUBREL. So a
//! content has its identity beside its bytes, and who comes by the number
//! compares it, here and in each join. A name whose content has left finds
//! none, and never that of another message.

use super::*;

/// Stores `bytes`, the content `payload`, held `refs` times. Its number.
pub(crate) fn add(
    conn: &Connection,
    payload: &[u8; 32],
    refs: u64,
    bytes: &[u8],
) -> rusqlite::Result<i64> {
    conn.prepare_cached("INSERT INTO payloads (id, refs, bytes) VALUES (?1, ?2, ?3)")?
        .insert(params![payload, u64_blob(refs), bytes])
}

/// The references to the content `payload`, and its length. None without it
/// under this number.
pub(crate) fn held(
    conn: &Connection,
    number: Option<i64>,
    payload: &[u8; 32],
) -> Result<Option<(u64, u64)>, Fault> {
    let mut statement = conn
        .prepare_cached("SELECT refs, length(bytes) FROM payloads WHERE number = ?1 AND id = ?2")?;
    let mut rows = statement.query(params![number, payload])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let refs = blob_u64(reader::borrow_blob(row, 0, 8)?)?;
    let length = u64::try_from(row.get::<_, i64>(1)?).map_err(|_| Corrupt)?;
    Ok(Some((refs, length)))
}

#[cfg(test)]
thread_local! {
    static COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The counts this thread has written since the last call.
#[cfg(test)]
pub(crate) fn take_counts() -> usize {
    COUNTS.with(std::cell::Cell::take)
}

/// Writes how many hold the content `number`, over the count that is there.
///
/// An `UPDATE` would read the whole content, to make the row again around the
/// count. This writes eight bytes of the page where the row begins, in the
/// transaction under way as a statement does. It checks no constraint: the
/// length of a value cannot change this way, and is read here. The handle is
/// closed at once, so that no other change of the row finds it open.
pub(crate) fn count(conn: &Connection, number: i64, refs: u64) -> Result<(), Fault> {
    #[cfg(test)]
    COUNTS.with(|counts| counts.set(counts.get() + 1));
    let mut place = conn.blob_open("main", "payloads", "refs", number, false)?;
    let refs = u64_blob(refs);
    if place.len() != refs.len() {
        return Err(Fault::Corrupt);
    }
    place.write_at(&refs, 0)?;
    place.close()?;
    Ok(())
}

/// The content `number`, that nothing holds any more, leaves.
pub(crate) fn remove(conn: &Connection, number: i64) -> Result<(), Fault> {
    let removed = conn
        .prepare_cached("DELETE FROM payloads WHERE number = ?1")?
        .execute([number])?;
    if removed == 1 {
        Ok(())
    } else {
        Err(Fault::Corrupt)
    }
}

/// The contents of a file, from the one pass that a start makes over them. The
/// page of a row holds a content of up to 4 KB whole: when the file is longer than
/// the memory, each pass more is all of it read from the disk again.
pub(crate) struct Contents {
    /// The number, the identity and the length of each, by number: 48 bytes a
    /// content, for the time of the check.
    rows: Vec<(i64, PayloadId, u32)>,
    pub(crate) bytes: u64,
    pub(crate) longest: u64,
}

impl Contents {
    /// Every row, decoded without its bytes. `accounts` says how many there are,
    /// and how long together: another file is refused.
    pub(crate) fn read(conn: &Connection, accounts: &Accounts) -> Result<Self, Fault> {
        let most = InventoryRows::FORMAT.obligations;
        let counted = usize::try_from(accounts.payloads)
            .ok()
            .filter(|counted| *counted <= most)
            .ok_or(Fault::Read(ReadError::LimitExceeded))?;
        let (mut contents, mut bytes, mut longest) = (Vec::new(), 0u64, 0);
        contents
            .try_reserve_exact(counted)
            .map_err(|_| Fault::Read(ReadError::AllocationFailed))?;
        let mut statement = conn.prepare(PayloadSize::SELECT)?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            if contents.len() == counted {
                return Err(Fault::Corrupt);
            }
            let (id, size) = stored_rows::payload::<PayloadSize>(row, ReadBudget::complete())?;
            let length = u32::try_from(size.length).map_err(|_| Corrupt)?;
            contents.push((row.get("number")?, id, length));
            longest = longest.max(size.length);
            bytes = bytes.checked_add(size.length).ok_or(Corrupt)?;
        }
        if contents.len() != counted || bytes != accounts.payload_bytes.get() {
            return Err(Fault::Corrupt);
        }
        Ok(Self {
            rows: contents,
            bytes,
            longest,
        })
    }

    pub(crate) fn count(&self) -> usize {
        self.rows.len()
    }

    /// The length of the content that `row` names, by its number in the column
    /// `at` and its identity in the next.
    pub(crate) fn named(&self, row: &rusqlite::Row<'_>, at: usize) -> Result<Option<u64>, Fault> {
        let payload = PayloadId::from_be_slice(reader::borrow_blob(row, at + 1, 32)?)
            .map_err(|_| Fault::Corrupt)?;
        let Some(number) = row.get::<_, Option<i64>>(at)? else {
            return Ok(None);
        };
        let found = self.rows.binary_search_by_key(&number, |row| row.0).ok();
        Ok(found
            .map(|at| self.rows[at])
            .filter(|(_, id, _)| *id == payload)
            .map(|(_, _, length)| u64::from(length)))
    }

    /// Whether each publication that a copy holds names its content. That of a
    /// retained value is looked at as these are counted (`counts::retained`).
    pub(crate) fn check_names(&self, conn: &Connection) -> Result<(), Fault> {
        let mut statement = conn.prepare("SELECT content,payload,id FROM publications")?;
        let mut held =
            conn.prepare("SELECT EXISTS(SELECT 1 FROM obligations WHERE publication=?1)")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            if self.named(row, 0)?.is_none()
                && held.query_row([reader::borrow_blob(row, 2, 32)?], |row| row.get(0))?
            {
                return Err(Fault::Corrupt);
            }
        }
        Ok(())
    }
}
