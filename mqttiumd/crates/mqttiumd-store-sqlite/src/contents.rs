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

use rusqlite::Connection;

use mqttiumd_contract::ids::PayloadId;
use mqttiumd_store_api::{Accounts, InventoryRows, PayloadSize, ReadBudget, ReadError};

use crate::codec::{Corrupt, u64_blob};
use crate::error::Fault;
use crate::reader;
use crate::stored_rows::{self, ReadPayload};

/// Writes how many hold the content `number`, over the count that is there.
///
/// An `UPDATE` would read the whole content, to make the row again around the
/// count. This writes eight bytes of the page where the row begins, in the
/// transaction under way as a statement does. It checks no constraint: the
/// length of a value cannot change this way, and is read here. The handle is
/// closed at once, so that no other change of the row finds it open.
pub(crate) fn count(conn: &Connection, number: i64, refs: u64) -> Result<(), Fault> {
    let mut place = conn.blob_open("main", "payloads", "refs", number, false)?;
    let refs = u64_blob(refs);
    if place.len() != refs.len() {
        return Err(Fault::Corrupt);
    }
    place.write_at(&refs, 0)?;
    place.close()?;
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::blob_u64;
    use crate::schema;
    use rusqlite::params;

    /// A table with one content, held three times.
    fn stored(bytes: &[u8]) -> (Connection, i64) {
        let conn = Connection::open_in_memory().expect("memory");
        conn.execute_batch(schema::TABLES).expect("tables");
        let number = conn
            .prepare("INSERT INTO payloads (id, refs, bytes) VALUES (?1, ?2, ?3)")
            .and_then(|mut add| add.insert(params![[7_u8; 32], u64_blob(3), bytes]))
            .expect("stored");
        (conn, number)
    }

    /// The count of a content is written over the one that is there: the savepoint
    /// and the transaction under way undo it, as they undo a statement.
    #[test]
    fn a_count_written_in_place_is_undone_with_what_holds_it() {
        let bytes = vec![9; 100_000];
        let (conn, number) = stored(&bytes);
        let held = || -> Option<u64> {
            let refs: Vec<u8> = conn
                .query_row("SELECT refs FROM payloads", [], |row| row.get(0))
                .expect("readable");
            blob_u64(&refs).ok()
        };
        let run = |sql| conn.execute_batch(sql).expect("run");
        let count = |refs| super::count(&conn, number, refs).expect("written");
        run("BEGIN; SAVEPOINT member");
        count(2);
        assert_eq!(held(), Some(2));
        run("ROLLBACK TO member");
        assert_eq!(held(), Some(3));
        count(u64::MAX);
        run("RELEASE member; COMMIT");
        assert_eq!(held(), Some(u64::MAX));
        run("BEGIN");
        count(1);
        run("ROLLBACK");
        assert_eq!(held(), Some(u64::MAX));
        let stored: Vec<u8> = conn
            .query_row("SELECT bytes FROM payloads", [], |row| row.get(0))
            .expect("read");
        assert_eq!(stored, bytes);
    }

    /// The place of a count has eight bytes, which the write itself does not
    /// check.
    #[test]
    fn a_count_is_never_written_where_none_fits() {
        let (conn, number) = stored(b"content");
        assert!(count(&conn, number + 1, 2).is_err());
        for refs in ["zeroblob(7)", "zeroblob(9)", "x''"] {
            conn.execute_batch(&format!(
                "PRAGMA ignore_check_constraints=ON; UPDATE payloads SET refs={refs}"
            ))
            .expect("damaged");
            assert!(matches!(count(&conn, number, 2), Err(Fault::Corrupt)));
        }
    }
}
