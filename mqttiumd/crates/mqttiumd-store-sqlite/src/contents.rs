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

/// Whether each publication that a copy or a retained value holds names its
/// content. The number of the contents is held against the accounts
/// ([`check_row_counts`]).
pub(crate) fn check_names(conn: &Connection) -> Result<(), Fault> {
    let lost: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM publications p \
         WHERE NOT EXISTS(SELECT 1 FROM payloads y WHERE y.number=p.content AND y.id=p.payload) \
         AND (EXISTS(SELECT 1 FROM obligations WHERE publication=p.id) \
         OR EXISTS(SELECT 1 FROM retained WHERE topic=p.topic AND publication=p.id)))",
        [],
        |row| row.get(0),
    )?;
    if lost { Err(Fault::Corrupt) } else { Ok(()) }
}
