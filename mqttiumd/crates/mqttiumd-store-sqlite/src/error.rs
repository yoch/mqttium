//! Why a file is refused, and why a read of it stops.

use mqttiumd_store_api::{OverLimit, ReadError};

use crate::codec::Corrupt;
use crate::reader;

/// Why a file was not opened as a store.
#[derive(Debug)]
pub enum OpenError {
    /// `create` was given a file that already holds a database.
    NotEmpty,
    /// The schema version of the file is not this store's: an older or a
    /// future format, refused before anything is written.
    SchemaVersion(i64),
    /// The configured owner registry or authorization rules differ from disk.
    SecurityPolicyMismatch,
    /// The data set holds more than a limit asked for allows.
    OverLimit(OverLimit),
    /// The file names another format, or a durable value does not decode.
    Corrupt,
    /// The `.mlog` journal of a log store has a layout this build does not
    /// read: refused from its header, whose version this is, before anything
    /// is replayed or cut.
    UnsupportedLogFormat(u16),
    /// The log beside this image holds what the image does not: it is taken
    /// into it first. Refused before anything is written.
    LogHoldsMore,
    /// A bounded semantic read refused the file without exposing its value.
    Read(ReadError),
    /// `PRAGMA quick_check` found the file damaged: the first thing it names.
    Integrity(String),
    /// A setting read back is not the one that was set.
    Setting {
        name: &'static str,
        read_back: String,
    },
    Sql(rusqlite::Error),
    /// Another store holds the writer's lock of this file, in this
    /// process or another: refused at once, without waiting.
    WriterAlive,
    /// The lock file could not be opened, or the lock could not be asked
    /// for (not that it is held: that is `WriterAlive`).
    WriterLock(std::io::Error),
}

impl OpenError {
    /// Stable behaviour code, without parsing driver text or copying a value.
    #[must_use]
    pub fn read_error(&self) -> ReadError {
        match self {
            Self::Read(error) => *error,
            Self::Sql(error) => reader::sql_error(error),
            Self::WriterAlive => ReadError::Unavailable,
            Self::WriterLock(error) => reader::io_error(error),
            _ => ReadError::InvalidData,
        }
    }
}

impl From<rusqlite::Error> for OpenError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<Corrupt> for OpenError {
    fn from(_: Corrupt) -> Self {
        Self::Corrupt
    }
}

impl From<ReadError> for OpenError {
    fn from(error: ReadError) -> Self {
        Self::Read(error)
    }
}

impl From<Fault> for OpenError {
    fn from(fault: Fault) -> Self {
        Self::Read(fault.read_error())
    }
}

/// A read or a write of the file could not go on: an SQL error or a value that
/// does not decode.
#[derive(Debug)]
pub(crate) enum Fault {
    Sql(rusqlite::Error),
    Corrupt,
    Read(ReadError),
}

impl Fault {
    pub(crate) fn read_error(&self) -> ReadError {
        match self {
            Self::Sql(error) => reader::sql_error(error),
            Self::Corrupt => ReadError::InvalidData,
            Self::Read(error) => *error,
        }
    }
}

impl From<ReadError> for Fault {
    fn from(error: ReadError) -> Self {
        Self::Read(error)
    }
}

impl From<rusqlite::Error> for Fault {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sql(error)
    }
}

impl From<Corrupt> for Fault {
    fn from(_: Corrupt) -> Self {
        Self::Corrupt
    }
}
