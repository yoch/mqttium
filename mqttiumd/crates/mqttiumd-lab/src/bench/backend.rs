//! The durable store a campaign runs on.
//!
//! The runner drives any `DurableStore` through the store adapter of lot
//! L2. What differs between backends is outside the process under test:
//! how a data set is created, what survives a crash and how the next
//! start-up reopens it, how the inspector reads the durable state without
//! the broker, and what the manifest must say about the engine. A backend
//! states those four things and nothing else.

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};

use mqttiumd_contract::command::Command;
use mqttiumd_contract::ids::StoreIncarnation;
use mqttiumd_store_api::{Applied, ReadError};
use mqttiumd_store_sqlite::SqliteStore;
use mqttiumd_store_volatile::{Contents, LOG_MAX_GROUP, LOG_WRITE_POINTS_ENABLED, LogStore};

use crate::store::adapter::ApplyGroup;
use crate::store::durable::{DurableState, DurableStore, Limits, MemoryStore};

/// A durable store the runner can play a campaign on.
pub trait Backend {
    type Store: DurableStore;

    /// The name of the backend in the trace header, the snapshots and
    /// the run manifest. The contracts know two: `sim-store`, and `sqlite`
    /// for a store in a file.
    fn name(&self) -> &'static str;

    /// A new, empty data set: no session, no epoch open.
    fn create(
        &mut self,
        incarnation: StoreIncarnation,
        limits: Limits,
    ) -> Result<Self::Store, ReadError>;

    /// What a crash of the process under test leaves, reopened for the
    /// next start-up: the durable state and nothing else.
    fn reopen_after_crash(&mut self, store: Self::Store) -> Result<Self::Store, ReadError>;

    /// The durable state, read independently of the broker.
    /// `store` is the store of the process when it runs in the process of
    /// the supervisor, `None` when it runs in a child or does not run.
    fn inspect(&self, store: Option<&Self::Store>) -> Result<DurableState, ReadError>;

    /// What the campaign states about the engine: for the log store the
    /// exact version of SQLite, its compile options and the settings of the
    /// file read back (DEM-011).
    fn describe(&self) -> Value;

    /// What a crash is on this backend, for the coverage of a campaign.
    fn crash(&self) -> &'static str;

    /// How the writer of this backend commits several commands together
    /// and the most it takes at once (record 0045). `None`: each command
    /// is a transaction of its own.
    fn group_commit(&self) -> Option<(ApplyGroup<Self::Store>, usize)> {
        None
    }

    /// The name a campaign is asked for and replayed by, where the name of
    /// the contracts does not tell the engine or the mode of its writer.
    fn requested_as(&self) -> &'static str {
        self.name()
    }
}

/// The deterministic store of the bench, in memory (lot L2).
#[derive(Clone, Copy, Debug, Default)]
pub struct Memory;

impl Backend for Memory {
    type Store = MemoryStore;

    fn name(&self) -> &'static str {
        "sim-store"
    }

    fn create(
        &mut self,
        incarnation: StoreIncarnation,
        limits: Limits,
    ) -> Result<MemoryStore, ReadError> {
        Ok(MemoryStore::create(incarnation, limits))
    }

    fn reopen_after_crash(&mut self, store: MemoryStore) -> Result<MemoryStore, ReadError> {
        Ok(MemoryStore::reopen(store.snapshot()?))
    }

    fn inspect(&self, store: Option<&MemoryStore>) -> Result<DurableState, ReadError> {
        store.ok_or(ReadError::Unavailable)?.snapshot()
    }

    fn describe(&self) -> Value {
        json!({"engine": "the deterministic store of the bench, in memory"})
    }

    fn crash(&self) -> &'static str {
        "simulated: the process under test is dropped and its store reopened from its durable state, in the same operating-system process"
    }
}

/// How the inspector of the log store reads the durable state.
const INSPECTOR: &str = "LogStore::inspect: what a start would find, read from copies of the file and of its log; neither is changed; never the writer's store";

/// The settings of the engine read back once `store` was opened at `path`, as
/// the manifest records them and as a child process reports them at its
/// start-up for the supervisor to compare. The file is asked through a
/// connection of its own, opened read-only.
pub fn log_settings(store: &LogStore, path: &Path) -> Result<Value, ReadError> {
    let file = file_settings(path).map_err(|_| ReadError::Unavailable)?;
    let checkpoint_bytes = store.checkpoint_bytes();
    Ok(json!({
        "engine": "log",
        "contents": "in the file, once a checkpoint wrote them",
        "commit": "a frame of the log, synced before the answer",
        "sqlite_version": file.sqlite_version,
        "compile_options": file.compile_options,
        "journal_mode": file.journal_mode,
        "user_version": file.user_version,
        "page_size": file.page_size,
        "checkpoint_bytes": checkpoint_bytes,
        "kill_points": LOG_WRITE_POINTS_ENABLED,
        "checkpoint_policy": if checkpoint_bytes == u64::MAX {
            "disabled-while-kill-hook-armed"
        } else {
            "the log reached checkpoint_bytes"
        },
        "read_back": "at each opening",
    }))
}

struct FileSettings {
    sqlite_version: String,
    compile_options: Vec<String>,
    journal_mode: String,
    user_version: i64,
    page_size: i64,
}

fn file_settings(path: &Path) -> rusqlite::Result<FileSettings> {
    let file = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let options = file
        .prepare("PRAGMA compile_options")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(FileSettings {
        sqlite_version: file.query_row("SELECT sqlite_version()", [], |row| row.get(0))?,
        compile_options: options,
        journal_mode: file.query_row("PRAGMA journal_mode", [], |row| row.get(0))?,
        user_version: file.query_row("PRAGMA user_version", [], |row| row.get(0))?,
        page_size: file.query_row("PRAGMA page_size", [], |row| row.get(0))?,
    })
}

/// Opens the store that a run left at `path`, under the limits it had.
pub fn open_log(path: &Path) -> Result<LogStore, ReadError> {
    let limits = SqliteStore::inspect(path)?.limits;
    // Never used: the store exists.
    let incarnation = StoreIncarnation::new(1);
    LogStore::open_with_contents(path, incarnation, limits, None, true, Contents::OnFile)
        .map_err(|error| error.read_error())
}

/// The store of the product, in one file of the campaign and its log. The
/// contents of the messages are kept in the file, as `durable` does.
#[derive(Clone, Debug)]
pub struct Log {
    /// The file of the data set.
    pub path: PathBuf,
    /// The settings read back at the last opening.
    settings: Option<Value>,
    /// Whether the writer commits the commands waiting together in one
    /// frame (`LogStore::apply_group`, record 0045).
    grouped: bool,
}

/// The name a campaign on the log store is asked for by.
pub const LOG: &str = "log";

/// The name of the log store whose writer commits in groups: the engine and
/// the files are the same.
pub const LOG_GROUP: &str = "log-group";

/// What the campaign of a grouped writer says of its commits.
pub const GROUP_COMMIT: &str = "groups (record 0045): the action that moves a command into the writer takes with it the consecutive Persist commands waiting in the transit of the store adapter that no fault holds, and LogStore::apply_group commits them in one frame; the evidence of each member is recorded after that call returned, every commit before any result";

/// `LogStore::apply_group` as the store adapter calls it. A group the
/// store refuses is answered by no member: the adapter then stops.
fn apply_group(store: &mut LogStore, commands: &[&Command]) -> Vec<Applied> {
    store.apply_group(commands).unwrap_or_default()
}

impl Log {
    /// The store of a campaign, in `path`, which does not exist yet.
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            settings: None,
            grouped: false,
        }
    }

    /// The same store, with a writer that commits in groups.
    #[must_use]
    pub fn grouped(path: PathBuf) -> Self {
        Self {
            grouped: true,
            ..Self::new(path)
        }
    }

    fn remembered(&mut self, store: LogStore) -> Result<LogStore, ReadError> {
        self.settings = Some(log_settings(&store, &self.path)?);
        Ok(store)
    }
}

impl Backend for Log {
    type Store = LogStore;

    fn name(&self) -> &'static str {
        "sqlite"
    }

    fn create(
        &mut self,
        incarnation: StoreIncarnation,
        limits: Limits,
    ) -> Result<LogStore, ReadError> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| match error.kind() {
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound => {
                    ReadError::Unavailable
                }
                _ => ReadError::Io,
            })?;
        }
        let contents = Contents::OnFile;
        let store =
            LogStore::open_with_contents(&self.path, incarnation, limits, None, false, contents)
                .map_err(|error| error.read_error())?;
        self.remembered(store)
    }

    fn reopen_after_crash(&mut self, store: LogStore) -> Result<LogStore, ReadError> {
        // What is in memory goes with the process; the next start-up opens
        // the same files and finds what the engine made durable.
        drop(store);
        let store = open_log(&self.path)?;
        self.remembered(store)
    }

    fn inspect(&self, _store: Option<&LogStore>) -> Result<DurableState, ReadError> {
        LogStore::inspect(&self.path).map_err(|error| error.read_error())
    }

    fn describe(&self) -> Value {
        let mut settings = self.settings.clone().unwrap_or(Value::Null);
        if let Some(settings) = settings.as_object_mut() {
            settings.insert("inspector".to_owned(), json!(INSPECTOR));
        }
        settings
    }

    fn crash(&self) -> &'static str {
        "simulated: the store adapter and its store are dropped and the same files are opened again, in the same operating-system process; no process is killed"
    }

    fn group_commit(&self) -> Option<(ApplyGroup<LogStore>, usize)> {
        self.grouped
            .then_some((apply_group as ApplyGroup<LogStore>, LOG_MAX_GROUP))
    }

    fn requested_as(&self) -> &'static str {
        if self.grouped { LOG_GROUP } else { LOG }
    }
}
