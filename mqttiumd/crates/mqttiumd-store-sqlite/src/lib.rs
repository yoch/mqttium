//! The SQLite file of mqttiumd: the state of a store, in one database.
//!
//! The store itself is in memory (`mqttiumd-store-volatile`). This crate holds
//! what it keeps in a file:
//!
//! - the format: the tables (`schema`) and the codes of their values (`codec`);
//! - the writing of a whole state as a new file, which replaces the one before
//!   at once ([`save_state_atomic`]), or of its changes into the file that is
//!   there, in one transaction ([`StateFile`]);
//! - the reading of a file, every page and every row checked ([`StoredState`],
//!   [`inspect`]), and of the contents of its messages ([`StoredContents`]);
//! - the writer's lock ([`acquire_writer_lock`]);
//! - the change of the clients' policy of a stopped store ([`apply_policy`]).
//!
//! SQLite is the amalgamation compiled into the binding (DEM-011).

#![forbid(unsafe_code)]

mod changes;
mod codec;
mod contents;
mod counts;
mod error;
mod lease;
mod message_expiry;
mod meta;
mod policy_transition;
mod reader;
mod receipts;
mod retained;
mod routes;
mod schema;
mod security;
mod sessions;
mod snapshot;
mod stored_rows;
mod stored_state;
mod will;

pub use changes::{
    ChangedRows, Journal, StaleRow, StateFile, StoredContents, copy_state, undo_left_changes,
};
pub use error::OpenError;
pub use lease::{WriterLease, acquire_writer_lock, writer_lock_path};
pub use policy_transition::{
    PolicyInventory, PolicyMaintenanceError, PolicyTransition, PolicyTransitionPoint, apply_policy,
    inspect_policy, policy_output_path,
};
pub use schema::SCHEMA_VERSION;
pub use security::{SECURE_SCHEMA_VERSION, StoragePolicy};
pub use snapshot::{
    PreparedImage, StateMeta, StateRows, Written, prepare_state_image_in, remove_state_sidecars,
    save_state_atomic, sync_parent_dir,
};
pub use stored_rows::StoredRows;
pub use stored_state::{StoredState, inspect};

/// Has SQLite write its temporary files in the directory of `database`, for
/// every connection of this process.
///
/// Such a file has the rows of an index that is built, or pages that a
/// statement changes, as they were before it: contents of messages. By
/// default it is in a directory of the system, which may be full, or which a
/// confined service may not have.
///
/// SQLite has one such directory for the process, and wants it left alone
/// while a connection is used. So the program names it once, before it opens
/// its store, and no store does.
pub fn keep_temporary_files_beside(database: &std::path::Path) -> rusqlite::Result<()> {
    let directory = lease::parent_dir(database);
    let named = directory
        .to_str()
        .ok_or_else(|| rusqlite::Error::InvalidPath(directory.to_path_buf()))?;
    rusqlite::Connection::open_in_memory()?.pragma_update(None, "temp_store_directory", named)
}
