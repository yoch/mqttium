//! The files that a run writes: none may be another, and each can be written.
use super::*;

pub(super) fn normalize_path_for_collision(path: &std::path::Path) -> PathBuf {
    if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
        let dir = if parent.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            parent
        };
        if let Ok(canon) = std::fs::canonicalize(dir) {
            return canon.join(name);
        }
    }
    path.to_path_buf()
}

/// `path` with its longest existing ancestor resolved, every symbolic link
/// in it followed, and the rest of `path` appended: where the file would
/// be opened. Unchanged when no ancestor resolves or a component is `..`.
pub(super) fn resolve_for_collision(path: &std::path::Path) -> PathBuf {
    let mut rest = Vec::new();
    let mut current = path;
    loop {
        let probe = if current.as_os_str().is_empty() {
            std::path::Path::new(".")
        } else {
            current
        };
        if let Ok(mut resolved) = std::fs::canonicalize(probe) {
            for name in rest.iter().rev() {
                resolved.push(name);
            }
            return resolved;
        }
        match (current.parent(), current.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name);
                current = parent;
            }
            _ => return path.to_path_buf(),
        }
    }
}

pub(super) fn path_with_suffix(path: &std::path::Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

pub(super) fn paths_collide_with_db(events: &std::path::Path, db: &std::path::Path) -> bool {
    let ev = normalize_path_for_collision(events);
    let ev_prev = path_with_suffix(&ev, ".previous");
    let resolved = resolve_for_collision(events);
    let resolved_prev = path_with_suffix(&resolved, ".previous");
    let db_norm = normalize_path_for_collision(db);
    let db_paths = [
        db_norm.clone(),
        path_with_suffix(&db_norm, "-wal"),
        path_with_suffix(&db_norm, "-shm"),
        path_with_suffix(&db_norm, ".mlog"),
        path_with_suffix(&db_norm, ".mlog.next"),
        path_with_suffix(&db_norm, ".writer-lock"),
    ];
    if db_paths
        .iter()
        .any(|p| *p == ev || *p == ev_prev || *p == resolved || *p == resolved_prev)
    {
        return true;
    }
    // The temporary directory of the log store, and anything inside it:
    // the store owns it, refuses to open when it holds other files, and
    // removes the files there named like its temporaries. Reached through
    // a symbolic link as well: an ancestor of the path is resolved.
    let temp_dir = path_with_suffix(&db_norm, ".mqttiumd-tmp");
    events
        .ancestors()
        .filter(|a| !a.as_os_str().is_empty())
        .any(|a| normalize_path_for_collision(a) == temp_dir)
        || resolved.ancestors().any(|a| a == temp_dir)
}

/// What a file of the run is, for a refusal that names it, and whether
/// another file of the run may take its name.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    /// The store, or one of its side files: the journal is checked against
    /// it by `paths_collide_with_db`.
    Store,
    /// The journal or its previous segment.
    Journal,
    /// A file the run reads and never writes, or a Mosquitto database.
    Kept,
}

/// A file of the run (`protected_files`).
pub(super) struct Protected {
    pub(super) kind: Kind,
    pub(super) what: &'static str,
    pub(super) path: PathBuf,
}

/// The files of a run another file of it may not take the place of: the
/// store and its side files (when the store is on disk), the journal and
/// its previous segment, the password and access files, and a Mosquitto
/// database found where Mosquitto would read it.
pub(super) fn protected_files(config: &Config, store_on_disk: bool) -> Vec<Protected> {
    let mut files = Vec::new();
    let mut add = |kind, what, path: PathBuf| files.push(Protected { kind, what, path });
    if store_on_disk {
        add(Kind::Store, "the store", config.db.clone());
        for suffix in [
            "-wal",
            "-shm",
            ".mlog",
            ".mlog.next",
            ".writer-lock",
            ".mqttiumd-tmp",
        ] {
            add(
                Kind::Store,
                "a file of the store",
                path_with_suffix(&config.db, suffix),
            );
        }
    }
    if let Some(journal) = &config.events {
        add(Kind::Journal, "the journal", journal.clone());
        add(
            Kind::Journal,
            "the journal's previous segment",
            path_with_suffix(journal, ".previous"),
        );
    }
    for listener in &config.listeners {
        if let Some(path) = &listener.security.password_file {
            add(Kind::Kept, "the password file", path.clone());
        }
        if let Some(path) = &listener.security.acl_file {
            add(Kind::Kept, "the access file", path.clone());
        }
    }
    if let Some(found) = &config.settings.mosquitto_db {
        add(Kind::Kept, "the Mosquitto database", found.clone());
    }
    files
}

/// Whether `a` and `b` name one file: the same path once their directory
/// and their links are resolved, or the same existing file.
pub(super) fn same_file(a: &std::path::Path, b: &std::path::Path) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    let forms = |path| {
        [
            normalize_path_for_collision(path),
            resolve_for_collision(path),
        ]
    };
    let (a_forms, b_forms) = (forms(a), forms(b));
    a_forms.iter().any(|form| b_forms.contains(form))
        || matches!(
            (std::fs::metadata(a), std::fs::metadata(b)),
            (Ok(x), Ok(y)) if (x.dev(), x.ino()) == (y.dev(), y.ino())
        )
}

/// Whether `path` names `file`, or lies inside it (the store's temporary
/// directory).
pub(super) fn names(path: &std::path::Path, file: &Protected) -> bool {
    path.ancestors()
        .filter(|ancestor| !ancestor.as_os_str().is_empty())
        .any(|ancestor| same_file(ancestor, &file.path))
}

/// The paths a run must not write, decided before anything is written: the
/// `pid_file` may name no file of the run (`protected_files`); the journal,
/// either of its segments, no other one; and the store on disk, no file the
/// run keeps as it is. A collision refuses the start, naming both.
pub(super) fn check_written_paths(config: &Config, store_on_disk: bool) -> Result<(), Failure> {
    let files = protected_files(config, store_on_disk);
    let refuse = |what: &str, path: &std::path::Path, file: &Protected, code| {
        crate::console::err(format_args!(
            "mqttiumd: {what} {} is {} {}: name another path",
            path.display(),
            file.what,
            file.path.display()
        ));
        Err(Failure::plain(code))
    };
    if let Some(pid_file) = &config.settings.pid_file
        && let Some(file) = files.iter().find(|file| names(pid_file, file))
    {
        return refuse("pid_file", pid_file, file, "pid_file_refused");
    }
    if let Some(journal) = &config.events {
        if store_on_disk && paths_collide_with_db(journal, &config.db) {
            let store = &files[0];
            return refuse("the journal", journal, store, "events_db_path_collision");
        }
        for segment in [journal.clone(), path_with_suffix(journal, ".previous")] {
            if let Some(file) = files
                .iter()
                .find(|file| file.kind == Kind::Kept && names(&segment, file))
            {
                return refuse("the journal", &segment, file, "events_db_path_collision");
            }
        }
    }
    for store in files.iter().filter(|file| file.kind == Kind::Store) {
        if let Some(file) = files
            .iter()
            .find(|file| file.kind == Kind::Kept && names(&store.path, file))
        {
            return refuse(store.what, &store.path, file, "store_path_collision");
        }
    }
    Ok(())
}

/// Refuses the start when the folder of the store or of the journal is
/// missing, or when the account may not write there or in the file: the
/// operator needs the path. A device in the
/// place of the journal needs no folder.
pub(super) fn check_writable(config: &Config, store_on_disk: bool) -> Result<(), Failure> {
    use nix::unistd::{AccessFlags, access};
    let store = store_on_disk.then_some(("the store", &config.db));
    let journal = config.events.as_ref().map(|path| ("the journal", path));
    for (what, path) in store.into_iter().chain(journal) {
        if path.exists() && !path.is_file() {
            continue;
        }
        let folder = path
            .parent()
            .filter(|folder| !folder.as_os_str().is_empty());
        let folder = folder.unwrap_or(std::path::Path::new("."));
        let refused = access(folder, AccessFlags::W_OK | AccessFlags::X_OK).and_then(|()| {
            access(path, AccessFlags::W_OK).or_else(|error| match error {
                nix::errno::Errno::ENOENT => Ok(()),
                error => Err(error),
            })
        });
        if let Err(error) = refused {
            let (path, error) = (path.display(), std::io::Error::from(error));
            crate::console::err(format_args!(
                "mqttiumd: {what} {path} cannot be written: {error}"
            ));
            return Err(Failure {
                names: vec![("path", path.to_string()), ("error", error.to_string())],
                ..Failure::plain("file_not_writable")
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod collision_tests {
    use super::paths_collide_with_db;

    /// The events journal may take no name of the store, the second
    /// segment of a log rotation included.
    #[test]
    fn the_events_path_may_not_take_a_name_of_the_store() {
        let db = std::path::Path::new("store.db");
        for name in [
            "store.db",
            "store.db-wal",
            "store.db-shm",
            "store.db.mlog",
            "store.db.mlog.next",
            "store.db.writer-lock",
        ] {
            assert!(
                paths_collide_with_db(std::path::Path::new(name), db),
                "{name}"
            );
        }
        assert!(!paths_collide_with_db(
            std::path::Path::new("events.jsonl"),
            db
        ));
    }

    /// Nor may it lie inside the temporary directory of the log store,
    /// `<db>.mqttiumd-tmp`: the store owns that directory, refuses to open
    /// when it holds anything but its own files, and removes the files
    /// there whose names are its temporary names.
    #[test]
    fn the_events_path_may_not_lie_in_the_temporary_directory_of_the_store() {
        let db = std::path::Path::new("store.db");
        for name in [
            "store.db.mqttiumd-tmp",
            "store.db.mqttiumd-tmp/events.jsonl",
            "store.db.mqttiumd-tmp/snapshot.1.2.tmp",
            "store.db.mqttiumd-tmp/deeper/events.jsonl",
        ] {
            assert!(
                paths_collide_with_db(std::path::Path::new(name), db),
                "{name}"
            );
        }
        assert!(!paths_collide_with_db(
            std::path::Path::new("store.db.mqttiumd-tmp-other/events.jsonl"),
            db
        ));
    }

    /// Nor may it reach that directory through a symbolic link: an
    /// ancestor of the events path that is a link into it is resolved
    /// before it is compared.
    #[test]
    fn the_events_path_may_not_reach_the_temporary_directory_through_a_link() {
        let dir = std::env::temp_dir().join(format!("mqttiumd-events-link-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("store.db.mqttiumd-tmp")).unwrap();
        std::os::unix::fs::symlink("store.db.mqttiumd-tmp", dir.join("link")).unwrap();
        let db = dir.join("store.db");
        for name in ["link/events.jsonl", "link/deeper/events.jsonl", "link"] {
            assert!(paths_collide_with_db(&dir.join(name), &db), "{name}");
        }
        assert!(!paths_collide_with_db(&dir.join("events.jsonl"), &db));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
