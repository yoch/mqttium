//! Where the state of the broker is kept.

use super::*;

fn is_plain_filename(name: &str) -> bool {
    if name.is_empty() || name.contains('/') || name.contains('\\') {
        return false;
    }
    let mut components = Path::new(name).components();
    matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none()
}

/// Persistence and storage directives. Whether `directive` belongs to this family.
pub(super) fn directive_storage(acc: &mut Accumulator, line: &Line<'_>) -> bool {
    let Line {
        directive, rest, ..
    } = *line;
    match directive {
        // Two names of one setting, as in Mosquitto.
        "persistence" | "retained_persistence" => match parse_bool(rest) {
            Some(true) => {
                acc.persistence = Some(true);
                acc.translated(
                    line,
                    "CFG-006: mapped to Durable SQLite WAL mode (per-commit \
                     fsync/group-commit; stronger durability and different cost \
                     profile than Mosquitto periodic snapshots)",
                );
            }
            Some(false) => {
                acc.persistence = Some(false);
                acc.translated(
                    line,
                    "DUR-001: mapped to pure in-memory Volatile mode (no disk \
                     reads, no snapshots; ignores `autosave_interval` and existing \
                     DB files)",
                );
            }
            None => acc.refused(line, format!("{directive} expects `true` or `false`")),
        },
        "persistence_location" => {
            let dir = line.file(rest);
            acc.persistence_location = Some(dir.clone());
            acc.translated(
                line,
                format!(
                    "SQLite database directory set to {} (uses mqttiumd schema, not mosquitto.db)",
                    dir.display()
                ),
            );
        }
        "persistence_file" => {
            if !is_plain_filename(rest) {
                acc.refused(
                    line,
                    "persistence_file must be a plain filename without path separators",
                );
            } else {
                acc.persistence_file = Some(rest.to_owned());
                acc.translated(
                    line,
                    format!(
                        "the store is `{rest}{STORE_SUFFIX}`; a Mosquitto \
                         `{rest}` there is never opened"
                    ),
                );
            }
        }
        "autosave_interval" => match rest.parse::<u64>() {
            Ok(secs) if secs <= 86_400 => {
                acc.autosave_interval = Some(secs);
                acc.translated(
                    line,
                    "CFG-006: not a proven loss bound; inactive when `persistence \
                     false`, ignored in Durable mode (which commits per \
                     transaction), and mapped to periodic atomic SQLite snapshot \
                     interval when `mqttiumd_storage_mode volatile` is enabled \
                     without `persistence false`",
                );
            }
            _ => acc.refused(
                line,
                "autosave_interval must be an integer 0..=86400 seconds",
            ),
        },
        // Explicit native mqttiumd extension directives:
        "mqttiumd_db" => {
            let p = line.file(rest);
            acc.explicit_db = Some(p.clone());
            acc.same(
                line,
                format!("native SQLite database path: {}", p.display()),
            );
        }
        "mqttiumd_existing_db" => {
            if let Some(v) = acc.yes_or_no(line) {
                acc.require_existing_db = v;
                acc.same(line, format!("require_existing_db = {v}"));
            }
        }
        "mqttiumd_clock_trusted" => {
            if let Some(v) = acc.yes_or_no(line) {
                acc.settings.bounds.clock.trusted = v;
                acc.same(line, format!("clock_trusted = {v}"));
            }
        }
        "mqttiumd_storage_mode" => match rest {
            "durable" | "log" | "volatile" => {
                acc.explicit_storage_mode = Some(rest.to_owned());
                acc.same(line, format!("explicit storage mode `{rest}`"));
            }
            _ => acc.refused(
                line,
                "mqttiumd_storage_mode expects `durable`, `log`, or `volatile`",
            ),
        },
        "mqttiumd_snapshot_interval" => match rest.parse::<u64>() {
            Ok(secs) if secs <= 86_400 => {
                acc.explicit_snapshot_interval = Some(secs);
                acc.same(line, format!("volatile snapshot interval = {secs}s"));
            }
            _ => acc.refused(line, "mqttiumd_snapshot_interval expects 0..=86400 seconds"),
        },
        _ => return false,
    }
    true
}

/// The storage mode (CFG-006, DUR-001, DUR-002) and the database path.
pub(super) fn resolve_storage(acc: &mut Accumulator) -> (StorageMode, Option<PathBuf>) {
    let storage_mode = match (acc.explicit_storage_mode.as_deref(), acc.persistence) {
        (Some("durable"), Some(false)) => {
            acc.errors.push(
                "CFG-006: `persistence false` conflicts with `mqttiumd_storage_mode durable`"
                    .to_owned(),
            );
            StorageMode::Durable
        }
        (Some("log"), Some(false)) => {
            acc.errors.push(
                "CFG-006: `persistence false` conflicts with `mqttiumd_storage_mode log`"
                    .to_owned(),
            );
            StorageMode::Log
        }
        (Some("log"), _) => {
            if acc.explicit_snapshot_interval.is_some() {
                acc.errors.push(
                    "mqttiumd_snapshot_interval requires `mqttiumd_storage_mode volatile`"
                        .to_owned(),
                );
            }
            StorageMode::Log
        }
        // No `persistence` line and nothing else naming a store: Mosquitto's
        // default, `persistence false`, the store in memory.
        (None, None)
            if acc.explicit_db.is_none()
                && !acc.require_existing_db
                && acc.explicit_snapshot_interval.is_none() =>
        {
            StorageMode::Volatile {
                snapshot_interval: None,
            }
        }
        (Some("durable"), _) | (None, None | Some(true)) => {
            if acc.explicit_snapshot_interval.is_some() {
                acc.errors.push(
                    "mqttiumd_snapshot_interval requires `mqttiumd_storage_mode volatile`"
                        .to_owned(),
                );
            }
            StorageMode::Durable
        }
        (_, Some(false)) => {
            if acc.explicit_snapshot_interval.is_some_and(|secs| secs > 0) {
                acc.errors.push(
                    "CFG-006: `persistence false` disables disk persistence and \
                     conflicts with non-zero `mqttiumd_snapshot_interval`"
                        .to_owned(),
                );
            }
            if acc.require_existing_db {
                acc.errors.push(
                    "CFG-006: `persistence false` disables disk persistence and \
                     conflicts with `mqttiumd_existing_db true`"
                        .to_owned(),
                );
            }
            StorageMode::Volatile {
                snapshot_interval: None,
            }
        }
        (Some("volatile"), _) => {
            let secs = acc.explicit_snapshot_interval.or(acc.autosave_interval);
            let snapshot_interval = match secs {
                None | Some(0) => None,
                Some(n) => Some(Duration::from_secs(n)),
            };
            StorageMode::Volatile { snapshot_interval }
        }
        (Some(_), _) => StorageMode::Durable,
    };

    // Resolve database path.
    let db = if let Some(explicit) = acc.explicit_db.clone() {
        Some(explicit)
    } else if acc.persistence_location.is_some()
        || acc.persistence_file.is_some()
        || acc.persistence == Some(true)
    {
        // One name: `mqttiumd.sqlite`, or `persistence_file` with the
        // store's suffix, in `persistence_location` or, without one, in the
        // working directory, as Mosquitto places its file.
        let file = acc.persistence_file.as_deref().map_or_else(
            || "mqttiumd.sqlite".to_owned(),
            |name| format!("{name}{STORE_SUFFIX}"),
        );
        Some(
            acc.persistence_location
                .as_ref()
                .map_or_else(|| PathBuf::from(&file), |dir| dir.join(&file)),
        )
    } else {
        None
    };
    // A Mosquitto database where Mosquitto would read it (its location, or
    // the working directory when persistence is on without one): never
    // opened.
    let mosquitto_dir = acc
        .persistence_location
        .clone()
        .or_else(|| (acc.persistence == Some(true)).then(|| PathBuf::from(".")));
    if let Some(dir) = &mosquitto_dir {
        let name = acc.persistence_file.as_deref().unwrap_or("mosquitto.db");
        let found = dir.join(name);
        if fs::symlink_metadata(&found).is_ok() {
            acc.warnings.push(format!(
                "a Mosquitto database was found at {} and is not read: nothing is imported from it",
                found.display()
            ));
            acc.settings.mosquitto_db = Some(found);
        }
    }
    (storage_mode, db)
}

/// What the store's file name adds to `persistence_file`: the store never
/// has the name of a Mosquitto database.
pub const STORE_SUFFIX: &str = ".mqttiumd.sqlite";

/// The names of a store's files beside its database `db`, as the stores
/// create them 0600: the database (the image of a volatile or log store),
/// its write-ahead and shared-memory files, the writer's lock and the log
/// store's log and next log.
const STORE_FILE_SUFFIXES: [&str; 6] = ["", "-wal", "-shm", ".writer-lock", ".mlog", ".mlog.next"];

/// What the start-up did to the store's existing files.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct StoreFileModes {
    /// Each file made 0600 again, with its former permission bits.
    pub tightened: Vec<(PathBuf, u32)>,
    /// A file others can read whose mode the broker could not change (it
    /// is not its owner): the warning, as for a password file.
    pub warnings: Vec<String>,
}

/// Makes 0600 again each existing file of the store at `db` whose mode is
/// wider, as Mosquitto makes `mosquitto.db` 0600 again at its next save.
/// Run as the user the broker runs as, before the store is opened. A file
/// it cannot change keeps its mode and, when others can read it, the
/// start-up warning.
#[must_use]
pub fn tighten_store_files(db: &Path) -> StoreFileModes {
    use std::os::unix::fs::PermissionsExt;
    let mut modes = StoreFileModes::default();
    for suffix in STORE_FILE_SUFFIXES {
        let mut name = db.as_os_str().to_os_string();
        name.push(suffix);
        let file = PathBuf::from(name);
        let Ok(meta) = fs::metadata(&file) else {
            continue;
        };
        let mode = meta.permissions().mode() & 0o7777;
        if !meta.is_file() || mode & !0o600 == 0 {
            continue;
        }
        if fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).is_ok() {
            modes.tightened.push((file, mode));
        } else if let Some(warning) = readable_by_others(&file) {
            modes.warnings.push(warning);
        }
    }
    modes
}

/// The warning for a credentials or access file any user may read, if it
/// is one (Mosquitto 2.1.4 warns for world-readable files only and starts).
pub(super) fn readable_by_others(file: &Path) -> Option<String> {
    use std::os::unix::fs::PermissionsExt;
    let mode = fs::metadata(file).ok()?.permissions().mode();
    (mode & 0o004 != 0).then(|| {
        format!(
            "{} has world readable permissions (mode {:04o}); to fix this, chmod 0600 it",
            file.display(),
            mode & 0o7777
        )
    })
}
