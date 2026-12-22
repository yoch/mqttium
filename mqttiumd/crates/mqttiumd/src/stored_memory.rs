//! What the stored messages may take, sized once at the start: a part of the
//! memory of the machine, or of its container's when that is lower, for a
//! store whose messages are in memory; a part of the file system that holds
//! it for a `durable` store.
use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};

use mqttiumd_store_api::ReadPhase;
use serde_json::json;

use crate::writer::{Failure, StorageMode, io_cause};

/// `mqttiumd_stored_messages_limit`: a percentage of what the machine has,
/// or a size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredMessagesLimit {
    Percent(u8),
    Bytes(u64),
}

/// The least size the setting accepts.
const LEAST: u64 = 1 << 20;

impl StoredMessagesLimit {
    pub const DEFAULT: Self = Self::Percent(25);
    /// What the setting accepts, for a refusal.
    pub const EXPECTED: &str =
        "a percentage from 1% to 100%, or a size of at least 1M, such as 25% or 2G";

    /// Reads `25%`, `1073741824`, `512M` or `2G` (`K`, `M`, `G` and `T` are
    /// powers of 1,024).
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let digits = text.trim_end_matches(|c: char| !c.is_ascii_digit());
        if !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let value: u64 = digits.parse().ok()?;
        let shift = match &text[digits.len()..] {
            "%" => {
                return u8::try_from(value)
                    .ok()
                    .filter(|percent| (1..=100).contains(percent))
                    .map(Self::Percent);
            }
            "" => 0,
            "K" => 10,
            "M" => 20,
            "G" => 30,
            "T" => 40,
            _ => return None,
        };
        value
            .checked_mul(1 << shift)
            .filter(|bytes| *bytes >= LEAST)
            .map(Self::Bytes)
    }
}

impl std::fmt::Display for StoredMessagesLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Percent(percent) => write!(f, "{percent}%"),
            Self::Bytes(bytes) => write!(f, "{bytes}"),
        }
    }
}

/// What holds the stored messages, and its size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Medium {
    name: &'static str,
    total: u64,
    /// What is free of it, where the start warns of too little.
    available: Option<u64>,
}

/// The size the stored messages may take in this run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sizing {
    limit: StoredMessagesLimit,
    medium: Option<Medium>,
    pub bytes: u64,
}

impl Sizing {
    /// Sizes `limit` for a store at `db` of `mode`.
    pub fn at_start(
        limit: StoredMessagesLimit,
        mode: StorageMode,
        db: &Path,
    ) -> Result<Self, Failure> {
        let medium = match mode {
            StorageMode::Durable => Some(
                file_system(db)
                    .map_err(|error| Failure::read(io_cause(error.kind()), ReadPhase::Open))?,
            ),
            StorageMode::Log | StorageMode::Volatile { .. } => memory(Path::new("/")),
        };
        Self::of(limit, medium).ok_or_else(|| Failure::plain("stored_messages_limit_unmeasured"))
    }

    /// `None`: a percentage of a size this machine does not tell.
    fn of(limit: StoredMessagesLimit, medium: Option<Medium>) -> Option<Self> {
        let bytes = match limit {
            StoredMessagesLimit::Bytes(bytes) => bytes,
            StoredMessagesLimit::Percent(percent) => {
                let total = u128::from(medium?.total);
                u64::try_from(total * u128::from(percent) / 100).ok()?
            }
        };
        Some(Self {
            limit,
            medium,
            bytes,
        })
    }

    /// The journal's record of the size. The bytes are texts: they pass the
    /// 32-bit integers of the journal.
    pub fn details(&self) -> serde_json::Value {
        let limits = crate::writer::limits(self.bytes);
        let mut details = json!({
            "setting": self.limit.to_string(),
            "stored_bytes": limits.stored_bytes.to_string(),
            "retained_bytes": limits.retained_bytes().to_string(),
            "will_bytes": limits.will_bytes().to_string(),
        });
        if let Some(medium) = self.medium {
            details["of"] = medium.name.into();
            details["total_bytes"] = medium.total.to_string().into();
            if let Some(available) = medium.available {
                details["available_bytes"] = available.to_string().into();
            }
        }
        details
    }

    /// The warning of a size its medium has no room for.
    #[must_use]
    pub fn warning(&self) -> Option<String> {
        let medium = self.medium?;
        let (room, what) = match medium.available {
            Some(available) => (available, "free"),
            None => (medium.total, "in all"),
        };
        (room < self.bytes).then(|| {
            format!(
                "the stored messages may take {} bytes (mqttiumd_stored_messages_limit {}), and the {} has {room} bytes {what}",
                self.bytes, self.limit, medium.name
            )
        })
    }
}

/// The file system of the store at `db`.
fn file_system(db: &Path) -> std::io::Result<Medium> {
    let directory = match db.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let stat = nix::sys::statvfs::statvfs(directory).map_err(std::io::Error::from)?;
    #[allow(clippy::useless_conversion)] // Their width differs between systems.
    let (fragment, blocks, available): (u64, u64, u64) = (
        stat.fragment_size().into(),
        stat.blocks().into(),
        stat.blocks_available().into(),
    );
    Ok(Medium {
        name: "file system",
        total: blocks.saturating_mul(fragment),
        available: Some(available.saturating_mul(fragment)),
    })
}

/// The memory of the machine under `root`, or that of its container when it
/// is lower; `None` where the system does not tell.
fn memory(root: &Path) -> Option<Medium> {
    let machine = std::fs::read_to_string(root.join("proc/meminfo"))
        .ok()
        .and_then(|text| {
            let line = text
                .lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))?;
            line.trim().strip_suffix("kB")?.trim().parse::<u64>().ok()
        })
        .and_then(|kib| kib.checked_mul(1024))
        .map(|total| Medium {
            name: "memory of the machine",
            total,
            available: None,
        })?;
    let container = container_memory(root).map(|total| Medium {
        name: "memory of the container",
        total,
        available: None,
    });
    Some(match container {
        Some(container) if container.total < machine.total => container,
        _ => machine,
    })
}

/// The lowest memory limit on the way from the control group of this process
/// to the root, version 2 then version 1. A container that sees the group's
/// path of its host finds its own limit at the root.
fn container_memory(root: &Path) -> Option<u64> {
    let groups = std::fs::read_to_string(root.join("proc/self/cgroup")).ok()?;
    let limits = groups.lines().filter_map(|line| {
        let mut fields = line.splitn(3, ':');
        let (_, controllers, path) = (fields.next()?, fields.next()?, fields.next()?);
        let (mount, file) = if controllers.is_empty() {
            ("sys/fs/cgroup", "memory.max")
        } else if controllers.split(',').any(|name| name == "memory") {
            ("sys/fs/cgroup/memory", "memory.limit_in_bytes")
        } else {
            return None;
        };
        let inside: PathBuf = Path::new(path)
            .components()
            .filter(|part| matches!(part, Component::Normal(_)))
            .collect();
        inside
            .ancestors()
            .filter_map(|group| limit_in(&root.join(mount).join(group), OsStr::new(file)))
            .min()
    });
    limits.min()
}

/// The limit a control group file gives, `None` for `max`.
fn limit_in(group: &Path, file: &OsStr) -> Option<u64> {
    std::fs::read_to_string(group.join(file))
        .ok()?
        .trim()
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_setting_reads_a_percentage_or_a_size() {
        use StoredMessagesLimit::{Bytes, Percent};
        for (text, value) in [
            ("25%", Some(Percent(25))),
            ("1%", Some(Percent(1))),
            ("100%", Some(Percent(100))),
            ("1M", Some(Bytes(1 << 20))),
            ("1048576", Some(Bytes(1 << 20))),
            ("2048K", Some(Bytes(2 << 20))),
            ("2G", Some(Bytes(2 << 30))),
            ("3T", Some(Bytes(3 << 40))),
            ("0%", None),
            ("101%", None),
            ("300%", None),
            ("-1%", None),
            ("+1M", None),
            ("1.5G", None),
            ("1023K", None),
            ("0", None),
            ("2g", None),
            ("2GB", None),
            ("2 G", None),
            ("%", None),
            ("G", None),
            ("", None),
            ("99999999999T", None),
            ("99999999999999999999", None),
        ] {
            assert_eq!(StoredMessagesLimit::parse(text), value, "{text:?}");
        }
    }

    /// A machine of `meminfo` KiB, whose files are `files`.
    fn machine(name: &str, kib: Option<u64>, files: &[(&str, &str)]) -> Option<Medium> {
        let root = std::env::temp_dir().join(format!(
            "mqttiumd-stored-memory-{name}-{}",
            std::process::id()
        ));
        let write = |path: &str, text: &str| {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        write("made", "");
        if let Some(kib) = kib {
            write(
                "proc/meminfo",
                &format!("MemTotal:       {kib} kB\nMemFree:  1 kB\n"),
            );
        }
        for (path, text) in files {
            write(path, text);
        }
        let medium = memory(&root);
        std::fs::remove_dir_all(root).unwrap();
        medium
    }

    #[test]
    fn the_memory_is_the_machines_or_its_containers_when_lower() {
        const GIB: u64 = 1 << 30;
        let kib = Some(8 * GIB / 1024);
        let machine_of = |total| {
            Some(Medium {
                name: "memory of the machine",
                total,
                available: None,
            })
        };
        let container_of = |total| {
            Some(Medium {
                name: "memory of the container",
                total,
                available: None,
            })
        };
        assert_eq!(machine("none", None, &[]), None);
        assert_eq!(machine("bare", kib, &[]), machine_of(8 * GIB));
        let v2 = ("proc/self/cgroup", "0::/a.slice/b.scope\n");
        assert_eq!(
            machine(
                "unlimited",
                kib,
                &[v2, ("sys/fs/cgroup/a.slice/b.scope/memory.max", "max\n")]
            ),
            machine_of(8 * GIB)
        );
        // The limit of a group above the process's own counts too.
        assert_eq!(
            machine(
                "v2",
                kib,
                &[
                    v2,
                    ("sys/fs/cgroup/a.slice/b.scope/memory.max", "4294967296\n"),
                    ("sys/fs/cgroup/a.slice/memory.max", "1073741824\n"),
                ]
            ),
            container_of(GIB)
        );
        // Above the memory of the machine it limits nothing.
        assert_eq!(
            machine(
                "wide",
                kib,
                &[
                    v2,
                    ("sys/fs/cgroup/a.slice/b.scope/memory.max", "17179869184\n"),
                ]
            ),
            machine_of(8 * GIB)
        );
        // A container of its own namespace, and one that sees its host's path.
        for (name, path) in [("inside", "0::/\n"), ("host", "0::/docker/0123\n")] {
            assert_eq!(
                machine(
                    name,
                    kib,
                    &[
                        ("proc/self/cgroup", path),
                        ("sys/fs/cgroup/memory.max", "536870912\n"),
                    ]
                ),
                container_of(GIB / 2)
            );
        }
        // Version 1, whose files of an unlimited group hold a huge number.
        let v1 = (
            "proc/self/cgroup",
            "5:cpu,cpuacct:/docker/01\n4:memory:/docker/01\n0::/system.slice\n",
        );
        assert_eq!(
            machine(
                "v1",
                kib,
                &[
                    v1,
                    ("sys/fs/cgroup/memory/memory.limit_in_bytes", "268435456\n"),
                ]
            ),
            container_of(GIB / 4)
        );
        assert_eq!(
            machine(
                "v1-unlimited",
                kib,
                &[
                    v1,
                    (
                        "sys/fs/cgroup/memory/docker/01/memory.limit_in_bytes",
                        "9223372036854771712\n"
                    ),
                ]
            ),
            machine_of(8 * GIB)
        );
    }

    #[test]
    fn a_percentage_is_of_the_medium_and_a_size_is_itself() {
        let medium = Medium {
            name: "file system",
            total: 1_000,
            available: Some(100),
        };
        let quarter = Sizing::of(StoredMessagesLimit::DEFAULT, Some(medium)).unwrap();
        assert_eq!(quarter.bytes, 250);
        assert!(quarter.warning().unwrap().contains("100 bytes free"));
        assert_eq!(
            quarter.details(),
            json!({
                "setting": "25%", "of": "file system", "total_bytes": "1000",
                "available_bytes": "100", "stored_bytes": "250",
                "retained_bytes": "125", "will_bytes": "31",
            })
        );
        let tenth = Sizing::of(StoredMessagesLimit::Percent(10), Some(medium)).unwrap();
        assert_eq!((tenth.bytes, tenth.warning()), (100, None));
        let given = Sizing::of(StoredMessagesLimit::Bytes(LEAST), None).unwrap();
        assert_eq!((given.bytes, given.warning()), (LEAST, None));
        assert_eq!(Sizing::of(StoredMessagesLimit::DEFAULT, None), None);
        let whole = Medium {
            total: u64::MAX,
            available: None,
            ..medium
        };
        let all = Sizing::of(StoredMessagesLimit::Percent(100), Some(whole)).unwrap();
        assert_eq!((all.bytes, all.warning()), (u64::MAX, None));
    }

    /// The file system the store is on is the one measured, whatever form
    /// its path has.
    #[test]
    fn a_durable_store_is_sized_by_its_file_system() {
        let directory = std::env::temp_dir();
        let of = |db: &Path| file_system(db).unwrap().total;
        assert!(of(&directory.join("store.sqlite")) > 0);
        assert!(of(Path::new("store.sqlite")) > 0);
        let missing = file_system(&directory.join("missing/store.sqlite"));
        assert_eq!(missing.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }
}
