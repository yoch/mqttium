//! What the stored messages, those of the sessions that end with their
//! connection, and the messages in transit may take, sized once at the start: a
//! part of the memory of the machine, or of its container's when that is lower;
//! for the stored messages of a `durable` store, a part of the file system that
//! holds it.
use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use mqttiumd_store_api::{OverLimit, ReadError, RunLimits};
use serde_json::json;

use crate::capacities::{Capacities, Written};

/// Storage durability profile chosen explicitly by the operator (ADR 0052,
/// ARC-020, DUR-001, DUR-002). Defaults to `Durable`; never degrades silently.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageMode {
    /// Each group of changes is appended to a log (`.mlog`) and synced before
    /// its reply. The rows are in memory; checkpoints bring what changed into
    /// the SQLite file, where the contents of the messages are read from then
    /// on.
    #[default]
    Durable,
    /// As `Durable`, with the contents of the messages in memory too.
    Log,
    /// Indexed in-memory `VolatileStore` with optional periodic atomic SQLite
    /// snapshots. Never implicitly substitutes for `Durable`.
    Volatile {
        /// Periodic atomic snapshot interval; `None` disables snapshots (pure RAM).
        snapshot_interval: Option<Duration>,
    },
}

impl StorageMode {
    #[must_use]
    pub const fn mode_name(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::Log => "log",
            Self::Volatile { .. } => "volatile",
        }
    }

    /// Whether a run in this mode writes a store on the disk.
    #[must_use]
    pub const fn on_disk(self) -> bool {
        !matches!(
            self,
            Self::Volatile {
                snapshot_interval: None
            }
        )
    }

    #[must_use]
    pub const fn durability_guarantee(self) -> &'static str {
        match self {
            Self::Durable | Self::Log => "per_commit_fdatasync_append_log",
            Self::Volatile {
                snapshot_interval: Some(_),
            } => "periodic_atomic_snapshot",
            Self::Volatile {
                snapshot_interval: None,
            } => "none_in_memory_only",
        }
    }

    #[must_use]
    pub const fn snapshot_interval_secs(self) -> u64 {
        match self {
            Self::Durable | Self::Log => 0,
            Self::Volatile { snapshot_interval } => match snapshot_interval {
                Some(duration) => duration.as_secs(),
                None => 0,
            },
        }
    }
}

/// `mqttiumd_stored_messages_limit`, `mqttiumd_clean_session_messages_limit` and
/// `mqttiumd_transit_messages_limit`: a percentage of what the machine has, or a
/// size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeSetting {
    Percent(u8),
    Bytes(u64),
}

/// The least size the setting accepts.
const LEAST: u64 = 1 << 20;

/// What the stored messages may take without the setting, where the system
/// does not tell the size it is a part of.
const UNMEASURED: SizeSetting = SizeSetting::Bytes(256 << 20);

impl SizeSetting {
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

    /// The bytes it gives. An error: a percentage was asked of a size the
    /// system does not tell.
    fn bytes(self, medium: Result<Medium, ReadError>) -> Result<u64, ReadError> {
        match self {
            Self::Bytes(bytes) => Ok(bytes),
            Self::Percent(percent) => {
                let part = u128::from(medium?.total) * u128::from(percent) / 100;
                u64::try_from(part).map_err(|_| ReadError::LimitExceeded)
            }
        }
    }
}

impl std::fmt::Display for SizeSetting {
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
    /// What is free of it or holds the store already, where the start warns
    /// of too little.
    available: Option<u64>,
}

impl Medium {
    fn tells(&self, details: &mut serde_json::Value) {
        details["of"] = self.name.into();
        details["total_bytes"] = self.total.to_string().into();
    }
}

/// The part of the memory that `setting` gives; without it `percent`, or the
/// `least`, or `not_told` where the system does not tell its memory. An error: a
/// percentage was asked of a size the system does not tell.
fn part_of(
    memory: Option<Medium>,
    setting: Option<SizeSetting>,
    percent: u8,
    (least, not_told): (u64, u64),
) -> Result<u64, ReadError> {
    let told = memory.ok_or(ReadError::Unavailable);
    match setting {
        Some(written) => written.bytes(told),
        None => Ok(
            (SizeSetting::Percent(percent).bytes(told)).map_or(not_told, |part| part.max(least))
        ),
    }
}

/// The size the stored messages may take in this run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sizing {
    limit: SizeSetting,
    medium: Option<Medium>,
    /// All that the setting gives.
    pub bytes: u64,
    /// Whether the configuration does not give the bytes themselves.
    calculated: bool,
    /// The most that the Wills may take where they are in memory and `bytes`
    /// is not of it.
    wills: Option<u64>,
}

impl Sizing {
    /// Sizes `setting`, if there is one, for a store at `db` of `mode`. An
    /// error: a percentage was asked of a size the system does not tell.
    pub fn at_start(
        setting: Option<SizeSetting>,
        mode: StorageMode,
        db: &Path,
    ) -> Result<Self, ReadError> {
        let memory = memory(Path::new("/"));
        let (medium, wills) = match mode {
            StorageMode::Durable => (file_system(db), memory.map(wills_in)),
            StorageMode::Log | StorageMode::Volatile { .. } => {
                (memory.ok_or(ReadError::Unavailable), None)
            }
        };
        let sizing = Self::of(setting, Self::default_of(mode), medium)?;
        Ok(Self { wills, ..sizing })
    }

    /// A quarter of what holds the store. In memory, `CleanSessions` has its part
    /// of that quarter.
    const fn default_of(mode: StorageMode) -> SizeSetting {
        SizeSetting::Percent(match mode {
            StorageMode::Durable => 25,
            StorageMode::Log | StorageMode::Volatile { .. } => 25 - CleanSessions::PERCENT,
        })
    }

    /// An error: a percentage was asked of a size the system does not tell.
    fn of(
        setting: Option<SizeSetting>,
        default: SizeSetting,
        medium: Result<Medium, ReadError>,
    ) -> Result<Self, ReadError> {
        let limit = setting.unwrap_or(match medium {
            Ok(_) => default,
            Err(_) => UNMEASURED,
        });
        Ok(Self {
            limit,
            medium: medium.ok(),
            bytes: limit.bytes(medium)?,
            calculated: !matches!(setting, Some(SizeSetting::Bytes(_))),
            wills: None,
        })
    }

    /// The limits of a run of these `capacities`. The last ninth of the bytes is
    /// for the retained messages that were replaced and that a client still has
    /// to receive.
    #[must_use]
    pub fn limits(&self, capacities: &Capacities) -> RunLimits {
        let mut limits = crate::capacities::run_limits(self.bytes - self.bytes / 9, capacities);
        let wills = &mut limits.budget.wills;
        *wills = self.wills.map_or(*wills, |most| most.min(*wills));
        RunLimits {
            limits,
            calculated: self.calculated,
            calculated_count: false,
        }
    }

    /// The journal's record of the size. The bytes are texts: they pass the
    /// 32-bit integers of the journal.
    pub fn details(&self) -> serde_json::Value {
        let budget = self.limits(&Capacities::DEFAULT).limits.budget;
        let mut details = json!({
            "setting": self.limit.to_string(),
            "limit_bytes": self.bytes.to_string(),
            "stored_bytes": budget.stored.to_string(),
            "message_bytes": budget.messages().to_string(),
            "retained_bytes": budget.retained.to_string(),
            "will_bytes": budget.wills.to_string(),
        });
        if let Some(medium) = self.medium {
            medium.tells(&mut details);
            if let Some(available) = medium.available {
                details["available_bytes"] = available.to_string().into();
            }
        } else if self.calculated {
            details["of"] = "a size the system does not tell".into();
        }
        details
    }

    /// The warning of a size its medium has no room for.
    #[must_use]
    pub fn warning(&self) -> Option<String> {
        let medium = self.medium?;
        let (room, what) = match medium.available {
            Some(available) => (available, "free or taken by the store"),
            None => (medium.total, "in all"),
        };
        (room < self.bytes).then(|| {
            format!(
                "the stored messages may take {} bytes (mqttiumd_stored_messages_limit {}), and the {} has {room} bytes {what}",
                self.bytes, self.limit, medium.name
            )
        })
    }

    /// What the start says when the size has no room for the messages or the
    /// Wills of `capacities`, however short: each takes `Budget::message`
    /// beside its content.
    pub fn short_of(&self, capacities: &Capacities) -> Option<String> {
        let limits = self.limits(capacities).limits;
        let (budget, wills) = (limits.budget, u64::from(capacities.wills));
        let room = |share: u64| share / budget.message;
        // They are in memory where the messages are on file.
        let of_memory = if self.wills == Some(budget.wills) {
            format!(", which have {WILLS_PERCENT}% of the memory")
        } else {
            String::new()
        };
        (room(budget.messages()) < limits.references.messages() || room(budget.wills) < wills)
            .then(|| {
                format!(
                    "the {} bytes of mqttiumd_stored_messages_limit {} hold at most {} messages of one receiver and {} Wills{of_memory}",
                    self.bytes,
                    self.limit,
                    room(budget.messages()),
                    room(budget.wills)
                )
            })
    }
}

/// The part of the memory for the stored messages where they are on file, and
/// that of the Wills, which stay in memory. The rest of the quarter is that of
/// `CleanSessions`.
const ROWS_PERCENT: u64 = 14;
const WILLS_PERCENT: u64 = 25 - CleanSessions::PERCENT as u64 - ROWS_PERCENT;

/// The most that the Wills may take of this memory.
const fn wills_in(memory: Medium) -> u64 {
    memory.total / 100 * WILLS_PERCENT
}

/// The stored messages that the memory has room for in `mode`, where nothing
/// else bounds what they take of it: in the `durable` mode what is sent of them
/// is in the file alone, and `Sizing` bounds what they take there.
#[must_use]
pub fn messages_in_memory(mode: StorageMode) -> Option<u32> {
    match mode {
        StorageMode::Durable => memory(Path::new("/")).map(rows_in),
        StorageMode::Log | StorageMode::Volatile { .. } => None,
    }
}

/// The sessions that the memory gives, where the system tells it.
#[must_use]
pub fn sessions_by_memory() -> Option<u32> {
    memory_bytes().map(crate::capacities::sessions_by_memory)
}

fn rows_in(memory: Medium) -> u32 {
    /// What a stored message takes of the memory once it is on file: what ends
    /// it, and what leads to that.
    const ROWS: u64 = 300;
    let part = memory.total / 100 * ROWS_PERCENT;
    u32::try_from(part / ROWS).unwrap_or(u32::MAX)
}

/// The warning of a run whose memory has room for fewer stored messages than
/// the configuration writes.
#[must_use]
pub fn fewer_messages(capacities: &Written) -> Option<String> {
    let written = capacities
        .stored_messages
        .filter(|_| capacities.lowered().is_some())?;
    Some(format!(
        "mqttiumd_max_stored_messages {written} is lowered to {}, what the memory has room for in the durable mode",
        capacities.capacities().stored_messages
    ))
}

/// What the messages at QoS 1 and 2 of the sessions that end with their
/// connection may take in this run (`Owner::set_memory_lines`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CleanSessions {
    setting: Option<SizeSetting>,
    medium: Option<Medium>,
    pub bytes: u64,
}

impl CleanSessions {
    const PERCENT: u8 = 6;
    /// What they take at least where nothing is written: more than three of the
    /// longest messages.
    const LEAST: u64 = 4 << 20;
    /// What they take where the system does not tell its memory.
    pub const NOT_TOLD: u64 = 128 << 20;

    /// Sizes `setting`. An error is as for [`Sizing::at_start`].
    pub fn at_start(setting: Option<SizeSetting>) -> Result<Self, ReadError> {
        Self::of(setting, memory(Path::new("/")))
    }

    /// An error: a percentage was asked of a size the system does not tell.
    fn of(setting: Option<SizeSetting>, medium: Option<Medium>) -> Result<Self, ReadError> {
        let bytes = part_of(
            medium,
            setting,
            Self::PERCENT,
            (Self::LEAST, Self::NOT_TOLD),
        )?;
        Ok(Self {
            setting,
            medium,
            bytes,
        })
    }

    fn setting(&self) -> SizeSetting {
        self.setting.unwrap_or(SizeSetting::Percent(Self::PERCENT))
    }

    /// What the start says of it.
    #[must_use]
    pub fn line(&self) -> String {
        format!(
            "mqttiumd_clean_session_messages_limit {} ({} bytes)",
            self.setting(),
            self.bytes
        )
    }

    /// The journal's record of the size, its bytes as texts.
    #[must_use]
    pub fn details(&self) -> serde_json::Value {
        let mut details = json!({
            "setting": self.setting().to_string(),
            "limit_bytes": self.bytes.to_string(),
        });
        if let Some(medium) = self.medium {
            medium.tells(&mut details);
        }
        details
    }
}

/// What the messages in transit may take in this run, in three equal parts:
/// those that go out at QoS 0, those loaded from the store to go out, and the
/// packets that arrive and are not whole yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transit {
    setting: Option<SizeSetting>,
    medium: Option<Medium>,
    pub bytes: u64,
}

impl Transit {
    const PERCENT: u8 = 9;
    /// What they take at least where nothing is written, for each share: 4 MiB
    /// for each part, more than three of the longest messages.
    const LEAST_SHARE: u64 = 12 << 20;
    /// What they take where the system does not tell its memory.
    pub const NOT_TOLD: u64 = 192 << 20;
    /// What the messages being accepted may take at most.
    pub const MOST_ACCEPTING: u64 = 64 << 20;

    /// Sizes `setting`. An error is as for [`Sizing::at_start`].
    pub fn at_start(setting: Option<SizeSetting>) -> Result<Self, ReadError> {
        Self::of(setting, memory(Path::new("/")))
    }

    /// An error: a percentage was asked of a size the system does not tell.
    fn of(setting: Option<SizeSetting>, medium: Option<Medium>) -> Result<Self, ReadError> {
        let otherwise = (Self::LEAST_SHARE, Self::NOT_TOLD);
        let bytes = part_of(medium, setting, Self::PERCENT, otherwise)?;
        Ok(Self {
            setting,
            medium,
            bytes,
        })
    }

    /// The budget for each kind of outgoing message.
    #[must_use]
    pub const fn outgoing(&self) -> u64 {
        self.bytes / 3
    }

    /// What the packets that arrive and are not whole may take, in the whole
    /// process.
    #[must_use]
    pub const fn arriving(&self) -> u64 {
        self.bytes / 3
    }

    /// What the messages being accepted may take, beside those in transit: 3%
    /// of the memory, whatever is written. A message counts there from its
    /// admission to the answer of the store; one without room waits, and no
    /// limit in bytes counts it meanwhile.
    #[must_use]
    pub fn accepting(&self) -> u64 {
        self.medium.map_or(Self::MOST_ACCEPTING, |medium| {
            (medium.total / 100 * 3).clamp(4 << 20, Self::MOST_ACCEPTING)
        })
    }

    /// The part of `accepting` for the retained messages at QoS 0: one that the
    /// store did not execute keeps its place for some seconds, and must not
    /// hold back the messages at QoS 1 and 2.
    #[must_use]
    pub const fn accepting_retained(accepting: u64) -> u64 {
        accepting / 4
    }

    /// The journal's record of the size, its bytes as texts.
    #[must_use]
    pub fn details(&self) -> serde_json::Value {
        let mut details = json!({
            "setting": self.setting.unwrap_or(SizeSetting::Percent(Self::PERCENT)).to_string(),
            "transit_bytes": self.bytes.to_string(),
            "arriving_bytes": self.arriving().to_string(),
            "shares": 1,
            "share_bytes": self.outgoing().to_string(),
            "accepting_bytes": self.accepting().to_string(),
        });
        if let Some(medium) = self.medium {
            medium.tells(&mut details);
        }
        details
    }
}

/// The warning of a store that opened `over` a limit that is calculated.
#[must_use]
pub fn over_budget(over: &OverLimit) -> serde_json::Value {
    if over.limit == "references" {
        return json!({
            "warning": format!(
                "the store holds {} messages, and the memory has room for {} in the durable mode: what adds to them is refused until enough is released",
                over.held, over.allowed
            ),
            "limit": over.limit,
            "held": over.held.to_string(),
            "allowed": over.allowed.to_string(),
        });
    }
    let (what, until) = match over.limit {
        "retained_bytes" => (
            "retained messages",
            "clients clear enough of them: they do not leave by themselves",
        ),
        "will_bytes" => ("Wills", "enough is released"),
        _ => ("stored messages, Wills included,", "enough is released"),
    };
    json!({
        "warning": format!(
            "the {what} take {} bytes, and this run allows {} (mqttiumd_stored_messages_limit): what adds to them is refused until {until}",
            over.held, over.allowed
        ),
        "limit": over.limit,
        "held": over.held.to_string(),
        "allowed": over.allowed.to_string(),
    })
}

pub(crate) fn io_cause(kind: std::io::ErrorKind) -> ReadError {
    use std::io::ErrorKind;
    match kind {
        ErrorKind::PermissionDenied | ErrorKind::WouldBlock | ErrorKind::NotFound => {
            ReadError::Unavailable
        }
        ErrorKind::OutOfMemory => ReadError::AllocationFailed,
        _ => ReadError::Io,
    }
}

/// The file system of the store at `db`: that of the file a link leads to, or
/// of the directory where the store will be created.
fn file_system(db: &Path) -> Result<Medium, ReadError> {
    let failed = |error: std::io::Error| io_cause(error.kind());
    let (place, held) = match db.canonicalize() {
        Ok(file) => {
            let held = held_by(&file).map_err(failed)?;
            (file, held)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let directory = db.parent().filter(|path| !path.as_os_str().is_empty());
            (directory.unwrap_or(Path::new(".")).to_path_buf(), 0)
        }
        Err(error) => return Err(failed(error)),
    };
    let stat = nix::sys::statvfs::statvfs(&place).map_err(|error| failed(error.into()))?;
    #[allow(clippy::useless_conversion)] // Their width differs between systems.
    let (fragment, blocks, available): (u64, u64, u64) = (
        stat.fragment_size().into(),
        stat.blocks().into(),
        stat.blocks_available().into(),
    );
    // Some report no size, as a memory file system without a limit does.
    if blocks == 0 {
        return Err(ReadError::Unavailable);
    }
    Ok(Medium {
        name: "file system",
        total: blocks.saturating_mul(fragment),
        available: Some(available.saturating_mul(fragment).saturating_add(held)),
    })
}

/// What the store in `file` takes of its file system, its write-ahead log
/// included.
fn held_by(file: &Path) -> std::io::Result<u64> {
    let mut log = file.as_os_str().to_owned();
    log.push("-wal");
    let logged = std::fs::metadata(log).map_or(0, |log| log.len());
    Ok(std::fs::metadata(file)?.len().saturating_add(logged))
}

/// The memory of the machine or of its container, in bytes; `None` where the
/// system does not tell.
pub(crate) fn memory_bytes() -> Option<u64> {
    memory(Path::new("/")).map(|memory| memory.total)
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
    use mqttiumd_store_api::Budget;

    const QUARTER: SizeSetting = Sizing::default_of(StorageMode::Durable);

    #[test]
    fn the_setting_reads_a_percentage_or_a_size() {
        use SizeSetting::{Bytes, Percent};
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
            assert_eq!(SizeSetting::parse(text), value, "{text:?}");
        }
    }

    /// A percentage is calculated at each start, a size is not; the journal
    /// says by how much a store is over the first.
    #[test]
    fn a_percentage_is_calculated_and_a_size_is_not() {
        use SizeSetting::{Bytes, Percent};
        let told = machine("calculated", Some(4_000), &[]).ok_or(ReadError::Unavailable);
        let not_told = Err(ReadError::Unavailable);
        for (setting, medium, bytes, calculated) in [
            (Some(Percent(50)), told, 2_048_000, true),
            (Some(Bytes(1 << 20)), told, 1 << 20, false),
            (Some(Bytes(1 << 20)), not_told, 1 << 20, false),
            (None, told, 1_024_000, true),
            (None, not_told, 256 << 20, true),
        ] {
            let run = Sizing::of(setting, QUARTER, medium)
                .unwrap()
                .limits(&Capacities::DEFAULT);
            assert_eq!(run.limits.budget.stored, bytes - bytes / 9, "{setting:?}");
            assert_eq!(run.calculated, calculated, "{setting:?}");
        }
        let over = OverLimit {
            limit: "retained_bytes",
            held: 2_000_000,
            allowed: 1_024_000,
        };
        let details = over_budget(&over);
        assert_eq!(
            details["warning"],
            "the retained messages take 2000000 bytes, and this run allows 1024000 (mqttiumd_stored_messages_limit): what adds to them is refused until clients clear enough of them: they do not leave by themselves"
        );
        assert_eq!(details["limit"], "retained_bytes");
        assert_eq!(details["held"], "2000000");
        assert_eq!(details["allowed"], "1024000");
    }

    /// In the `durable` mode a machine holds as many messages as a part of its
    /// memory has room for their rows, whatever is written.
    #[test]
    fn the_memory_bounds_the_number_of_messages_whose_contents_are_on_file() {
        let gib = machine("rows", Some(1 << 20), &[]).unwrap();
        let written = Written {
            stored_messages: Some(2_000_000),
            in_memory: Some(rows_in(gib)),
            ..Written::default()
        };
        assert_eq!(written.capacities().stored_messages, 501_079);
        assert_eq!(
            fewer_messages(&written).as_deref(),
            Some(
                "mqttiumd_max_stored_messages 2000000 is lowered to 501079, what the memory has room for in the durable mode"
            )
        );
        // Not written, nobody asked for more.
        let calculated = Written {
            sessions: Some(100_000),
            stored_messages: None,
            ..written
        };
        assert_eq!(calculated.lowered(), Some(1_000_000));
        assert_eq!(fewer_messages(&calculated), None);
        assert!(messages_in_memory(StorageMode::Durable).is_some());
        assert_eq!(messages_in_memory(StorageMode::Log), None);
    }

    /// Where the messages are on file the Wills are in memory all the same: they
    /// have a part of it, whatever the size of the file system.
    #[test]
    fn the_memory_bounds_the_wills_where_the_messages_are_on_file() {
        let gib = machine("wills", Some(1 << 20), &[]).unwrap();
        let disk = Medium {
            name: "file system",
            total: 1 << 40,
            available: None,
        };
        let sized = Sizing::of(None, QUARTER, Ok(disk)).unwrap();
        let budget = |sizing: Sizing| sizing.limits(&Capacities::DEFAULT).limits.budget;
        let of_disk = budget(sized);
        let wills = Some(wills_in(gib));
        let of_memory = budget(Sizing { wills, ..sized });
        assert_eq!(of_memory.wills, 53_687_090);
        assert_eq!(
            of_memory,
            Budget {
                wills: of_memory.wills,
                ..of_disk
            }
        );
        // A smaller file system bounds them first.
        let small = Sizing::of(Some(SizeSetting::Bytes(9 << 20)), QUARTER, Ok(disk)).unwrap();
        assert_eq!(budget(Sizing { wills, ..small }), budget(small));

        let start = |mode| Sizing::at_start(None, mode, Path::new("/")).unwrap().wills;
        assert!(start(StorageMode::Durable).is_some());
        assert_eq!(start(StorageMode::Log), None);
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

    /// The start says the numbers the size has no room for, and nothing when
    /// it has room for all.
    #[test]
    fn a_size_short_of_the_capacities_is_told_with_both_numbers() {
        let of = |bytes| {
            Sizing::of(
                Some(SizeSetting::Bytes(bytes)),
                QUARTER,
                Err(ReadError::Unavailable),
            )
            .unwrap()
        };
        let many = Capacities {
            stored_messages: 1_000_000,
            wills: 100_000,
            ..Capacities::DEFAULT
        };
        // 875,000 messages and 125,000 Wills of 1,280 bytes, and a ninth.
        assert_eq!(of(1_440_000_000).short_of(&many), None);
        assert!(of(1_439_000_000).short_of(&many).is_some());
        assert_eq!(
            of(256 << 20).short_of(&many).as_deref(),
            Some(
                "the 268435456 bytes of mqttiumd_stored_messages_limit 268435456 hold at most 163111 messages of one receiver and 23301 Wills"
            )
        );
        assert_eq!(of(256 << 20).short_of(&Capacities::DEFAULT), None);
        // What the Wills may not take is for the messages.
        let in_memory = Sizing {
            wills: Some(12_800_000),
            ..of(1_440_000_000)
        };
        assert_eq!(
            in_memory.short_of(&many).as_deref(),
            Some(
                "the 1440000000 bytes of mqttiumd_stored_messages_limit 1440000000 hold at most 990000 messages of one receiver and 10000 Wills, which have 5% of the memory"
            )
        );
    }

    #[test]
    fn a_percentage_is_of_the_medium_and_a_size_is_itself() {
        let medium = Medium {
            name: "file system",
            total: 1_000,
            available: Some(100),
        };
        let not_told = Err(ReadError::Unavailable);
        let quarter = Sizing::of(None, QUARTER, Ok(medium)).unwrap();
        assert_eq!(quarter.bytes, 250);
        assert!(quarter.warning().unwrap().contains("has 100 bytes free"));
        assert_eq!(
            quarter.details(),
            json!({
                "setting": "25%", "of": "file system", "total_bytes": "1000",
                "available_bytes": "100", "limit_bytes": "250", "stored_bytes": "223",
                "message_bytes": "196", "retained_bytes": "111", "will_bytes": "27",
            })
        );
        let tenth = Sizing::of(Some(SizeSetting::Percent(10)), QUARTER, Ok(medium)).unwrap();
        assert_eq!((tenth.bytes, tenth.warning()), (100, None));
        let given = Sizing::of(Some(SizeSetting::Bytes(LEAST)), QUARTER, not_told).unwrap();
        assert_eq!((given.bytes, given.warning()), (LEAST, None));
        // Asked for, it cannot be computed; without a setting, the start
        // has a size all the same, and says so.
        assert_eq!(
            Sizing::of(Some(SizeSetting::Percent(25)), QUARTER, not_told),
            Err(ReadError::Unavailable)
        );
        let fixed = Sizing::of(None, QUARTER, not_told).unwrap();
        assert_eq!(fixed.warning(), None);
        assert_eq!(
            fixed.details(),
            json!({
                "setting": "268435456", "of": "a size the system does not tell",
                "limit_bytes": "268435456", "stored_bytes": "238609295",
                "message_bytes": "208783134", "retained_bytes": "119304647",
                "will_bytes": "29826161",
            })
        );
        let whole = Medium {
            total: u64::MAX,
            available: None,
            ..medium
        };
        let all = Sizing::of(Some(SizeSetting::Percent(100)), QUARTER, Ok(whole)).unwrap();
        assert_eq!((all.bytes, all.warning()), (u64::MAX, None));
    }

    /// In memory, the stored messages leave their part of the quarter to those of
    /// the sessions that end with their connection. What is written is taken as it
    /// is.
    #[test]
    fn the_messages_of_clean_sessions_have_a_part_of_the_quarter() {
        const GIB: u64 = 1 << 30;
        let machine = |total| Medium {
            name: "memory of the machine",
            total,
            available: None,
        };
        let volatile = StorageMode::Volatile {
            snapshot_interval: None,
        };
        for (mode, percent) in [
            (StorageMode::Durable, 25),
            (StorageMode::Log, 19),
            (volatile, 19),
        ] {
            let default = Sizing::default_of(mode);
            assert_eq!(default, SizeSetting::Percent(percent), "{mode:?}");
            let half = Some(SizeSetting::Percent(50));
            let stored = Sizing::of(half, default, Ok(machine(1_000))).unwrap();
            assert_eq!(stored.bytes, 500);
        }
        let of = |setting, total: Option<u64>| CleanSessions::of(setting, total.map(machine));
        let bytes = |setting, total| of(setting, total).unwrap().bytes;
        assert_eq!(bytes(None, Some(100 * GIB)), 6 * GIB);
        assert_eq!(bytes(None, Some(GIB / 16)), 4 << 20);
        assert_eq!(bytes(None, None), 128 << 20);
        assert_eq!(bytes(Some(SizeSetting::Percent(1)), Some(1_000)), 10);
        assert_eq!(bytes(Some(SizeSetting::Bytes(LEAST)), None), LEAST);
        let percentage = Some(SizeSetting::Percent(1));
        assert_eq!(of(percentage, None), Err(ReadError::Unavailable));
        let default = of(None, Some(100 * GIB)).unwrap();
        assert_eq!(
            default.line(),
            "mqttiumd_clean_session_messages_limit 6% (6442450944 bytes)"
        );
        assert_eq!(
            default.details(),
            json!({
                "setting": "6%", "of": "memory of the machine",
                "total_bytes": (100 * GIB).to_string(),
                "limit_bytes": (6 * GIB).to_string(),
            })
        );
    }

    /// Without the setting, 9% of the memory, 12 MiB at least, and the start
    /// is never refused. A percentage that is written is, where the system does
    /// not tell the memory.
    #[test]
    fn the_messages_in_transit_have_a_part_of_the_memory() {
        const GIB: u64 = 1 << 30;
        let memory = |total| {
            Some(Medium {
                name: "memory of the machine",
                total,
                available: None,
            })
        };
        let default = |total| Transit::of(None, memory(total)).unwrap();
        assert_eq!(default(100 * GIB).outgoing(), 3 * GIB);
        assert_eq!(default(100 * GIB).arriving(), 3 * GIB);
        assert_eq!(default(GIB / 16).bytes, 12 << 20);
        assert_eq!(default(GIB / 16).outgoing(), 4 << 20);
        let not_told = Transit::of(None, None).unwrap();
        assert_eq!(not_told.bytes, 192 << 20);
        assert_eq!(
            default(100 * GIB).details(),
            json!({
                "setting": "9%", "of": "memory of the machine",
                "total_bytes": (100 * GIB).to_string(),
                "transit_bytes": (9 * GIB).to_string(), "shares": 1,
                "arriving_bytes": (3 * GIB).to_string(),
                "share_bytes": (3 * GIB).to_string(),
                "accepting_bytes": (64 << 20).to_string(),
            })
        );

        let written = |setting, memory| Transit::of(Some(setting), memory);
        let size = written(SizeSetting::Bytes(LEAST), None).unwrap();
        assert_eq!((size.bytes, size.outgoing()), (LEAST, LEAST / 3));
        let percentage = SizeSetting::Percent(1);
        assert_eq!(written(percentage, memory(GIB)).unwrap().bytes, GIB / 100);
        assert_eq!(written(percentage, None), Err(ReadError::Unavailable));
    }

    /// The messages being accepted have 3% of the memory, from 4 to 64 MiB,
    /// whatever those in transit are given.
    #[test]
    fn the_messages_being_accepted_have_their_own_room() {
        const MIB: u64 = 1 << 20;
        for (total, room) in [
            (Some(64 * MIB), 4 * MIB),
            (Some(1_000 * MIB), 30 * MIB),
            (Some(64 << 30), 64 * MIB),
            (None, 64 * MIB),
        ] {
            let medium = total.map(|total| Medium {
                name: "memory of the machine",
                total,
                available: None,
            });
            for setting in [None, Some(SizeSetting::Bytes(LEAST))] {
                let transit = Transit::of(setting, medium).unwrap();
                assert_eq!(transit.accepting(), room, "{total:?} {setting:?}");
            }
        }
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
        assert_eq!(missing, Err(ReadError::Unavailable));
    }

    /// What the store takes already is not missing from the room it needs.
    #[test]
    fn a_store_counts_its_own_files_as_room() {
        let directory = std::env::temp_dir().join(format!("mqttiumd-held-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let store = directory.join("store.sqlite");
        std::fs::write(&store, [0; 3]).unwrap();
        assert_eq!(held_by(&store).unwrap(), 3);
        std::fs::write(directory.join("store.sqlite-wal"), [0; 4]).unwrap();
        assert_eq!(held_by(&store).unwrap(), 7);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A link is followed to the file system that holds the store, and one
    /// that reports no block, as that of `/proc`, does not tell its size.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_link_leads_to_the_file_system_measured() {
        let link = std::env::temp_dir().join(format!("mqttiumd-link-{}", std::process::id()));
        std::os::unix::fs::symlink("/proc/version", &link).unwrap();
        let measured = file_system(&link);
        std::fs::remove_file(&link).unwrap();
        assert_eq!(measured, Err(ReadError::Unavailable));
    }
}
