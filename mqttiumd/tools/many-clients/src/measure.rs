//! The clock, the counters every lane shares with the report, the
//! latencies, and what the tool itself costs.

use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

pub const SECOND: u64 = 1_000_000_000;
pub const MILLISECOND: u64 = 1_000_000;

/// Nanoseconds since the first call.
pub fn now() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

macro_rules! counts {
    ($($variant:ident $name:literal $meaning:literal,)*) => {
        /// What a lane counts; the report gives each by its name.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Count { $(#[doc = $meaning] $variant,)* }
        const NAMES: &[&str] = &[$($name,)*];
    };
}

counts! {
    Connected "connected" "Clients whose CONNECT was accepted.",
    Resumed "sessions_present" "Of these, the ones whose session was there.",
    Failed "failed" "Connections that ended, or took too long, before the client was ready.",
    Refused "refused" "Clients refused by CONNACK.",
    Ready "ready" "Clients connected with every SUBSCRIBE answered.",
    Lost "lost" "Ready clients whose connection the broker ended.",
    Left "left" "Clients that left when they were told to.",
    Subscriptions "subscriptions" "Subscriptions granted.",
    SubscriptionsRefused "subscriptions_refused" "Subscriptions refused by SUBACK.",
    Pings "pings" "PINGREQ sent.",
    Pongs "pongs" "PINGRESP received.",
    PingsUnanswered "pings_unanswered" "PINGREQ without an answer when the next was due.",
    Sent "sent" "Messages sent.",
    Acknowledged "acknowledged" "Messages whose PUBACK or PUBCOMP says success.",
    Unmatched "unmatched" "Messages the broker says nobody subscribes to.",
    RefusedMessages "refused_messages" "Messages whose PUBACK or PUBREC says failure.",
    Received "received" "PUBLISH received, whatever they carry.",
    Delivered "delivered" "Messages of the run received for the first time.",
    Duplicates "duplicates" "Messages of the run received again.",
    OutOfOrder "out_of_order" "Messages received after a later one of the same publisher.",
    Foreign "foreign" "Messages this client should never receive.",
    InDoubt "delivered_in_doubt" "Delivered although the publisher had no answer for them.",
    RefusedDelivered "delivered_though_refused" "Delivered although the broker refused them.",
    Stale "stale" "Retained messages older than the last acknowledged one of their topic.",
}

/// One lane's counters, and the worst of the second in progress.
pub struct Counters {
    counts: [AtomicU64; NAMES.len()],
    pub latency_max: AtomicU64,
    pub late_max: AtomicU64,
}

impl Counters {
    pub fn new() -> Self {
        Self {
            counts: std::array::from_fn(|_| AtomicU64::new(0)),
            latency_max: AtomicU64::new(0),
            late_max: AtomicU64::new(0),
        }
    }

    pub fn add(&self, count: Count, n: u64) {
        self.counts[count as usize].fetch_add(n, Relaxed);
    }
}

pub fn total(lanes: &[&Counters], count: Count) -> u64 {
    lanes
        .iter()
        .map(|lane| lane.counts[count as usize].load(Relaxed))
        .sum()
}

/// The counters that are not zero, by name.
pub fn totals(lanes: &[&Counters]) -> serde_json::Map<String, Value> {
    (0..NAMES.len())
        .map(|i| {
            let sum: u64 = lanes.iter().map(|l| l.counts[i].load(Relaxed)).sum();
            (NAMES[i].to_owned(), sum)
        })
        .filter(|(_, sum)| *sum > 0)
        .map(|(name, sum)| (name, json!(sum)))
        .collect()
}

/// Latencies in buckets 1/64 of their value wide, and the exact maximum.
#[derive(Clone)]
pub struct Histogram {
    buckets: Vec<u64>,
    pub count: u64,
    max: u64,
}

impl Histogram {
    pub fn new() -> Self {
        Self {
            buckets: vec![0; 59 * 64],
            count: 0,
            max: 0,
        }
    }

    /// Values below 64 have a bucket each; above, 64 buckets to each power of two.
    fn bucket(value: u64) -> usize {
        let shift = (63 - (value | 63).leading_zeros()).saturating_sub(5);
        if shift == 0 {
            value as usize
        } else {
            shift as usize * 64 + (value >> (shift - 1)) as usize - 64
        }
    }

    /// The largest value of a bucket.
    fn upper(bucket: usize) -> u64 {
        if bucket < 64 {
            return bucket as u64;
        }
        let shift = bucket / 64 - 1;
        let next = (bucket % 64 + 65) as u128;
        ((next << shift) - 1) as u64
    }

    pub fn record(&mut self, value: u64) {
        self.buckets[Self::bucket(value)] += 1;
        self.count += 1;
        self.max = self.max.max(value);
    }

    pub fn merge(&mut self, other: &Self) {
        for (mine, theirs) in self.buckets.iter_mut().zip(&other.buckets) {
            *mine += theirs;
        }
        self.count += other.count;
        self.max = self.max.max(other.max);
    }

    /// The value `per_mille` of the records do not exceed, 1/64 high at most.
    pub fn quantile(&self, per_mille: u64) -> u64 {
        let rank = (self.count * per_mille).div_ceil(1000);
        let mut seen = 0;
        for (i, n) in self.buckets.iter().enumerate() {
            seen += n;
            if seen >= rank && *n > 0 {
                return Self::upper(i).min(self.max);
            }
        }
        self.max
    }

    pub fn json(&self) -> Value {
        json!({
            "count": self.count,
            "p50_ms": ms(self.quantile(500)),
            "p99_ms": ms(self.quantile(990)),
            "p999_ms": ms(self.quantile(999)),
            "max_ms": ms(self.max),
        })
    }
}

/// Nanoseconds as milliseconds, to the microsecond.
pub fn ms(ns: u64) -> f64 {
    (ns / 1000) as f64 / 1e3
}

/// Nanoseconds as seconds, to the millisecond.
pub fn s(ns: u64) -> f64 {
    (ns / MILLISECOND) as f64 / 1e3
}

/// The threads' time on a processor and their wait for one, from
/// `/proc/self/task/*/schedstat`.
pub struct Usage {
    threads: HashMap<String, (u64, u64)>,
    at: u64,
}

/// The tool's threads over one period.
pub struct Load {
    /// Seconds of processor per second, all threads.
    pub cpu: f64,
    /// The same for the thread that used most.
    pub busiest: f64,
    /// The share of the period the thread that waited longest spent ready
    /// to run without a processor.
    pub starved: f64,
}

impl Usage {
    pub fn new() -> Self {
        Self {
            threads: HashMap::new(),
            at: now(),
        }
    }

    /// The load since the last call. A period under a tenth of a second
    /// counts as one: a few milliseconds would say nothing.
    pub fn load(&mut self) -> Load {
        let at = now();
        let period = (at - self.at).max(SECOND / 10) as f64;
        self.at = at;
        let mut load = Load {
            cpu: 0.0,
            busiest: 0.0,
            starved: 0.0,
        };
        let tasks = std::fs::read_dir("/proc/self/task").into_iter().flatten();
        for task in tasks.flatten() {
            let Ok(text) = std::fs::read_to_string(task.path().join("schedstat")) else {
                continue;
            };
            let mut fields = text.split(' ').map(|n| n.parse().unwrap_or(0));
            let read = (fields.next().unwrap_or(0), fields.next().unwrap_or(0));
            let name = task.file_name().to_string_lossy().into_owned();
            let before = self.threads.insert(name, read).unwrap_or((0, 0));
            let cpu = read.0.saturating_sub(before.0) as f64 / period;
            load.cpu += cpu;
            load.busiest = load.busiest.max(cpu);
            let waited = read.1.saturating_sub(before.1) as f64 / period;
            load.starved = load.starved.max(waited);
        }
        load
    }
}

/// Resident memory of the tool, in KiB.
pub fn resident_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
            line.split_whitespace().nth(1)?.parse().ok()
        })
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bucket_holds_its_values_and_is_narrow() {
        for shift in 0..57 {
            for step in 0..64 {
                let value = (64 + step) << shift;
                let bucket = Histogram::bucket(value);
                let upper = Histogram::upper(bucket);
                assert!(upper >= value, "{value}");
                assert!((upper - value) as f64 <= value as f64 / 64.0, "{value}");
                assert_eq!(Histogram::bucket(upper), bucket);
            }
        }
        assert_eq!(
            Histogram::bucket(u64::MAX),
            Histogram::new().buckets.len() - 1
        );
    }

    #[test]
    fn quantiles_are_those_of_the_records() {
        let mut h = Histogram::new();
        for value in 1..=1000 {
            h.record(value * 1000);
        }
        for (per_mille, exact) in [(500, 500_000), (990, 990_000), (999, 999_000)] {
            let read = h.quantile(per_mille);
            assert!(read >= exact && read <= exact + exact / 64, "{read}");
        }
        assert_eq!(h.max, 1_000_000);
    }
}
