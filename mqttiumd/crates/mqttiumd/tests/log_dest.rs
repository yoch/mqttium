//! `log_dest none` as Mosquitto 2.1.4 reads it: it removes every log
//! destination written before it, a destination written after it is
//! used, and alone it leaves the broker writing no record anywhere (no
//! standard error, no journal beside the store). The start-up report on
//! standard error is not a log record and stays.

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-log-dest-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

/// The broker started from `body` in `dir` until it is ready, then
/// stopped: its standard output and standard error.
fn run(dir: &Path, body: &str) -> (String, String) {
    std::fs::write(dir.join("mosquitto.conf"), body).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .current_dir(dir)
        .args(["-c", "mosquitto.conf"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd -c");
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    // The readiness line; journal records may come before it on stdout.
    let mut first = String::new();
    loop {
        let mut line = String::new();
        if stdout.read_line(&mut line).unwrap() == 0 || line.starts_with("mqttiumd ready ") {
            first.push_str(&line);
            break;
        }
        first.push_str(&line);
    }
    let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).unwrap());
    let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
    let mut rest = String::new();
    stdout.read_to_string(&mut rest).unwrap();
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(child.wait().unwrap().success(), "{body}: {first} {stderr}");
    assert!(
        first.contains("mqttiumd ready "),
        "{body}: {first} {stderr}"
    );
    (first + &rest, stderr)
}

/// The journal records among `text`'s lines.
fn records(text: &str) -> usize {
    text.lines().filter(|line| line.starts_with('{')).count()
}

#[test]
fn log_dest_none_removes_the_destinations_before_it() {
    let head = "listener 0 127.0.0.1\nallow_anonymous true\n";
    // Alone, with a store on disk: nothing anywhere, the start-up report
    // on standard error kept.
    let dir = temp_dir("alone");
    let (stdout, stderr) = run(&dir, &format!("{head}persistence true\nlog_dest none\n"));
    assert_eq!(records(&stdout) + records(&stderr), 0, "{stdout}\n{stderr}");
    assert!(stderr.contains("mqttiumd: store:"), "{stderr}");
    let journals: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| name.contains("events"))
        .collect();
    assert!(journals.is_empty(), "{journals:?}");
    let _ = std::fs::remove_dir_all(&dir);

    // After another destination: that one is removed.
    let dir = temp_dir("after");
    let (stdout, stderr) = run(
        &dir,
        &format!("{head}log_dest stdout\nlog_dest file journal.jsonl\nlog_dest none\n"),
    );
    assert_eq!(records(&stdout) + records(&stderr), 0, "{stdout}\n{stderr}");
    assert!(!dir.join("journal.jsonl").exists());
    let _ = std::fs::remove_dir_all(&dir);

    // Before another destination: that one is used, and only it.
    let dir = temp_dir("before");
    let (stdout, stderr) = run(&dir, &format!("{head}log_dest none\nlog_dest stdout\n"));
    assert!(records(&stdout) > 0, "{stdout}");
    assert_eq!(records(&stderr), 0, "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Microseconds since the epoch of `2026-12-19T21:57:45.161840Z`, read by
/// counting days from the civil date (H. Hinnant's `days_from_civil`).
fn parse_time(text: &str) -> u64 {
    assert_eq!(text.len(), 27, "{text}");
    assert!(text.ends_with('Z'), "{text}");
    let field = |range: std::ops::Range<usize>| -> i64 { text[range].parse().unwrap() };
    let (year, month, day) = (field(0..4), field(5..7), field(8..10));
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    let seconds = days * 86_400 + field(11..13) * 3_600 + field(14..16) * 60 + field(17..19);
    u64::try_from(seconds * 1_000_000 + field(20..26)).unwrap()
}

fn now_micros() -> u64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since.as_micros()).unwrap()
}

/// The journal records among `text`'s lines, parsed.
fn parsed(text: &str) -> Vec<serde_json::Value> {
    text.lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// By default (`log_timestamp` on, as in Mosquitto) every record the
/// executable writes carries `time`, in UTC, the same on standard output
/// and in the file, and with standard output alone; while the wall clock
/// does not step, between the instants taken before the start and after
/// the stop. `log_timestamp false` removes the member.
#[test]
fn the_records_carry_the_wall_clock_unless_log_timestamp_is_false() {
    assert_eq!(parse_time("1970-01-01T00:00:00.000001Z"), 1);
    assert_eq!(
        parse_time("2026-12-19T21:57:45.161840Z"),
        1_797_717_465_161_840
    );
    let head = "listener 0 127.0.0.1\nallow_anonymous true\nlog_dest stdout\nlog_dest file journal.jsonl\n";
    let dir = temp_dir("timestamps");
    let (before, started) = (now_micros(), std::time::Instant::now());
    let (stdout, _) = run(
        &dir,
        &format!("{head}log_timestamp_format %Y-%m-%dT%H:%M:%S\n"),
    );
    let after = now_micros();
    // The bounds hold only while the wall clock did not step during the
    // run: it advanced as the monotonic clock did, within a second.
    let elapsed = u64::try_from(started.elapsed().as_micros()).unwrap();
    let steady = after >= before && (after - before).abs_diff(elapsed) < 1_000_000;
    let file = std::fs::read_to_string(dir.join("journal.jsonl")).unwrap();
    let (out, kept) = (parsed(&stdout), parsed(&file));
    assert!(kept.len() >= 2, "{file}");
    assert_eq!(out, kept, "standard output and the file differ");
    for record in &kept {
        let time = parse_time(
            record["time"]
                .as_str()
                .unwrap_or_else(|| panic!("{record}")),
        );
        assert!(
            !steady || (before <= time && time <= after),
            "{before} {time} {after}: {record}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    // Standard output alone: the journal without a file, the same member.
    let dir = temp_dir("stdout-timestamps");
    let (stdout, _) = run(
        &dir,
        "listener 0 127.0.0.1\nallow_anonymous true\nlog_dest stdout\n",
    );
    let records = parsed(&stdout);
    assert!(records.len() >= 2, "{stdout}");
    for (index, record) in records.iter().enumerate() {
        assert_eq!(record["seq"], (index + 1).to_string(), "{stdout}");
        parse_time(
            record["time"]
                .as_str()
                .unwrap_or_else(|| panic!("{record}")),
        );
    }
    let _ = std::fs::remove_dir_all(&dir);

    let dir = temp_dir("no-timestamps");
    let (stdout, _) = run(&dir, &format!("{head}log_timestamp false\n"));
    let file = std::fs::read_to_string(dir.join("journal.jsonl")).unwrap();
    for record in parsed(&stdout).iter().chain(&parsed(&file)) {
        assert_eq!(record.get("time"), None, "{record}");
    }
    assert!(!parsed(&file).is_empty(), "{file}");
    let _ = std::fs::remove_dir_all(&dir);
}
