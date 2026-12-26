//! The wall-clock time a journal record carries (`log_timestamp`, on by
//! default): RFC 3339, UTC, microseconds, at a fixed width, such as
//! `2026-12-19T21:57:45.161840Z`.
//!
//! The time is read once per record, where the record takes its sequence
//! number ([`super::Events`]): ordered by `seq` and ordered by `time`, the
//! records agree as long as the wall clock does not step backwards. `seq`
//! is the order; `time` is what the wall clock read, and it can step.
//!
//! The conversion is written here rather than taken from a dependency: it
//! is the civil calendar of the proleptic Gregorian calendar, computed from
//! the days since 1970-01-01 (H. Hinnant's `civil_from_days`), on unsigned
//! integers only, since a time before the epoch is never written.
use std::time::{SystemTime, UNIX_EPOCH};

/// The last instant a four-digit year writes, 9999-12-31T23:59:59.999999Z,
/// in microseconds since the Unix epoch.
pub(crate) const MAX_MICROS: u64 = 253_402_300_799_999_999;

/// The wall clock now, in microseconds since the Unix epoch.
#[inline]
pub(crate) fn now_micros() -> u64 {
    micros_since_epoch(SystemTime::now())
}

/// `now` in microseconds since the Unix epoch, clamped to what the format
/// writes: a clock set before 1970 reads as the epoch, one past the year
/// 9999 as [`MAX_MICROS`]. Neither refuses the record: its shape does not
/// depend on the clock.
pub(crate) fn micros_since_epoch(now: SystemTime) -> u64 {
    match now.duration_since(UNIX_EPOCH) {
        Ok(since) => u64::try_from(since.as_micros()).map_or(MAX_MICROS, |m| m.min(MAX_MICROS)),
        Err(_) => 0,
    }
}

/// The year, month (1 to 12) and day (1 to 31) of `days` after
/// 1970-01-01.
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    // Shifted to 0000-03-01, so that a leap day ends its year.
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

/// The day of an instant `seconds` after the epoch, as `YYYY-MM-DD`.
pub(crate) fn day(seconds: u64) -> String {
    let (year, month, day) = civil_from_days(seconds.min(MAX_MICROS / 1_000_000) / 86_400);
    format!("{year:04}-{month:02}-{day:02}")
}

/// `value` in `width` decimal digits, zeros first.
fn digits(out: &mut Vec<u8>, value: u64, width: u32) {
    let mut scale = 10_u64.pow(width - 1);
    while scale != 0 {
        // A digit: below 10 after the division and the remainder.
        out.push(b'0' + u8::try_from(value / scale % 10).unwrap_or(0));
        scale /= 10;
    }
}

/// Writes `micros` since the epoch (clamped to [`MAX_MICROS`]) as a JSON
/// string, `"YYYY-MM-DDTHH:MM:SS.ffffffZ"`: 29 bytes into `out`, nothing
/// allocated once `out` has room.
pub(crate) fn write_rfc3339(out: &mut Vec<u8>, micros: u64) {
    let micros = micros.min(MAX_MICROS);
    let seconds = micros / 1_000_000;
    let (year, month, day) = civil_from_days(seconds / 86_400);
    let of_day = seconds % 86_400;
    out.push(b'"');
    digits(out, year, 4);
    out.push(b'-');
    digits(out, month, 2);
    out.push(b'-');
    digits(out, day, 2);
    out.push(b'T');
    digits(out, of_day / 3_600, 2);
    out.push(b':');
    digits(out, of_day / 60 % 60, 2);
    out.push(b':');
    digits(out, of_day % 60, 2);
    out.push(b'.');
    digits(out, micros % 1_000_000, 6);
    out.extend_from_slice(b"Z\"");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// The width of a written time, its quotes included.
    const WRITTEN_BYTES: usize = 29;

    fn written(micros: u64) -> String {
        let mut out = Vec::new();
        write_rfc3339(&mut out, micros);
        assert_eq!(out.len(), WRITTEN_BYTES, "{out:?}");
        String::from_utf8(out).unwrap()
    }

    /// Seconds since the epoch of a UTC civil date and time, by counting
    /// the days of the years and months before it: a second reading of the
    /// calendar, by another method.
    fn seconds(year: u64, month: u64, day: u64, hour: u64, minute: u64, second: u64) -> u64 {
        let leap =
            |y: u64| (y.is_multiple_of(4) && !y.is_multiple_of(100)) || y.is_multiple_of(400);
        let mut days = (1970..year).map(|y| 365 + u64::from(leap(y))).sum::<u64>();
        let lengths = [
            31,
            28 + u64::from(leap(year)),
            31,
            30,
            31,
            30,
            31,
            31,
            30,
            31,
            30,
            31,
        ];
        days += lengths[..usize::try_from(month - 1).unwrap()]
            .iter()
            .sum::<u64>();
        days += day - 1;
        ((days * 24 + hour) * 60 + minute) * 60 + second
    }

    #[test]
    fn the_epoch_is_written_at_its_width() {
        assert_eq!(written(0), "\"1970-01-01T00:00:00.000000Z\"");
        assert_eq!(written(1), "\"1970-01-01T00:00:00.000001Z\"");
        assert_eq!(written(86_399_999_999), "\"1970-01-01T23:59:59.999999Z\"");
        assert_eq!(written(86_400_000_000), "\"1970-01-02T00:00:00.000000Z\"");
    }

    #[test]
    fn a_known_instant_is_written_exactly() {
        assert_eq!(
            written(1_797_717_465_161_840),
            "\"2026-12-19T21:57:45.161840Z\""
        );
    }

    /// Leap days of ordinary leap years, of a century year divisible by
    /// 400, and their absence in century years that are not.
    #[test]
    fn leap_years_and_century_years() {
        let at = |s: u64| written(s * 1_000_000);
        assert_eq!(
            at(seconds(1972, 2, 29, 0, 0, 0)),
            "\"1972-02-29T00:00:00.000000Z\""
        );
        assert_eq!(
            at(seconds(1972, 3, 1, 0, 0, 0)),
            "\"1972-03-01T00:00:00.000000Z\""
        );
        assert_eq!(
            at(seconds(2000, 2, 29, 12, 0, 0)),
            "\"2000-02-29T12:00:00.000000Z\""
        );
        assert_eq!(
            at(seconds(2000, 12, 31, 23, 59, 59)),
            "\"2000-12-31T23:59:59.000000Z\""
        );
        assert_eq!(
            at(seconds(2024, 2, 29, 23, 59, 59)),
            "\"2024-02-29T23:59:59.000000Z\""
        );
        // 2100, 2200 and 2300 are not leap years: 28 February is followed
        // by 1 March; 2000 and 2400 are.
        for year in [2000, 2100, 2200, 2300, 2400] {
            let last = seconds(year, 2, 28, 23, 59, 59);
            let leap = year.is_multiple_of(400);
            assert_eq!(
                at(last + 1),
                if leap {
                    format!("\"{year}-02-29T00:00:00.000000Z\"")
                } else {
                    format!("\"{year}-03-01T00:00:00.000000Z\"")
                },
                "{year}"
            );
        }
        assert_eq!(
            at(seconds(2400, 2, 29, 0, 0, 0)),
            "\"2400-02-29T00:00:00.000000Z\""
        );
    }

    /// Every day from 1970 to the end of 9999, at its first second, and a
    /// sample of instants within days, against the counting reader.
    #[test]
    fn every_day_to_the_year_9999_matches_the_counted_calendar() {
        let leap =
            |y: u64| (y.is_multiple_of(4) && !y.is_multiple_of(100)) || y.is_multiple_of(400);
        let mut days = 0_u64;
        for year in 1970..=9999_u64 {
            let lengths = [
                31,
                28 + u64::from(leap(year)),
                31,
                30,
                31,
                30,
                31,
                31,
                30,
                31,
                30,
                31,
            ];
            for (index, length) in lengths.iter().enumerate() {
                let month = index as u64 + 1;
                for day in 1..=*length {
                    assert_eq!(civil_from_days(days), (year, month, day), "{days}");
                    days += 1;
                }
            }
        }
        assert_eq!(days * 86_400 * 1_000_000 - 1, MAX_MICROS);
        assert_eq!(
            written(seconds(2026, 12, 19, 21, 57, 45) * 1_000_000 + 161_840),
            "\"2026-12-19T21:57:45.161840Z\""
        );
    }

    #[test]
    fn the_year_9999_is_the_last_written_and_later_instants_clamp_to_it() {
        assert_eq!(written(MAX_MICROS), "\"9999-12-31T23:59:59.999999Z\"");
        assert_eq!(written(MAX_MICROS + 1), "\"9999-12-31T23:59:59.999999Z\"");
        assert_eq!(written(u64::MAX), "\"9999-12-31T23:59:59.999999Z\"");
        let far = UNIX_EPOCH + Duration::from_secs(300_000 * 365 * 86_400);
        assert_eq!(micros_since_epoch(far), MAX_MICROS);
    }

    /// A clock set before 1970 reads as the epoch: the record keeps its
    /// shape and says the clock is not set.
    #[test]
    fn a_clock_before_the_epoch_reads_as_the_epoch() {
        assert_eq!(micros_since_epoch(UNIX_EPOCH - Duration::from_micros(1)), 0);
        assert_eq!(
            micros_since_epoch(UNIX_EPOCH - Duration::from_secs(86_400 * 365)),
            0
        );
        assert_eq!(micros_since_epoch(UNIX_EPOCH), 0);
        assert_eq!(
            micros_since_epoch(UNIX_EPOCH + Duration::from_nanos(1_999)),
            1
        );
    }

    #[test]
    fn the_system_clock_is_written_in_the_fixed_form() {
        // Whatever the host's year, and whether or not its clock steps:
        // the form alone is checked.
        let text = written(now_micros());
        let bytes = text.as_bytes();
        for (index, byte) in bytes.iter().enumerate() {
            let expected = match index {
                0 | 28 => b'"' == *byte,
                5 | 8 => b'-' == *byte,
                11 => b'T' == *byte,
                14 | 17 => b':' == *byte,
                20 => b'.' == *byte,
                27 => b'Z' == *byte,
                _ => byte.is_ascii_digit(),
            };
            assert!(expected, "{text} at {index}");
        }
    }
}
