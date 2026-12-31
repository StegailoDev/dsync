//! Points in time as people write them.

use crate::error::Result;
use crate::meta::ns_to_system_time;
use crate::web::from_civil;
use crate::{bail, err};
use std::time::{Duration, SystemTime};

const SECOND: i64 = 1_000_000_000;
const EXPECTED: &str =
    "expected a date like 2026-12-31 or 2026-12-31T18:30, or how long ago, like 7d, 36h or 30m";

/// Dates and times are local unless they say otherwise.
pub fn parse(text: &str, now: SystemTime) -> Result<SystemTime> {
    let text = text.trim();
    let unknown = || err!("{EXPECTED}, got {text:?}");
    if let Some(seconds) = text.strip_prefix('@') {
        let seconds: i64 = seconds.parse().map_err(|_| unknown())?;
        let ns = seconds.checked_mul(SECOND).ok_or_else(unknown)?;
        return Ok(ns_to_system_time(ns));
    }
    match text {
        "now" => return Ok(now),
        "today" | "yesterday" => {
            let days = i64::from(text == "yesterday");
            return local::midnight(now, days).ok_or_else(unknown);
        }
        _ => {}
    }
    if let Some(ago) = duration(text) {
        return now.checked_sub(ago).ok_or_else(unknown);
    }
    let (date, time) = match text.split_once(['T', 't', ' ']) {
        Some((date, time)) => (date, Some(time)),
        None => (text, None),
    };
    let [year, month, day] = numbers(date, '-', &[4, 2, 2])
        .and_then(|n| n.try_into().ok())
        .ok_or_else(unknown)?;
    let (clock, zone) = split_zone(time.unwrap_or("00:00")).ok_or_else(unknown)?;
    let clock = numbers(clock, ':', &[2, 2])
        .or_else(|| numbers(clock, ':', &[2, 2, 2]))
        .ok_or_else(unknown)?;
    let second = clock.get(2).copied().unwrap_or(0);
    let (hour, minute) = (clock[0], clock[1]);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => 0,
    };
    if !(1..=days).contains(&day) || hour > 23 || minute > 59 || second > 59 {
        bail!("there is no such time: {text}");
    }
    let seconds = hour * 3600 + minute * 60 + second;
    let time = match zone {
        Some(offset) => from_civil(year, month, day, seconds - offset),
        None => local::seconds([year, month, day, hour, minute, second])
            .and_then(|s| s.checked_mul(SECOND))
            .ok_or_else(|| err!("there is no such time here: {text}"))?,
    };
    Ok(ns_to_system_time(time))
}

/// `1d12h`
pub fn duration(text: &str) -> Option<Duration> {
    let mut rest = text;
    let mut total = 0u64;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let count: u64 = rest[..digits].parse().ok()?;
        let unit = match rest.as_bytes().get(digits)? {
            b's' => 1,
            b'm' => 60,
            b'h' => 3600,
            b'd' => 86_400,
            b'w' => 7 * 86_400,
            _ => return None,
        };
        total = total.checked_add(count.checked_mul(unit)?)?;
        rest = &rest[digits + 1..];
    }
    (!text.is_empty()).then(|| Duration::from_secs(total))
}

/// Numbers with exactly so many digits.
fn numbers(text: &str, separator: char, digits: &[usize]) -> Option<Vec<i64>> {
    let parts: Vec<&str> = text.split(separator).collect();
    let fits = |(p, n): (&&str, &usize)| p.len() == *n && p.bytes().all(|b| b.is_ascii_digit());
    let good = parts.len() == digits.len() && parts.iter().zip(digits).all(fits);
    good.then(|| parts.iter().filter_map(|p| p.parse().ok()).collect())
}

/// Returns what is in front of the time zone, and its offset in seconds.
pub fn split_zone(time: &str) -> Option<(&str, Option<i64>)> {
    if let Some(clock) = time.strip_suffix(['Z', 'z']) {
        return Some((clock, Some(0)));
    }
    let Some(at) = time.find(['+', '-']) else {
        return Some((time, None));
    };
    let zone = &time[at + 1..];
    let parts = numbers(zone, ':', &[2, 2])
        .or_else(|| numbers(zone, ':', &[2]))
        .or_else(|| numbers(zone, ':', &[4]).map(|n| vec![n[0] / 100, n[0] % 100]))?;
    let offset = parts[0] * 3600 + parts.get(1).unwrap_or(&0) * 60;
    let sign = if time.as_bytes()[at] == b'-' { -1 } else { 1 };
    Some((&time[..at], Some(sign * offset)))
}

/// The time zone of this computer, from the C library.
mod local {
    use std::time::SystemTime;

    #[cfg(unix)]
    use libc::{localtime_r, mktime, time_t, tm as Tm};

    #[cfg(windows)]
    #[repr(C)]
    struct Tm {
        tm_sec: i32,
        tm_min: i32,
        tm_hour: i32,
        tm_mday: i32,
        tm_mon: i32,
        tm_year: i32,
        tm_wday: i32,
        tm_yday: i32,
        tm_isdst: i32,
    }

    #[cfg(windows)]
    unsafe extern "C" {
        #[link_name = "_mktime64"]
        fn mktime(time: *mut Tm) -> i64;
        #[link_name = "_localtime64_s"]
        fn localtime_s(out: *mut Tm, time: *const i64) -> i32;
    }

    /// Seconds since the Unix epoch of year, month, day, hour, minute, second.
    pub fn seconds(parts: [i64; 6]) -> Option<i64> {
        let [year, month, day, hour, minute, second] = parts.map(|p| p as i32);
        // SAFETY: only numbers, and pointers that may be null, are in it.
        let mut tm: Tm = unsafe { std::mem::zeroed() };
        tm.tm_year = year - 1900;
        tm.tm_mon = month - 1;
        tm.tm_mday = day;
        tm.tm_hour = hour;
        tm.tm_min = minute;
        tm.tm_sec = second;
        // Whether it is summer is for the library to find out.
        tm.tm_isdst = -1;
        // SAFETY: `tm` is valid.
        #[allow(clippy::useless_conversion)]
        let time = i64::from(unsafe { mktime(&mut tm) });
        (time != -1).then_some(time)
    }

    /// When the day began that was so many days ago.
    pub fn midnight(now: SystemTime, days: i64) -> Option<SystemTime> {
        let now = crate::meta::system_time_ns(now).div_euclid(super::SECOND);
        // SAFETY: as above.
        let mut tm: Tm = unsafe { std::mem::zeroed() };
        #[cfg(unix)]
        // SAFETY: both are valid.
        let known = !unsafe { localtime_r(&(now as time_t), &mut tm) }.is_null();
        #[cfg(windows)]
        // SAFETY: both are valid.
        let known = unsafe { localtime_s(&mut tm, &now) } == 0;
        if !known {
            return None;
        }
        // The library puts a day before the first of the month right.
        let date = [tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday].map(i64::from);
        let start = seconds([date[0], date[1], date[2] - days, 0, 0, 0])?;
        Some(super::ns_to_system_time(start * super::SECOND))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn points_in_time() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let seconds = |text: &str| {
            let time = parse(text, now).unwrap();
            let since = time.duration_since(SystemTime::UNIX_EPOCH).unwrap();
            since.as_secs()
        };
        assert_eq!(seconds("@1700000000"), 1_700_000_000);
        assert_eq!(seconds("now"), 1_800_000_000);
        assert_eq!(seconds("1w2d3h4m5s"), 1_800_000_000 - 788_645);
        assert_eq!(seconds("2023-11-14T22:13:20Z"), 1_700_000_000);
        assert_eq!(seconds("2023-11-15 01:13:20+03:00"), 1_700_000_000);
        assert_eq!(seconds("2023-11-14T16:43:20-0530"), 1_700_000_000);
        assert_eq!(seconds("2024-02-29T00:00Z"), 1_709_164_800);
        // Wherever this is, it is less than a day away.
        assert!(seconds("2023-11-14").abs_diff(1_699_920_000) <= 14 * 3600);
        assert_eq!(seconds("2023-11-14T10:00") - seconds("2023-11-14"), 36_000);
        assert!((1..=86_400).contains(&(1_800_000_001 - seconds("today"))));
        let day = seconds("today") - seconds("yesterday");
        assert!((82_800..=90_000).contains(&day));
        for bad in [
            "",
            "x",
            "7",
            "d",
            "7y",
            "2023-1-1",
            "2023-02-29",
            "2023-13-01",
            "2023-11-14T25:00",
            "2023-11-14T10",
            "2023-11-14T10:00+3",
            "14.11.2023",
            "-1d",
            "@",
            "99999999999999999999d",
        ] {
            assert!(parse(bad, now).is_err(), "{bad}");
        }
    }
}
