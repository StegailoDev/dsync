//! Keeps a transfer from taking the whole line.

use crate::error::Result;
use crate::{bail, err};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// What was not used in the last moments may be sent at once.
const BURST: Duration = Duration::from_millis(100);
/// Every connection has to get something often enough to stay open.
const PER_CONNECTION: u64 = 64 << 10;

/// Tells everyone who sends something, on whichever connection, when it is their
/// turn.
#[derive(Default)]
pub struct Limiter {
    /// Bytes per second, `None` for as many as possible.
    rate: Option<u64>,
    /// When everything that was allowed so far will have been sent.
    next: Mutex<Option<Instant>>,
}

impl Limiter {
    pub fn new(rate: Option<u64>) -> Self {
        Self {
            rate: rate.filter(|rate| *rate > 0),
            next: Mutex::default(),
        }
    }

    /// The most bytes to ask for at once.
    pub fn piece(&self) -> usize {
        self.rate.map_or(usize::MAX, |rate| {
            (rate / 20).clamp(1 << 10, 256 << 10) as usize
        })
    }

    /// Asks for a turn. Returns when it is, unless that is now.
    pub fn turn(&self, bytes: usize) -> Option<Instant> {
        let rate = self.rate?;
        let now = Instant::now();
        let mut next = self.next.lock().expect("limiter lock");
        let earliest = now.checked_sub(BURST).unwrap_or(now);
        let start = next.map_or(earliest, |next| next.max(earliest));
        *next = Some(start + Duration::from_secs_f64(bytes as f64 / rate as f64));
        Some(start).filter(|start| *start > now)
    }

    /// Waits for a turn.
    pub async fn wait(&self, bytes: usize) {
        if let Some(turn) = self.turn(bytes) {
            tokio::time::sleep_until(turn.into()).await;
        }
    }
}

/// How many of `count` connections are of use at a speed.
pub fn connections(count: usize, rate: Option<u64>) -> usize {
    match rate.filter(|rate| *rate > 0) {
        Some(rate) => count.min((rate / PER_CONNECTION).clamp(2, 1 << 16) as usize),
        None => count,
    }
}

/// Reads a speed like `20M` or `1.5MB/s`, `None` for 0.
pub fn parse(text: &str) -> Result<Option<u64>> {
    let lower = text.trim().to_ascii_lowercase();
    let lower = lower.strip_suffix("/s").unwrap_or(&lower);
    let digits = lower.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let unknown = || err!("expected bytes per second like 500K, 20M or 1.5G, got {text:?}");
    let number: f64 = digits.trim().parse().map_err(|_| unknown())?;
    if !(number.is_finite() && number >= 0.0) {
        return Err(unknown());
    }
    let unit = match &lower[digits.len()..] {
        _ if number == 0.0 => 1.0,
        // It could be bytes, or KiB as with rsync.
        "" => bail!(
            "{text:?} needs a unit: {}K, {}M, or 0 for no limit",
            digits,
            digits
        ),
        "b" => 1.0,
        "k" | "kib" => 1024.0,
        "m" | "mib" => 1024.0 * 1024.0,
        "g" | "gib" => 1024.0 * 1024.0 * 1024.0,
        "kb" => 1e3,
        "mb" => 1e6,
        "gb" => 1e9,
        _ => return Err(unknown()),
    };
    let rate = number * unit;
    match rate {
        0.0 => Ok(None),
        rate if rate < 1024.0 => bail!("{text:?} is too slow, the least is 1K"),
        rate => Ok(Some(rate as u64)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speeds() {
        for (text, expected) in [
            ("0", None),
            ("0M", None),
            ("1k", Some(1024)),
            ("20M", Some(20 << 20)),
            ("1.5 MiB/s", Some(3 << 19)),
            ("2MB", Some(2_000_000)),
            ("1G", Some(1 << 30)),
            ("4096B/s", Some(4096)),
        ] {
            assert_eq!(parse(text).unwrap(), expected, "{text}");
        }
        for text in ["", "1000", "fast", "-1M", "5T", "10B", "M", "nan", "infK"] {
            assert!(parse(text).is_err(), "{text}");
        }
    }

    #[test]
    fn takes_turns() {
        let limiter = Limiter::new(Some(1 << 20));
        let start = Instant::now();
        let mut last = None;
        // Whoever asks: together, they get 1 MiB in a second.
        for _ in 0..40 {
            last = limiter.turn(64 << 10).or(last);
        }
        let expected = Duration::from_millis(39 * 1000 / 16) - BURST;
        let turn = last.unwrap() - start;
        assert!(turn.abs_diff(expected) < BURST / 2, "{turn:?}");

        assert_eq!(Limiter::default().turn(1 << 30), None);
        assert_eq!(connections(64, None), 64);
        assert_eq!(connections(64, Some(1 << 20)), 16);
        assert_eq!(connections(64, Some(1 << 10)), 2);
    }
}
