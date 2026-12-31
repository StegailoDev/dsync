//! Which level of compression to use.
//!
//! The fast one is not only faster: for tables of numbers, its results are often even
//! smaller. For text and programs they are larger. So both are tried now and then, for
//! every kind of file.

use crate::error::Result;
use crate::pool::{Buffer, Compressor};
use std::collections::HashMap;
use std::sync::Mutex;

/// The default. The only one that may be replaced by a faster one.
pub const NORMAL: i32 = 3;
const FAST: i32 = 1;
/// Compressed with both before the first decision, and what may come before the next.
const ENOUGH: u64 = 512 << 10;
const AGAIN: u64 = 32 << 20;
/// Kinds of files to know apart.
const MOST: usize = 1000;

pub struct Levels {
    level: i32,
    kinds: Mutex<HashMap<String, Tried>>,
}

/// Sizes of the same data after compression.
#[derive(Clone, Copy, Default)]
struct Tried {
    data: u64,
    fast: u64,
    normal: u64,
    /// Compressed since then.
    since: u64,
}

impl Tried {
    /// Up to 2 % more is less than what one gets back in time.
    fn fast(&self) -> bool {
        self.fast * 100 <= self.normal * 102
    }
}

/// What the files of a kind have in common: the end of their names.
pub fn kind(path: &str) -> String {
    let name = path.rsplit('/').next().unwrap_or_default();
    let end = name.rsplit_once('.').map_or("", |(_, end)| end);
    end.chars().take(12).collect::<String>().to_lowercase()
}

impl Levels {
    pub fn new(level: i32) -> Self {
        Self {
            level,
            kinds: Mutex::default(),
        }
    }

    /// The level for the next `len` bytes, or `None` to try both.
    fn choose(&self, kind: &str, len: usize) -> Option<i32> {
        if self.level != NORMAL {
            return Some(self.level);
        }
        let mut kinds = self.kinds.lock().expect("levels lock");
        let known = kinds.len();
        let Some(tried) = kinds.get_mut(kind) else {
            if known < MOST {
                kinds.insert(kind.to_string(), Tried::default());
            }
            return None;
        };
        if tried.data < ENOUGH || tried.since >= AGAIN {
            tried.since = 0;
            return None;
        }
        tried.since += len as u64;
        Some(if tried.fast() { FAST } else { NORMAL })
    }

    fn learn(&self, kind: &str, len: usize, fast: usize, normal: usize) {
        let mut kinds = self.kinds.lock().expect("levels lock");
        if let Some(tried) = kinds.get_mut(kind) {
            // Newer results count more.
            if tried.data >= 2 * ENOUGH {
                for size in [&mut tried.data, &mut tried.fast, &mut tried.normal] {
                    *size /= 2;
                }
            }
            tried.data += len as u64;
            tried.fast += fast as u64;
            tried.normal += normal as u64;
        }
    }

    /// Compresses `data` into one of the two buffers and returns the result.
    pub fn compress<'b>(
        &self,
        kind: &str,
        data: &[u8],
        zstd: &mut Compressor,
        out: &'b mut [Buffer; 2],
    ) -> Result<&'b [u8]> {
        let space = zstd::zstd_safe::compress_bound(data.len());
        let [first, second] = out;
        first.resize(space);
        let level = self.choose(kind, data.len());
        let n = zstd.compress(data, level.unwrap_or(FAST), first)?;
        // Not worth a second try if it does not compress at all.
        if level.is_some() || n >= data.len() - data.len() / 32 {
            return Ok(&first[..n]);
        }
        second.resize(space);
        let m = zstd.compress(data, NORMAL, second)?;
        self.learn(kind, data.len(), n, m);
        Ok(if m < n { &second[..m] } else { &first[..n] })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_of_files() {
        assert_eq!(kind("a.b/c"), "");
        assert_eq!(kind("a/b.tar.GZ"), "gz");
        assert_eq!(kind("a/.profile"), "profile");
    }

    #[test]
    fn takes_the_level_that_suits() {
        // Numbers as text, and text that repeats after a while.
        let mut n = 1u64;
        let mut next = || {
            n = n.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(99);
            n >> 40
        };
        let numbers: String = (0..60_000).map(|i| format!("{i},{}\n", next())).collect();
        let words: Vec<String> = (0..3000).map(|_| format!("w{:x}", next())).collect();
        let text: String = (0..60_000)
            .map(|_| words[next() as usize % 3000].clone() + " ")
            .collect();
        for (data, name) in [(&numbers, "csv"), (&text, "txt")] {
            let levels = Levels::new(NORMAL);
            let (mut zstd, mut out) = (Compressor::default(), Default::default());
            assert_eq!(levels.choose(name, 0), None);
            for block in data.as_bytes().chunks(128 << 10) {
                levels.compress(name, block, &mut zstd, &mut out).unwrap();
            }
            while levels.choose(name, 0).is_none() {
                levels
                    .compress(name, &data.as_bytes()[..128 << 10], &mut zstd, &mut out)
                    .unwrap();
            }
            let tried = levels.kinds.lock().unwrap()[name];
            let expected = if tried.fast() { FAST } else { NORMAL };
            assert_eq!(levels.choose(name, 1), Some(expected), "{name}");
        }
        assert_eq!(Levels::new(9).choose("csv", 1), Some(9));
    }
}
