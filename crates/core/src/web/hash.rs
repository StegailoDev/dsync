//! BLAKE3 of large files with several threads. The hashes of the parts and that
//! of the whole file come from the same pass.

use crate::chunk::read_at;
use crate::error::Result;
use crate::partial::segment;
use blake3::hazmat::{HasherExt, Mode, merge_subtrees_non_root, merge_subtrees_root};
use std::fs::File;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

const THREADS: usize = 16;
const BUFFER: usize = 1 << 20;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Hashes {
    pub whole: [u8; 32],
    /// They also depend on where a part is. Empty if there is only one.
    pub parts: Vec<[u8; 32]>,
}

/// Hashes the first `size` bytes. `part` is a power of two of at least 1 KiB.
pub fn hash_file(file: &File, size: u64, part: u64) -> Result<Hashes> {
    let count = size.div_ceil(part);
    if count <= 1 {
        let mut hasher = blake3::Hasher::new();
        feed(&mut hasher, file, 0, size)?;
        return Ok(Hashes {
            whole: *hasher.finalize().as_bytes(),
            parts: Vec::new(),
        });
    }
    let parts = in_parallel(count, |i| {
        let (offset, len) = segment(size, part, i);
        hash_part(file, offset, len)
    })?;
    Ok(Hashes {
        whole: whole_of(&parts),
        parts,
    })
}

/// Does something for all numbers below `count`, with several threads. Returns
/// the results in this order.
pub fn in_parallel<T: Send>(count: u64, work: impl Fn(u64) -> Result<T> + Sync) -> Result<Vec<T>> {
    let next = AtomicU64::new(0);
    let results = Mutex::new(Vec::with_capacity(count as usize));
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let work = || -> Result<()> {
        loop {
            let i = next.fetch_add(1, Relaxed);
            if i >= count {
                return Ok(());
            }
            let result = work(i)?;
            results.lock().expect("results").push((i, result));
        }
    };
    std::thread::scope(|s| {
        let threads: Vec<_> = (0..threads.min(THREADS).min(count as usize))
            .map(|_| s.spawn(work))
            .collect();
        threads
            .into_iter()
            .try_for_each(|t| t.join().expect("the work does not panic"))
    })?;
    let mut results = results.into_inner().expect("results");
    results.sort_by_key(|(i, _)| *i);
    Ok(results.into_iter().map(|(_, result)| result).collect())
}

/// The hash of a file from those of its parts, at least two.
pub fn whole_of(parts: &[[u8; 32]]) -> [u8; 32] {
    let (left, right) = parts.split_at(left_len(parts.len()));
    *merge_subtrees_root(&merge(left), &merge(right), Mode::Hash).as_bytes()
}

/// The hash of one of several parts that is read from a file.
fn hash_part(file: &File, offset: u64, len: u64) -> Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    hasher.set_input_offset(offset);
    feed(&mut hasher, file, offset, len)?;
    Ok(hasher.finalize_non_root())
}

/// Hashes what comes piece by piece: a whole file, or one of its parts.
pub struct Hasher {
    hasher: Box<blake3::Hasher>,
    is_part: bool,
}

impl Hasher {
    /// `part` is the offset, if it is a part.
    pub fn new(part: Option<u64>) -> Self {
        let mut hasher = Box::new(blake3::Hasher::new());
        hasher.set_input_offset(part.unwrap_or(0));
        Self {
            hasher,
            is_part: part.is_some(),
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        self.hasher.update(data);
    }

    pub fn finish(&self) -> [u8; 32] {
        match self.is_part {
            true => self.hasher.finalize_non_root(),
            false => *self.hasher.finalize().as_bytes(),
        }
    }
}

/// Hashes a segment of a file unit by unit, so that the hashes of larger and
/// smaller parts of the file can be made of it.
pub struct Units {
    /// 0 if the segment is the whole file.
    unit: u64,
    at: u64,
    hasher: Hasher,
    done: Vec<[u8; 32]>,
}

impl Units {
    /// `offset` is a multiple of `unit`.
    pub fn new(unit: u64, offset: u64) -> Self {
        Self {
            unit,
            at: offset,
            hasher: Hasher::new((unit > 0).then_some(offset)),
            done: Vec::new(),
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let left = match self.unit {
                0 => u64::MAX,
                unit => unit - self.at % unit,
            };
            let (now, rest) = data.split_at(left.min(data.len() as u64) as usize);
            self.hasher.update(now);
            self.at += now.len() as u64;
            data = rest;
            if now.len() as u64 == left {
                self.done.push(self.hasher.finish());
                self.hasher = Hasher::new(Some(self.at));
            }
        }
    }

    pub fn finish(mut self) -> Vec<[u8; 32]> {
        if self.unit == 0 || self.at % self.unit != 0 {
            self.done.push(self.hasher.finish());
        }
        self.done
    }
}

/// Hashes of a whole file and its parts from those of its units.
pub fn from_units(units: &[[u8; 32]], unit: u64, part: u64) -> Hashes {
    let [_, _, ..] = units else {
        return Hashes {
            whole: units
                .first()
                .copied()
                .unwrap_or(*blake3::hash(&[]).as_bytes()),
            parts: Vec::new(),
        };
    };
    let mut parts: Vec<_> = units.chunks((part / unit) as usize).map(merge).collect();
    if parts.len() == 1 {
        parts.clear();
    }
    Hashes {
        whole: whole_of(units),
        parts,
    }
}

/// The hash of one of several parts.
pub fn hash_of_part(data: &[u8], offset: u64) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.set_input_offset(offset);
    hasher.update(data);
    hasher.finalize_non_root()
}

fn feed(hasher: &mut blake3::Hasher, file: &File, offset: u64, len: u64) -> Result<()> {
    let mut buf = vec![0; BUFFER.min(len as usize)];
    let mut done = 0;
    while done < len {
        let n = (len - done).min(BUFFER as u64) as usize;
        read_at(file, &mut buf[..n], offset + done)?;
        hasher.update(&buf[..n]);
        done += n as u64;
    }
    Ok(())
}

/// The left half of the tree is the largest complete one.
fn left_len(count: usize) -> usize {
    count.next_power_of_two() / 2
}

/// The hash of a part from those of its own parts.
pub fn merge(parts: &[[u8; 32]]) -> [u8; 32] {
    if let [one] = parts {
        return *one;
    }
    let (left, right) = parts.split_at(left_len(parts.len()));
    merge_subtrees_non_root(&merge(left), &merge(right), Mode::Hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_the_usual_hash() {
        let path = std::env::temp_dir().join(format!("dsync-hash-{}", std::process::id()));
        let data: Vec<u8> = (0..40_000u32).flat_map(|i| (i * i).to_le_bytes()).collect();
        std::fs::write(&path, &data).unwrap();
        let file = File::open(&path).unwrap();
        for size in [20_480, 32_768, 100_001, 160_000] {
            let expected = hash_file(&file, size, 8192).unwrap();
            for (unit, segment) in [(4096, 4096), (4096, 32_768), (8192, 16_384)] {
                let mut units = Vec::new();
                for offset in (0..size).step_by(segment) {
                    let end = size.min(offset + segment as u64);
                    let mut u = Units::new(unit, offset);
                    let data = &data[offset as usize..end as usize];
                    data.chunks(5000).for_each(|piece| u.update(piece));
                    let done = u.finish();
                    assert_eq!(merge(&done), hash_of_part(data, offset));
                    units.extend(done);
                }
                assert_eq!(from_units(&units, unit, 8192), expected);
            }
        }
        let mut one = Units::new(0, 0);
        one.update(&data);
        assert_eq!(one.finish(), [*blake3::hash(&data).as_bytes()]);
        for size in [0, 1, 4096, 8192, 8193, 20_480, 32_768, 100_001, 160_000] {
            let data = &data[..size as usize];
            let hashes = hash_file(&file, size, 8192).unwrap();
            assert_eq!(hashes.whole, *blake3::hash(data).as_bytes(), "{size}");
            for (i, hash) in hashes.parts.iter().enumerate() {
                let part = data.chunks(8192).nth(i).unwrap();
                assert_eq!(*hash, hash_of_part(part, i as u64 * 8192));
            }
        }
        drop(file);
        std::fs::remove_file(path).unwrap();
    }
}
