//! BLAKE3 of large files with several threads. The hashes of the parts and that
//! of the whole file come from the same pass.

use crate::chunk::read_at;
use crate::error::Result;
use crate::partial::segment;
use blake3::hazmat::{HasherExt, Mode, merge_subtrees_non_root, merge_subtrees_root};
use std::fs::File;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

const THREADS: usize = 8;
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

fn merge(parts: &[[u8; 32]]) -> [u8; 32] {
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
