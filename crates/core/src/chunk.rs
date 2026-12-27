//! Content-defined chunking (gear hash, FastCDC-style normalized chunking).
//!
//! Chunk boundaries depend only on nearby content, so an insertion or a
//! deletion in the middle of a file shifts at most a couple of chunks. Both
//! peers chunk with the same parameters: the receiver chunks its old copy and
//! sends the chunk hashes; the sender chunks the new copy and replaces every
//! chunk the receiver already has with a reference.

//!
//! Large files are scanned by several threads. Every thread starts at a fixed
//! offset, which is rarely a boundary, but soon finds the same boundaries as a
//! scan from the start would. [`scan`] redoes the few chunks in between, so the
//! result does not depend on the number of threads.

use crate::bail;
use crate::error::Result;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

const fn gear_table() -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut i = 0;
    while i < 256 {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        table[i] = z ^ (z >> 31);
        i += 1;
    }
    table
}

pub static GEAR: [u64; 256] = gear_table();

pub const MIN_AVG_BITS: u8 = 13; // 8 KiB
pub const MAX_AVG_BITS: u8 = 20; // 1 MiB

/// Picks an average chunk size so that a file has roughly 16k chunks, within
/// 8 KiB ..= 1 MiB. Signatures stay small (<= ~400 KiB) for any file size.
pub fn avg_bits_for(size: u64) -> u8 {
    let target = (size / 16_384).max(1);
    let bits = 64 - (target - 1).leading_zeros().min(63) as u8;
    bits.clamp(MIN_AVG_BITS, MAX_AVG_BITS)
}

pub struct Chunker {
    min: usize,
    avg: usize,
    max: usize,
    mask_s: u64,
    mask_l: u64,
    hash: u64,
    len: usize,
}

impl Chunker {
    pub fn new(avg_bits: u8) -> Self {
        let avg_bits = avg_bits.clamp(MIN_AVG_BITS, MAX_AVG_BITS);
        let avg = 1usize << avg_bits;
        Self {
            min: avg / 4,
            avg,
            max: avg * 8,
            mask_s: !0u64 << (64 - (avg_bits as u32 + 1)),
            mask_l: !0u64 << (64 - (avg_bits as u32 - 1)),
            hash: 0,
            len: 0,
        }
    }

    /// Scans `data` for the end of the current chunk. Returns the number of
    /// bytes of `data` that complete it, or `None` when every byte belongs to
    /// the still-open chunk.
    #[inline]
    pub fn next_cut(&mut self, data: &[u8]) -> Option<usize> {
        let mut i = 0;
        // The gear hash only depends on the last 64 bytes, so the head of a
        // chunk that cannot hold a boundary is skipped without hashing.
        let skip_to = self.min.saturating_sub(64);
        if self.len < skip_to {
            let n = (skip_to - self.len).min(data.len());
            self.len += n;
            i = n;
        }
        while i < data.len() {
            let (until, mask) = if self.len + 1 < self.min {
                (self.min - 1, None)
            } else if self.len + 1 < self.avg {
                (self.avg - 1, Some(self.mask_s))
            } else {
                (self.max, Some(self.mask_l))
            };
            let part = &data[i..data.len().min(i + until - self.len)];
            let mut hash = self.hash;
            let mut roll = |b: &u8| {
                hash = (hash << 1).wrapping_add(GEAR[*b as usize]);
                hash
            };
            let found = match mask {
                None => {
                    part.iter().for_each(|b| {
                        roll(b);
                    });
                    None
                }
                Some(mask) => part.iter().position(|b| roll(b) & mask == 0),
            };
            let n = found.map_or(part.len(), |at| at + 1);
            self.hash = hash;
            self.len += n;
            i += n;
            if found.is_some() || self.len >= self.max {
                self.hash = 0;
                self.len = 0;
                return Some(i);
            }
        }
        None
    }

    pub fn pending(&self) -> usize {
        self.len
    }
}

pub type Hash = [u8; 32];
/// The part of a chunk's hash that signatures carry.
pub type ChunkHash = [u8; 16];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    /// Offset of the first byte after the chunk.
    pub end: u64,
    pub hash: Hash,
}

impl Chunk {
    pub fn short_hash(&self) -> ChunkHash {
        self.hash[..16].try_into().expect("16 bytes")
    }
}

/// What one thread scans at a time. Much larger than any chunk.
const REGION: u64 = 64 << 20;
const MAX_THREADS: usize = 8;

/// Cuts the first `size` bytes of `file` into chunks and passes them on in
/// order. With `copy`, also writes what it reads to the same place there.
pub fn scan(
    file: &File,
    size: u64,
    avg_bits: u8,
    copy: Option<&File>,
    mut emit: impl FnMut(Chunk) -> Result<()>,
) -> Result<()> {
    let regions = size.div_ceil(REGION);
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(MAX_THREADS)
        .min(regions as usize);
    if threads < 2 {
        let mut cutter = Cutter::new(file, 0, size, size, avg_bits, copy);
        while let Some(chunk) = cutter.next()? {
            emit(chunk)?;
        }
        return Ok(());
    }
    let next = AtomicU64::new(0);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        // Moved in here so that threads stop when this one is done early.
        let rx = rx;
        for _ in 0..threads {
            let (tx, next) = (tx.clone(), &next);
            s.spawn(move || {
                loop {
                    let k = next.fetch_add(1, Relaxed);
                    if k >= regions {
                        return;
                    }
                    let start = k * REGION;
                    let end = (start + REGION).min(size);
                    let mut cutter = Cutter::new(file, start, end, size, avg_bits, copy);
                    let mut chunks = Vec::new();
                    let result = loop {
                        match cutter.next() {
                            Ok(Some(c)) => chunks.push(c),
                            Ok(None) => break Ok(chunks),
                            Err(e) => break Err(e),
                        }
                    };
                    if tx.send((k, result)).is_err() {
                        return;
                    }
                }
            });
        }
        drop(tx);
        let mut early = BTreeMap::new();
        // End of the last chunk passed on.
        let mut pos = 0;
        for k in 0..regions {
            let chunks: Vec<Chunk> = loop {
                if let Some(result) = early.remove(&k) {
                    break result;
                }
                match rx.recv() {
                    Ok((k, result)) => early.insert(k, result),
                    Err(_) => bail!("scan stopped"),
                };
            }?;
            let region_end = ((k + 1) * REGION).min(size);
            let mut good = 0;
            if pos != k * REGION {
                good = chunks.len();
                let mut cutter = Cutter::new(file, pos, size, size, avg_bits, None);
                while pos < region_end {
                    let Some(chunk) = cutter.next()? else { break };
                    emit(chunk)?;
                    pos = chunk.end;
                    if let Ok(i) = chunks.binary_search_by_key(&pos, |c| c.end) {
                        good = i + 1;
                        break;
                    }
                }
            }
            for chunk in &chunks[good..] {
                emit(*chunk)?;
                pos = chunk.end;
            }
        }
        Ok(())
    })
}

/// Reads part of a file and cuts it into chunks.
struct Cutter<'a> {
    file: &'a File,
    copy: Option<&'a File>,
    chunker: Chunker,
    hasher: blake3::Hasher,
    buf: Vec<u8>,
    /// The unused part of `buf`.
    at: usize,
    len: usize,
    /// Offset in the file of the next byte to use.
    pos: u64,
    end: u64,
    /// The file ends at `end`, and with it the last chunk.
    closed: bool,
}

impl<'a> Cutter<'a> {
    fn new(
        file: &'a File,
        pos: u64,
        end: u64,
        size: u64,
        avg_bits: u8,
        copy: Option<&'a File>,
    ) -> Self {
        Self {
            file,
            copy,
            chunker: Chunker::new(avg_bits),
            hasher: blake3::Hasher::new(),
            buf: vec![0; (end - pos).min(1 << 20) as usize],
            at: 0,
            len: 0,
            pos,
            end,
            closed: end == size,
        }
    }

    fn next(&mut self) -> Result<Option<Chunk>> {
        loop {
            if self.at == self.len {
                self.at = 0;
                self.len = (self.end - self.pos).min(self.buf.len() as u64) as usize;
                if self.len == 0 {
                    let open = self.chunker.pending() > 0 && self.closed;
                    self.closed = false;
                    return Ok(open.then(|| self.chunk()));
                }
                read_at(self.file, &mut self.buf[..self.len], self.pos)?;
                if let Some(copy) = self.copy {
                    write_at(copy, &self.buf[..self.len], self.pos)?;
                }
            }
            let data = &self.buf[self.at..self.len];
            let cut = self.chunker.next_cut(data);
            let used = cut.unwrap_or(data.len());
            self.hasher.update(&data[..used]);
            self.at += used;
            self.pos += used as u64;
            if cut.is_some() {
                return Ok(Some(self.chunk()));
            }
        }
    }

    fn chunk(&mut self) -> Chunk {
        let hash = *self.hasher.finalize().as_bytes();
        self.hasher.reset();
        Chunk {
            end: self.pos,
            hash,
        }
    }
}

/// Reads exactly `buf.len()` bytes. The file's own position is undefined
/// afterwards.
#[cfg(unix)]
pub fn read_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
pub fn read_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(unix)]
pub fn write_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, buf, offset)
}

#[cfg(windows)]
pub fn write_at(file: &File, mut buf: &[u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_write(buf, offset)?;
        if n == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

/// Like `read_exact` but tolerates EOF; returns the number of bytes read.
pub fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(filled)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pseudo_random(len: usize, seed: u64) -> Vec<u8> {
        let mut s = seed;
        (0..len)
            .map(|_| {
                s ^= s << 13;
                s ^= s >> 7;
                s ^= s << 17;
                s as u8
            })
            .collect()
    }

    #[test]
    fn avg_bits_bounds() {
        assert_eq!(avg_bits_for(0), MIN_AVG_BITS);
        assert_eq!(avg_bits_for(100 << 20), 13);
        assert_eq!(avg_bits_for(5 << 30), 19);
        assert_eq!(avg_bits_for(u64::MAX), MAX_AVG_BITS);
    }

    fn temp(name: &str, data: &[u8]) -> File {
        let path = std::env::temp_dir().join(format!("dsync-{name}-{}", std::process::id()));
        std::fs::write(&path, data).unwrap();
        // Read and write, and gone when closed (on Windows: left behind).
        let file = File::options().read(true).write(true).open(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        file
    }

    fn all(file: &File, size: usize, bits: u8, copy: Option<&File>) -> Vec<Chunk> {
        let mut chunks = Vec::new();
        scan(file, size as u64, bits, copy, |c| {
            chunks.push(c);
            Ok(())
        })
        .unwrap();
        chunks
    }

    #[test]
    fn chunks_cover_input_and_survive_insertions() {
        let data = pseudo_random(4 << 20, 7);
        let old = all(&temp("old", &data), data.len(), 13, None);
        assert_eq!(old.last().unwrap().end, data.len() as u64);
        let mut edited = data.clone();
        edited.splice(1_000_000..1_000_000, b"inserted bytes".iter().copied());
        let new = all(&temp("new", &edited), edited.len(), 13, None);
        let known: std::collections::HashSet<_> = old.iter().map(|c| c.hash).collect();
        let reused = new.iter().filter(|c| known.contains(&c.hash)).count();
        assert!(reused + 3 >= new.len(), "reused {reused} of {}", new.len());
    }

    #[test]
    fn threads_find_the_same_chunks() {
        // Noise, a long run without natural boundaries, and noise again.
        let mut data = pseudo_random(150 << 20, 11);
        data[70 << 20..100 << 20].fill(0);
        data.truncate((150 << 20) - 12_345);
        let file = temp("threads", &data);
        for bits in [13, 19] {
            let size = data.len() as u64;
            let mut cutter = Cutter::new(&file, 0, size, size, bits, None);
            let mut one = Vec::new();
            while let Some(c) = cutter.next().unwrap() {
                one.push(c);
            }
            let copy = temp("copy", &[]);
            assert!(all(&file, data.len(), bits, Some(&copy)) == one);
            let mut copied = vec![0; data.len()];
            read_at(&copy, &mut copied, 0).unwrap();
            assert!(copied == data);
        }
    }

    #[test]
    fn streaming_matches_one_shot() {
        let data = pseudo_random(1 << 20, 3);
        let mut a = Chunker::new(13);
        let mut cuts_a = Vec::new();
        let mut rest = &data[..];
        let mut pos = 0;
        while let Some(c) = a.next_cut(rest) {
            pos += c;
            cuts_a.push(pos);
            rest = &rest[c..];
        }
        let mut b = Chunker::new(13);
        let mut cuts_b = Vec::new();
        let mut pos = 0;
        for piece in data.chunks(777) {
            let mut piece = piece;
            while let Some(c) = b.next_cut(piece) {
                pos += c;
                cuts_b.push(pos);
                piece = &piece[c..];
            }
            pos += piece.len();
        }
        assert_eq!(cuts_a, cuts_b);
    }
}
