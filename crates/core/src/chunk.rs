//! Content-defined chunking (gear hash, FastCDC-style normalized chunking).
//!
//! Chunk boundaries depend only on nearby content, so an insertion or a
//! deletion in the middle of a file shifts at most a couple of chunks. Both
//! peers chunk with the same parameters: the receiver chunks its old copy and
//! sends the chunk hashes; the sender chunks the new copy and replaces every
//! chunk the receiver already has with a reference.

use crate::error::Result;
use std::io::Read;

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

static GEAR: [u64; 256] = gear_table();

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
            self.hash = (self.hash << 1).wrapping_add(GEAR[data[i] as usize]);
            self.len += 1;
            i += 1;
            if self.len >= self.min {
                let mask = if self.len < self.avg {
                    self.mask_s
                } else {
                    self.mask_l
                };
                if self.hash & mask == 0 || self.len >= self.max {
                    self.hash = 0;
                    self.len = 0;
                    return Some(i);
                }
            }
        }
        None
    }

    pub fn pending(&self) -> usize {
        self.len
    }
}

pub type ChunkHash = [u8; 16];

pub fn chunk_hash(data: &[u8]) -> ChunkHash {
    let mut out = [0u8; 16];
    out.copy_from_slice(&blake3::hash(data).as_bytes()[..16]);
    out
}

/// Signature of a basis file: chunk hashes plus their offsets (offsets stay
/// local to the receiver; only hashes go on the wire).
pub struct Signature {
    pub avg_bits: u8,
    pub hashes: Vec<ChunkHash>,
    /// `offsets[i]..offsets[i + 1]` is chunk `i`; has `hashes.len() + 1` items.
    pub offsets: Vec<u64>,
}

pub fn signature(reader: &mut impl Read, avg_bits: u8) -> Result<Signature> {
    let mut chunker = Chunker::new(avg_bits);
    let mut buf = vec![0u8; 1 << 20];
    let mut hasher = blake3::Hasher::new();
    let mut hashes = Vec::new();
    let mut offsets = vec![0u64];
    let mut pos = 0u64;
    loop {
        let n = read_full(reader, &mut buf)?;
        if n == 0 {
            break;
        }
        let mut data = &buf[..n];
        while let Some(cut) = chunker.next_cut(data) {
            hasher.update(&data[..cut]);
            pos += cut as u64;
            push_hash(&mut hashes, &hasher);
            offsets.push(pos);
            hasher.reset();
            data = &data[cut..];
        }
        hasher.update(data);
        pos += data.len() as u64;
    }
    if chunker.pending() > 0 {
        push_hash(&mut hashes, &hasher);
        offsets.push(pos);
    }
    Ok(Signature {
        avg_bits,
        hashes,
        offsets,
    })
}

fn push_hash(hashes: &mut Vec<ChunkHash>, hasher: &blake3::Hasher) {
    let mut out = [0u8; 16];
    out.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    hashes.push(out);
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

    #[test]
    fn chunks_cover_input_and_survive_insertions() {
        let data = pseudo_random(4 << 20, 7);
        let sig = signature(&mut &data[..], 13).unwrap();
        assert_eq!(*sig.offsets.last().unwrap(), data.len() as u64);
        let mut edited = data.clone();
        edited.splice(1_000_000..1_000_000, b"inserted bytes".iter().copied());
        let sig2 = signature(&mut &edited[..], 13).unwrap();
        let known: std::collections::HashSet<_> = sig.hashes.iter().collect();
        let reused = sig2.hashes.iter().filter(|h| known.contains(h)).count();
        assert!(
            reused + 3 >= sig2.hashes.len(),
            "reused {reused} of {}",
            sig2.hashes.len()
        );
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
