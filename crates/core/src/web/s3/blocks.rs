//! Finds parts of one version of a large file in another one.
//!
//! An object says in its metadata what its blocks are. Whoever has another
//! version of the file, uploading or downloading, looks for them there, also at
//! other offsets. There is little space for metadata, 2 KB for everything, so a
//! file has at most [`MOST`] blocks.
//!
//! To find a block without comparing it at every offset, it has an anchor: the
//! place in it where a hash of the last 64 bytes is the smallest. Such places
//! are rare, and are the same wherever the block is.

use super::super::hash::{Hashes, hash_file, hash_of_part, in_parallel, merge, whole_of};
use super::super::http::{base64, unbase64};
use crate::chunk::{GEAR, read_at};
use crate::error::Result;
use std::collections::{BTreeSet, HashMap};
use std::fs::File;

const MOST: u64 = 56;
const UNIT: u64 = 1 << 20;
/// The anchor's hash and offset, and the first bytes of the block's hash.
const RECORD: usize = 4 + 4 + STRONG;
const STRONG: usize = 12;
/// In front of the encoded blocks, in case that there will be others.
const VERSION: &str = "1";
/// Bytes that the hash of a place depends on.
const WINDOW: usize = 64;
/// Smaller hashes than this are anchors. The others are not rare enough.
const NO_ANCHOR: u32 = u32::MAX;
/// A [`UNIT`], so that what is read at once can be hashed at once.
const BUFFER: usize = UNIT as usize;
/// How much a thread searches at a time.
const SLICE: u64 = 8 << 20;
/// Places where a block could be that are looked at. Files that repeat the same
/// again and again have many.
const TRIES: usize = 8;

#[derive(Clone, Copy, Debug)]
struct Block {
    anchor: u32,
    at: u32,
    hash: [u8; STRONG],
}

/// Something that both files contain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Match {
    /// Where it is in the object.
    pub object: u64,
    /// Where it is in the file.
    pub file: u64,
    pub len: u64,
}

fn block_size(size: u64) -> u64 {
    size.div_ceil(MOST).next_multiple_of(UNIT)
}

/// Offset and length of a block.
fn block(size: u64, index: u64) -> (u64, u64) {
    crate::partial::segment(size, block_size(size), index)
}

/// Describes the contents of a file, and hashes it with parts of `part` bytes in
/// the same pass. The description is empty if there is none.
pub fn describe(file: &File, size: u64, part: u64) -> Result<(Hashes, String)> {
    if size <= part || block_size(size) > u64::from(u32::MAX) {
        return Ok((hash_file(file, size, part)?, String::new()));
    }
    let blocks = in_parallel(size.div_ceil(block_size(size)), |i| {
        let (offset, len) = block(size, i);
        let mut hasher = blake3::Hasher::new();
        let mut finder = Finder::default();
        let mut units = Vec::new();
        let mut at = offset;
        read(file, offset, len, |data| {
            hasher.update(data);
            finder.lowest(data);
            units.push(hash_of_part(data, at));
            at += data.len() as u64;
        })?;
        let (hash, at) = finder.found;
        let mut record = [0; RECORD];
        let anchor = u32::try_from(hash >> 16).unwrap_or(NO_ANCHOR);
        record[..4].copy_from_slice(&anchor.to_le_bytes());
        record[4..8].copy_from_slice(&(at as u32).to_le_bytes());
        record[8..].copy_from_slice(&hasher.finalize().as_bytes()[..STRONG]);
        Ok((record, units))
    })?;
    let (records, units): (Vec<_>, Vec<_>) = blocks.into_iter().unzip();
    let parts: Vec<_> = units
        .concat()
        .chunks((part / UNIT) as usize)
        .map(merge)
        .collect();
    let hashes = Hashes {
        whole: whole_of(&parts),
        parts,
    };
    let description = format!("{VERSION}{}", base64(&records.concat()));
    Ok((hashes, description))
}

fn parse(blocks: &str, object_size: u64) -> Option<Vec<Block>> {
    let data = unbase64(blocks.strip_prefix(VERSION)?).ok()?;
    let count = object_size.div_ceil(block_size(object_size).max(1));
    if object_size == 0 || data.len() as u64 != count * RECORD as u64 {
        return None;
    }
    let number = |b: &[u8]| u32::from_le_bytes(b.try_into().expect("4 bytes"));
    let records = data.chunks_exact(RECORD);
    let blocks = records.map(|r| Block {
        anchor: number(&r[..4]),
        at: number(&r[4..8]),
        hash: r[8..].try_into().expect("the rest"),
    });
    Some(blocks.collect())
}

/// Looks for the blocks of an object in a file. What is found is in the order
/// of the object and as long as possible.
pub fn search(file: &File, size: u64, blocks: &str, object_size: u64) -> Result<Vec<Match>> {
    let Some(blocks) = parse(blocks, object_size) else {
        return Ok(Vec::new());
    };
    let places = places(file, size, &blocks, object_size)?;
    let is_at = |i: u64, offset: u64| -> Result<bool> {
        let len = block(object_size, i).1;
        if offset.checked_add(len).is_none_or(|end| end > size) {
            return Ok(false);
        }
        let mut hasher = blake3::Hasher::new();
        read(file, offset, len, |data| {
            hasher.update(data);
        })?;
        Ok(hasher.finalize().as_bytes()[..STRONG] == blocks[i as usize].hash)
    };
    let mut found = in_parallel(blocks.len() as u64, |i| {
        let own = block(object_size, i).0;
        // Most did not move.
        let mut places: Vec<_> = places[i as usize].iter().copied().collect();
        places.sort_by_key(|place| place.abs_diff(own));
        if blocks[i as usize].anchor == NO_ANCHOR {
            places.push(own);
        }
        for place in places.into_iter().take(TRIES) {
            if is_at(i, place)? {
                return Ok(Some(place));
            }
        }
        Ok(None)
    })?;
    // Those without an anchor may have moved with what is in front of them.
    for i in 1..found.len() {
        if let (None, Some(before)) = (found[i], found[i - 1]) {
            let place = before + block(object_size, i as u64 - 1).1;
            if blocks[i].anchor == NO_ANCHOR && is_at(i as u64, place)? {
                found[i] = Some(place);
            }
        }
    }
    let mut matches: Vec<Match> = Vec::new();
    for (i, place) in (0..).zip(found) {
        let Some(place) = place else { continue };
        let (object, len) = block(object_size, i);
        match matches.last_mut() {
            Some(m) if m.object + m.len == object && m.file + m.len == place => m.len += len,
            _ => matches.push(Match {
                object,
                file: place,
                len,
            }),
        }
    }
    Ok(matches)
}

/// Where in the file the blocks could be, according to their anchors.
fn places(
    file: &File,
    size: u64,
    blocks: &[Block],
    object_size: u64,
) -> Result<Vec<BTreeSet<u64>>> {
    let mut wanted: HashMap<u32, Vec<usize>> = HashMap::new();
    for (i, block) in blocks.iter().enumerate() {
        if block.anchor != NO_ANCHOR {
            wanted.entry(block.anchor).or_default().push(i);
        }
    }
    let mut places = vec![BTreeSet::new(); blocks.len()];
    let Some(highest) = wanted.keys().max() else {
        return Ok(places);
    };
    let limit = (u64::from(*highest) + 1) << 16;
    let found = in_parallel(size.div_ceil(SLICE), |i| {
        // The first places depend on what is in front of them.
        let from = (i * SLICE).saturating_sub(WINDOW as u64 - 1);
        let to = size.min((i + 1) * SLICE);
        let mut finder = Finder::default();
        let mut found = Vec::new();
        read(file, from, to - from, |data| {
            finder.below(limit, data, |hash, at| {
                if let Some(blocks) = wanted.get(&((hash >> 16) as u32)) {
                    found.extend(blocks.iter().map(|i| (*i, from + at)));
                }
            });
        })?;
        Ok(found)
    })?;
    for (i, at) in found.into_iter().flatten() {
        let Some(place) = at.checked_sub(blocks[i].at.into()) else {
            continue;
        };
        let fits = place + block(object_size, i as u64).1 <= size;
        if fits && places[i].len() < 1000 {
            places[i].insert(place);
        }
    }
    Ok(places)
}

fn read(file: &File, offset: u64, len: u64, mut each: impl FnMut(&[u8])) -> Result<()> {
    let mut buf = vec![0; (BUFFER as u64).min(len) as usize];
    let mut done = 0;
    while done < len {
        let n = (len - done).min(BUFFER as u64) as usize;
        read_at(file, &mut buf[..n], offset + done)?;
        each(&buf[..n]);
        done += n as u64;
    }
    Ok(())
}

/// Hashes the last bytes at every place.
struct Finder {
    hash: u64,
    /// Bytes so far.
    done: u64,
    /// The smallest hash and where it was.
    found: (u64, u64),
}

impl Default for Finder {
    fn default() -> Self {
        Self {
            hash: 0,
            done: 0,
            found: (u64::MAX, 0),
        }
    }
}

impl Finder {
    /// Takes in what is in front of the first complete window, and returns the
    /// rest.
    fn start<'a>(&mut self, data: &'a [u8]) -> &'a [u8] {
        let missing = (WINDOW as u64 - 1).saturating_sub(self.done) as usize;
        let (first, rest) = data.split_at(missing.min(data.len()));
        for b in first {
            self.hash = roll(self.hash, *b);
        }
        self.done += first.len() as u64;
        rest
    }

    fn lowest(&mut self, data: &[u8]) {
        let data = self.start(data);
        let (mut hash, mut lowest) = (self.hash, self.found.0);
        for (i, b) in data.iter().enumerate() {
            hash = roll(hash, *b);
            if hash < lowest {
                lowest = hash;
                self.found = (hash, self.done + i as u64);
            }
        }
        self.hash = hash;
        self.done += data.len() as u64;
    }

    fn below(&mut self, limit: u64, data: &[u8], mut found: impl FnMut(u64, u64)) {
        let data = self.start(data);
        let mut hash = self.hash;
        for (i, b) in data.iter().enumerate() {
            hash = roll(hash, *b);
            if hash < limit {
                found(hash, self.done + i as u64);
            }
        }
        self.hash = hash;
        self.done += data.len() as u64;
    }
}

fn roll(hash: u64, b: u8) -> u64 {
    (hash << 1).wrapping_add(GEAR[b as usize])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noise(seed: u32, len: usize) -> Vec<u8> {
        let mut x = seed;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as u8
        };
        (0..len).map(|_| next()).collect()
    }

    fn check(name: &str, object: &[u8], file: &[u8]) -> Vec<Match> {
        let path = |n: &str| {
            let name = format!("dsync-blocks-{}-{name}-{n}", std::process::id());
            std::env::temp_dir().join(name)
        };
        std::fs::write(path("a"), object).unwrap();
        std::fs::write(path("b"), file).unwrap();
        let open = |n| File::open(path(n)).unwrap();
        let size = object.len() as u64;
        let (hashes, blocks) = describe(&open("a"), size, 8 << 20).unwrap();
        assert_eq!(hashes, hash_file(&open("a"), size, 8 << 20).unwrap());
        assert!(blocks.len() < 1600, "{}", blocks.len());
        let found = search(&open("b"), file.len() as u64, &blocks, object.len() as u64);
        for n in ["a", "b"] {
            std::fs::remove_file(path(n)).unwrap();
        }
        let found = found.unwrap();
        for m in &found {
            let range = |from: u64| from as usize..(from + m.len) as usize;
            assert!(object[range(m.object)] == file[range(m.file)], "{m:?}");
        }
        found
    }

    #[test]
    fn finds_what_has_moved() {
        let old = noise(1, 20 << 20);
        let len = |found: &[Match]| found.iter().map(|m| m.len).sum::<u64>();
        assert_eq!(
            check("same", &old, &old),
            [Match {
                object: 0,
                file: 0,
                len: 20 << 20
            }]
        );
        // Something is inserted, replaced and added.
        let mut new = old.clone();
        new.splice(5_000_000..5_000_000, noise(2, 777));
        new[12_000_000] ^= 1;
        new.extend(noise(3, 100_000));
        for (name, a, b) in [("up", &old, &new), ("down", &new, &old)] {
            let found = check(name, a, b);
            assert!(len(&found) >= 17 << 20, "{name} {found:?}");
        }
        assert!(check("other", &old, &noise(4, 20 << 20)).is_empty());
        assert!(check("short", &old, &old[..1000]).is_empty());
        assert!(check("empty", &old, &[]).is_empty());
    }

    #[test]
    fn copes_with_repetitions() {
        let zeros = vec![0; 20 << 20];
        let found = check("zeros", &zeros, &zeros[..18 << 20]);
        assert_eq!(found.iter().map(|m| m.len).sum::<u64>(), 18 << 20);
        let text = b"the same line again\n".repeat(1 << 20);
        let mut moved = b"but not here\n".to_vec();
        moved.extend(&text);
        // Nothing in it is rare enough to be found, but it is not wrong either.
        check("text", &text, &moved);
        assert_eq!(check("lines", &text, &text).len(), 1);
    }

    #[test]
    fn ignores_nonsense() {
        let size = 20 << 20;
        for text in ["", "1", "2AAAA", "1AAAA", "1%%%%"] {
            assert!(parse(text, size).is_none(), "{text}");
        }
        assert!(parse("1", 0).is_none());
    }
}
