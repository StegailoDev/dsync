//! Large buffers and compression contexts that are used again.
//!
//! An allocator gives blocks of this size back to the system every time. The next one
//! then costs a page fault for every 4 KiB, which is more than most of what is done
//! with the data.

use crate::error::Result;
use std::ops::{Deref, DerefMut};
use std::sync::Mutex;

/// The smallest buffer that is kept.
const SMALLEST: usize = 64 << 10;
/// A bit more than a power of two, for headers and for what does not compress.
const EXTRA: usize = 4 << 10;
const SIZES: usize = 5;
/// What may lie around unused, in bytes.
const IDLE: usize = 6 << 20;
/// Unused compression contexts.
const CONTEXTS: usize = 8;

struct Idle {
    buffers: [Vec<Box<[u8]>>; SIZES],
    bytes: usize,
}

static BUFFERS: Mutex<Idle> = Mutex::new(Idle {
    buffers: [const { Vec::new() }; SIZES],
    bytes: 0,
});

impl Idle {
    fn take(&mut self, class: usize) -> Option<Box<[u8]>> {
        let data = self.buffers[class].pop()?;
        self.bytes -= data.len();
        Some(data)
    }

    /// Returns what there is no space for.
    fn put(&mut self, class: usize, data: Box<[u8]>) -> Option<Box<[u8]>> {
        if self.bytes + data.len() > IDLE {
            return Some(data);
        }
        self.bytes += data.len();
        self.buffers[class].push(data);
        None
    }
}

/// Bytes that go back to the pool when dropped. What is in a new one is undefined.
pub struct Buffer {
    data: Box<[u8]>,
    len: usize,
}

/// Which size `len` bytes need.
fn class(len: usize) -> Option<usize> {
    if len <= SMALLEST / 4 {
        return None;
    }
    (0..SIZES).find(|class| len <= size(*class))
}

const fn size(class: usize) -> usize {
    (SMALLEST << class) + EXTRA
}

impl Buffer {
    pub fn new(len: usize) -> Self {
        let data = match class(len) {
            None => vec![0; len].into(),
            Some(class) => {
                let used = BUFFERS.lock().expect("pool lock").take(class);
                used.unwrap_or_else(|| vec![0; size(class)].into())
            }
        };
        Self { data, len }
    }

    /// Changes the size. What was in it may be lost.
    pub fn resize(&mut self, len: usize) {
        match len <= self.data.len() {
            true => self.len = len,
            false => *self = Self::new(len),
        }
    }
}

impl Default for Buffer {
    fn default() -> Self {
        Self::new(0)
    }
}

impl Deref for Buffer {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.data[..self.len]
    }
}

impl DerefMut for Buffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.data[..self.len]
    }
}

impl AsRef<[u8]> for Buffer {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        let Some(class) = class(self.data.len()).filter(|c| size(*c) == self.data.len()) else {
            return;
        };
        let data = std::mem::take(&mut self.data);
        // Freed only after the lock, as it may take a moment.
        let unused = BUFFERS.lock().expect("pool lock").put(class, data);
        drop(unused);
    }
}

static COMPRESSORS: Mutex<Vec<zstd::bulk::Compressor<'static>>> = Mutex::new(Vec::new());
static DECOMPRESSORS: Mutex<Vec<zstd::bulk::Decompressor<'static>>> = Mutex::new(Vec::new());

fn keep<T>(pool: &Mutex<Vec<T>>, context: Option<T>) {
    let mut pool = pool.lock().expect("pool lock");
    if pool.len() < CONTEXTS {
        pool.extend(context);
    }
}

#[derive(Default)]
pub struct Compressor {
    zstd: Option<zstd::bulk::Compressor<'static>>,
}

impl Compressor {
    /// Compresses into `out` and returns the size.
    pub fn compress(&mut self, data: &[u8], level: i32, out: &mut [u8]) -> Result<usize> {
        let zstd = match &mut self.zstd {
            Some(zstd) => zstd,
            none => {
                let used = COMPRESSORS.lock().expect("pool lock").pop();
                none.insert(match used {
                    Some(zstd) => zstd,
                    None => zstd::bulk::Compressor::new(level)?,
                })
            }
        };
        zstd.set_compression_level(level)?;
        // Blocks are compressed independently: a window larger than a block only
        // costs memory.
        zstd.set_parameter(zstd::zstd_safe::CParameter::WindowLog(19))?;
        Ok(zstd.compress_to_buffer(data, out)?)
    }
}

impl Drop for Compressor {
    fn drop(&mut self) {
        keep(&COMPRESSORS, self.zstd.take());
    }
}

#[derive(Default)]
pub struct Decompressor {
    zstd: Option<zstd::bulk::Decompressor<'static>>,
}

impl Decompressor {
    pub fn decompress(&mut self, data: &[u8], out: &mut [u8]) -> Result<usize> {
        let zstd = match &mut self.zstd {
            Some(zstd) => zstd,
            none => {
                let used = DECOMPRESSORS.lock().expect("pool lock").pop();
                none.insert(match used {
                    Some(zstd) => zstd,
                    None => zstd::bulk::Decompressor::new()?,
                })
            }
        };
        Ok(zstd.decompress_to_buffer(data, out)?)
    }
}

impl Drop for Decompressor {
    fn drop(&mut self) {
        keep(&DECOMPRESSORS, self.zstd.take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffers_fit_and_stay_usable() {
        for len in [0, 1, 20_000, SMALLEST, 512 << 10, (512 << 10) + 9, 9 << 20] {
            let mut buffer = Buffer::new(len);
            assert_eq!(buffer.len(), len);
            buffer.fill(7);
            assert!(buffer.iter().all(|b| *b == 7));
            buffer.resize(len / 2);
            assert_eq!(buffer.len(), len / 2);
            buffer.resize(len * 2);
            assert_eq!(buffer.len(), len * 2);
        }
    }

    #[test]
    fn contexts_change_their_level() {
        let data: Vec<u8> = (0..200_000u32)
            .flat_map(|n| (n / 7).to_le_bytes())
            .collect();
        for level in [1, 3, 9, -5, 1] {
            let mut packed = Buffer::new(zstd::zstd_safe::compress_bound(data.len()));
            let n = Compressor::default()
                .compress(&data, level, &mut packed)
                .unwrap();
            let mut out = Buffer::new(data.len());
            let len = Decompressor::default()
                .decompress(&packed[..n], &mut out)
                .unwrap();
            assert!(len == data.len() && out[..] == data[..]);
        }
    }
}
