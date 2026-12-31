//! Compact binary encoding and stream framing.
//!
//! Every frame is `[u32 LE length][u8 type][payload]`, where `length` covers
//! the type byte and the payload. Payload fields use LEB128 varints.

use crate::bail;
use crate::error::Result;
use crate::pool::Buffer;
use crate::proto::{MOVED, T_MOVED};
use bytes::Bytes;

pub const MAX_FRAME: usize = 32 * 1024 * 1024;

/// Builder for one frame. The 5-byte header is reserved up front so the
/// finished frame can be handed to QUIC as a single zero-copy `Bytes`.
pub struct Frame {
    buf: Vec<u8>,
}

impl Frame {
    pub fn new(ty: u8) -> Self {
        Self::with_capacity(ty, 64)
    }

    pub fn with_capacity(ty: u8, cap: usize) -> Self {
        let mut buf = Vec::with_capacity(cap + 5);
        buf.extend_from_slice(&[0, 0, 0, 0, ty]);
        Self { buf }
    }

    pub fn len(&self) -> usize {
        self.buf.len() - 5
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn u8(&mut self, v: u8) -> &mut Self {
        self.buf.push(v);
        self
    }

    pub fn var(&mut self, mut v: u64) -> &mut Self {
        loop {
            let byte = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                self.buf.push(byte);
                return self;
            }
            self.buf.push(byte | 0x80);
        }
    }

    pub fn i64(&mut self, v: i64) -> &mut Self {
        self.var(((v << 1) ^ (v >> 63)) as u64)
    }

    pub fn bytes(&mut self, v: &[u8]) -> &mut Self {
        self.var(v.len() as u64);
        self.buf.extend_from_slice(v);
        self
    }

    pub fn str(&mut self, v: &str) -> &mut Self {
        self.bytes(v.as_bytes())
    }

    pub fn raw(&mut self, v: &[u8]) -> &mut Self {
        self.buf.extend_from_slice(v);
        self
    }

    /// Mutable access to the payload tail, for codecs that write in place.
    pub fn vec_mut(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    pub fn finish(mut self) -> Bytes {
        let len = (self.buf.len() - 4) as u32;
        self.buf[..4].copy_from_slice(&len.to_le_bytes());
        Bytes::from(self.buf)
    }
}

/// A frame with a large block of data that is read right into its place.
pub struct Block {
    ty: u8,
    buffer: Buffer,
}

impl Block {
    const HEADER: usize = 5;

    /// `len` bytes of payload.
    pub fn new(ty: u8, len: usize) -> Self {
        let buffer = Buffer::new(Self::HEADER + len);
        Self { ty, buffer }
    }

    pub fn payload(&mut self) -> &mut [u8] {
        &mut self.buffer[Self::HEADER..]
    }

    /// Changes the size. What was in it is lost if it gets larger.
    pub fn set_len(&mut self, len: usize) {
        self.buffer.resize(Self::HEADER + len);
    }

    pub fn finish(mut self) -> Bytes {
        let len = (self.buffer.len() - 4) as u32;
        self.buffer[..4].copy_from_slice(&len.to_le_bytes());
        self.buffer[4] = self.ty;
        Bytes::from_owner(self.buffer)
    }
}

pub struct Dec<'a> {
    b: &'a [u8],
    p: usize,
}

impl<'a> Dec<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Self { b, p: 0 }
    }

    pub fn u8(&mut self) -> Result<u8> {
        let Some(&v) = self.b.get(self.p) else {
            bail!("truncated frame");
        };
        self.p += 1;
        Ok(v)
    }

    pub fn var(&mut self) -> Result<u64> {
        let mut out = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = self.u8()?;
            if shift >= 64 {
                bail!("varint overflow");
            }
            out |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(out);
            }
            shift += 7;
        }
    }

    pub fn usize(&mut self) -> Result<usize> {
        let v = self.var()?;
        usize::try_from(v).map_err(|_| crate::err!("value too large"))
    }

    pub fn i64(&mut self) -> Result<i64> {
        let v = self.var()?;
        Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
    }

    pub fn raw(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.b.len() - self.p < n {
            bail!("truncated frame");
        }
        let out = &self.b[self.p..self.p + n];
        self.p += n;
        Ok(out)
    }

    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.usize()?;
        self.raw(n)
    }

    pub fn str(&mut self) -> Result<&'a str> {
        Ok(std::str::from_utf8(self.bytes()?)?)
    }

    pub fn hash32(&mut self) -> Result<[u8; 32]> {
        let mut h = [0u8; 32];
        h.copy_from_slice(self.raw(32)?);
        Ok(h)
    }

    pub fn rest(&mut self) -> &'a [u8] {
        let out = &self.b[self.p..];
        self.p = self.b.len();
        out
    }

    pub fn is_empty(&self) -> bool {
        self.p >= self.b.len()
    }
}

/// Reads one frame into `buf`. Returns `None` on a clean end of stream.
pub async fn read_frame(r: &mut quinn::RecvStream, buf: &mut Vec<u8>) -> Result<Option<u8>> {
    let (ty, len) = match read_header(r).await? {
        Some((T_MOVED, _)) => {
            buf.clear();
            return Ok(Some(T_MOVED));
        }
        Some(header) => header,
        None => return Ok(None),
    };
    buf.clear();
    buf.resize(len, 0);
    read_payload(r, ty, buf).await.map(Some)
}

/// The same for frames that are large.
pub async fn read_block(r: &mut quinn::RecvStream) -> Result<Option<(u8, Buffer)>> {
    let Some((ty, len)) = read_header(r).await? else {
        return Ok(None);
    };
    let mut buf = Buffer::new(len);
    let ty = read_payload(r, ty, &mut buf).await?;
    Ok(Some((ty, buf)))
}

/// The type of a frame and the size of its payload.
async fn read_header(r: &mut quinn::RecvStream) -> Result<Option<(u8, usize)>> {
    let mut header = [0u8; 5];
    match r.read_exact(&mut header).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(0)) => return Ok(None),
        Err(quinn::ReadExactError::FinishedEarly(_)) => bail!("stream ended inside a frame"),
        Err(quinn::ReadExactError::ReadError(e)) => return Ok(Some((moved(e)?, 0))),
    }
    let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
    if len == 0 || len > MAX_FRAME {
        bail!("invalid frame length {len}");
    }
    Ok(Some((header[4], len - 1)))
}

async fn read_payload(r: &mut quinn::RecvStream, ty: u8, buf: &mut [u8]) -> Result<u8> {
    match r.read_exact(buf).await {
        Ok(()) => Ok(ty),
        Err(quinn::ReadExactError::FinishedEarly(_)) => bail!("stream ended inside a frame"),
        Err(quinn::ReadExactError::ReadError(e)) => moved(e),
    }
}

fn moved(e: quinn::ReadError) -> Result<u8> {
    match e {
        quinn::ReadError::Reset(code) if code == quinn::VarInt::from_u32(MOVED) => Ok(T_MOVED),
        e => Err(e.into()),
    }
}

pub async fn write(s: &mut quinn::SendStream, frame: Bytes) -> Result<()> {
    s.write_chunk(frame).await?;
    Ok(())
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 15) as usize] as char);
    }
    out
}

pub fn unhex(s: &str) -> Result<Vec<u8>> {
    let s = s.trim();
    if s.len() % 2 != 0 {
        bail!("invalid hex string");
    }
    let nib = |c: u8| -> Result<u8> {
        Ok(match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => bail!("invalid hex string"),
        })
    };
    s.as_bytes()
        .chunks(2)
        .map(|p| Ok(nib(p[0])? << 4 | nib(p[1])?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_roundtrip() {
        let mut f = Frame::new(1);
        let values = [0u64, 1, 127, 128, 300, u32::MAX as u64, u64::MAX];
        for v in values {
            f.var(v);
        }
        f.i64(-5).i64(i64::MIN).i64(i64::MAX).str("héllo");
        let bytes = f.finish();
        let mut d = Dec::new(&bytes[5..]);
        for v in values {
            assert_eq!(d.var().unwrap(), v);
        }
        assert_eq!(d.i64().unwrap(), -5);
        assert_eq!(d.i64().unwrap(), i64::MIN);
        assert_eq!(d.i64().unwrap(), i64::MAX);
        assert_eq!(d.str().unwrap(), "héllo");
        assert!(d.is_empty());
    }

    #[test]
    fn hex_roundtrip() {
        let data = [0u8, 1, 0xab, 0xff];
        assert_eq!(unhex(&hex(&data)).unwrap(), data);
    }
}
