//! What requests send along.
//!
//! Files are read while they are being sent. So the number of requests at the
//! same time does not depend on how much fits into memory. What comes from another
//! server is passed on in the same way.

use super::hash::Hasher;
use crate::chunk::read_at;
use crate::error::Result;
use crate::limit::Limiter;
use crate::pool::Buffer;
use crate::stats::Stats;
use bytes::Bytes;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use std::fs::File;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::Sleep;

/// Bytes handed over at once.
const PIECE: u64 = 256 << 10;

/// The contents of a request, for as many attempts as it takes.
#[derive(Clone, Default)]
pub struct Contents {
    data: Data,
    /// Counts what is sent.
    stats: Option<Arc<Stats>>,
    /// Bytes that the current attempt has sent.
    taken: Arc<AtomicU64>,
    limit: Arc<Limiter>,
}

#[derive(Clone)]
enum Data {
    Memory(Bytes),
    File(Range),
}

impl Default for Data {
    fn default() -> Self {
        Data::Memory(Bytes::new())
    }
}

/// Some bytes of a file. They must still have their hash when they are sent.
#[derive(Clone)]
pub struct Range {
    pub file: Arc<File>,
    pub offset: u64,
    pub len: u64,
    pub hash: [u8; 32],
    /// The hash is that of a part, not of a whole file.
    pub is_part: bool,
}

impl<T: Into<Bytes>> From<T> for Contents {
    fn from(data: T) -> Self {
        Self {
            data: Data::Memory(data.into()),
            ..Self::default()
        }
    }
}

impl Contents {
    pub fn file(range: Range) -> Self {
        Self {
            data: Data::File(range),
            ..Self::default()
        }
    }

    /// Tells in `taken` how much an attempt has sent.
    pub fn watched(self, taken: &Arc<AtomicU64>) -> Self {
        Self {
            taken: taken.clone(),
            ..self
        }
    }

    pub fn counted(self, stats: &Arc<Stats>) -> Self {
        Self {
            stats: Some(stats.clone()),
            ..self.limited(stats)
        }
    }

    /// Not faster than the user allows.
    pub fn limited(self, stats: &Stats) -> Self {
        Self {
            limit: stats.up.clone(),
            ..self
        }
    }

    /// In hex digits.
    pub async fn sha256(&self) -> Result<String> {
        let range = match &self.data {
            Data::Memory(data) => return Ok(super::s3::sha256(data)),
            Data::File(range) => range.clone(),
        };
        spawn_blocking(move || {
            let mut hasher = ring::digest::Context::new(&ring::digest::SHA256);
            let mut buf = vec![0; PIECE.min(range.len) as usize];
            let mut done = 0;
            while done < range.len {
                let n = (range.len - done).min(PIECE) as usize;
                read_at(&range.file, &mut buf[..n], range.offset + done)?;
                hasher.update(&buf[..n]);
                done += n as u64;
            }
            Ok(crate::wire::hex(hasher.finish().as_ref()))
        })
        .await?
    }

    /// For one attempt.
    pub fn payload(&self) -> Payload {
        self.taken.store(0, Relaxed);
        let progress = Progress::new(self.stats.clone(), self.taken.clone());
        let source = match &self.data {
            Data::Memory(data) => Source::Memory(data.clone()),
            Data::File(range) => Source::File(Reading {
                hasher: Some(Hasher::new(range.is_part.then_some(range.offset))),
                range: range.clone(),
                at: 0,
                next: None,
            }),
        };
        Payload::new(source, progress, self.limit.clone())
    }
}

/// How far an attempt has come.
pub struct Progress {
    taken: Arc<AtomicU64>,
    changed: AtomicBool,
    /// Nobody waits for it any more.
    over: AtomicBool,
    /// Of what was passed on completely.
    hash: Mutex<Option<[u8; 32]>>,
    counted: Mutex<Option<(Arc<Stats>, u64)>>,
}

impl Progress {
    fn new(stats: Option<Arc<Stats>>, taken: Arc<AtomicU64>) -> Arc<Self> {
        Arc::new(Self {
            taken,
            changed: AtomicBool::new(false),
            over: AtomicBool::new(false),
            hash: Mutex::default(),
            counted: Mutex::new(stats.map(|stats| (stats, 0))),
        })
    }

    pub fn hash(&self) -> Option<[u8; 32]> {
        *self.hash.lock().expect("hash")
    }

    pub fn taken(&self) -> u64 {
        self.taken.load(Relaxed)
    }

    /// Whether the contents are not what they should be. Another attempt would not help.
    pub fn has_changed(&self) -> bool {
        self.changed.load(Relaxed)
    }

    fn take(&self, bytes: u64) {
        self.taken.fetch_add(bytes, Relaxed);
        if let Some((stats, counted)) = &mut *self.counted.lock().expect("progress") {
            Stats::add(&stats.literal_bytes, bytes);
            Stats::add(&stats.payload_bytes, bytes);
            *counted += bytes;
        }
    }

    /// What was sent is of no use, and no more is to be sent.
    fn forget(&self) {
        self.over.store(true, Relaxed);
        if let Some((stats, counted)) = self.counted.lock().expect("progress").take() {
            stats.literal_bytes.fetch_sub(counted, Relaxed);
            stats.payload_bytes.fetch_sub(counted, Relaxed);
        }
    }
}

/// Someone who waits for the end of an attempt. Until it is `done`, all of it is
/// in vain.
pub struct Attempt {
    pub progress: Arc<Progress>,
    is_done: bool,
}

impl Attempt {
    pub fn done(mut self) {
        self.is_done = true;
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if !self.is_done {
            self.progress.forget();
        }
    }
}

/// The body of a request.
pub struct Payload {
    source: Source,
    progress: Arc<Progress>,
    limit: Arc<Limiter>,
    /// Read, but not handed over yet.
    held: Bytes,
    /// Its next piece has got a turn.
    has_turn: bool,
    /// Until that comes.
    pause: Option<Pin<Box<Sleep>>>,
}

enum Source {
    Memory(Bytes),
    File(Reading),
    Passing(Passing),
}

/// What another server sends.
struct Passing {
    body: Incoming,
    left: u64,
    hasher: Hasher,
    expected: Option<[u8; 32]>,
}

/// Reads one piece ahead.
struct Reading {
    range: Range,
    /// Handed over so far.
    at: u64,
    hasher: Option<Hasher>,
    next: Option<JoinHandle<Read>>,
}

type Read = io::Result<(Buffer, Hasher)>;

impl Default for Payload {
    fn default() -> Self {
        Contents::default().payload()
    }
}

impl Payload {
    fn new(source: Source, progress: Arc<Progress>, limit: Arc<Limiter>) -> Self {
        Self {
            source,
            progress,
            limit,
            held: Bytes::new(),
            has_turn: false,
            pause: None,
        }
    }

    /// Passes on `len` bytes. They may have an `expected` hash.
    pub fn passing(
        body: Incoming,
        len: u64,
        hasher: Hasher,
        expected: Option<[u8; 32]>,
        stats: &Arc<Stats>,
    ) -> Self {
        let source = Source::Passing(Passing {
            body,
            left: len,
            hasher,
            expected,
        });
        let progress = Progress::new(Some(stats.clone()), Arc::default());
        Self::new(source, progress, stats.up.clone())
    }

    pub fn progress(&self) -> Arc<Progress> {
        self.progress.clone()
    }

    pub fn attempt(&self) -> Attempt {
        Attempt {
            progress: self.progress.clone(),
            is_done: false,
        }
    }

    /// Bytes that are still to be sent.
    pub fn left(&self) -> u64 {
        let source = match &self.source {
            Source::Memory(data) => data.len() as u64,
            Source::File(reading) => reading.range.len - reading.at,
            Source::Passing(passing) => passing.left,
        };
        source + self.held.len() as u64
    }
}

impl Reading {
    fn start(&mut self) {
        let len = (self.range.len - self.at).min(PIECE);
        let Some(mut hasher) = self.hasher.take().filter(|_| len > 0) else {
            return;
        };
        let (file, offset) = (self.range.file.clone(), self.range.offset + self.at);
        self.next = Some(spawn_blocking(move || {
            let mut data = Buffer::new(len as usize);
            read_at(&file, &mut data, offset)?;
            hasher.update(&data);
            Ok((data, hasher))
        }));
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<io::Result<Bytes>>> {
        if self.next.is_none() {
            self.start();
        }
        let Some(next) = &mut self.next else {
            return Poll::Ready(None);
        };
        let read = ready!(Pin::new(next).poll(cx));
        self.next = None;
        let (data, hasher) = match read.map_err(io::Error::other).and_then(|r| r) {
            Ok(read) => read,
            Err(e) => return Poll::Ready(Some(Err(e))),
        };
        self.at += data.len() as u64;
        if self.at < self.range.len {
            self.hasher = Some(hasher);
            self.start();
        } else if hasher.finish() != self.range.hash {
            // Without the last piece, the server takes nothing.
            return Poll::Ready(Some(Err(io::ErrorKind::InvalidData.into())));
        }
        Poll::Ready(Some(Ok(Bytes::from_owner(data))))
    }
}

impl Passing {
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        progress: &Progress,
    ) -> Poll<Option<io::Result<Bytes>>> {
        loop {
            let frame = match ready!(Pin::new(&mut self.body).poll_frame(cx)) {
                Some(frame) => frame.map_err(io::Error::other),
                None if self.left == 0 => return Poll::Ready(None),
                None => Err(io::ErrorKind::ConnectionReset.into()),
            };
            let data = match frame.map(Frame::into_data) {
                Ok(Ok(data)) => data,
                Ok(Err(_)) => continue,
                Err(e) => return Poll::Ready(Some(Err(e))),
            };
            let Some(left) = self.left.checked_sub(data.len() as u64) else {
                return Poll::Ready(Some(Err(io::ErrorKind::ConnectionReset.into())));
            };
            self.left = left;
            self.hasher.update(&data);
            if left == 0 {
                let hash = self.hasher.finish();
                if self.expected.is_some_and(|expected| expected != hash) {
                    return Poll::Ready(Some(Err(io::ErrorKind::InvalidData.into())));
                }
                *progress.hash.lock().expect("hash") = Some(hash);
            }
            return Poll::Ready(Some(Ok(data)));
        }
    }
}

impl Body for Payload {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let this = self.get_mut();
        if this.progress.over.load(Relaxed) {
            return Poll::Ready(Some(Err(io::ErrorKind::Interrupted.into())));
        }
        while this.held.is_empty() {
            let piece = match &mut this.source {
                Source::Memory(data) if data.is_empty() => None,
                Source::Memory(data) => Some(Ok(data.split_to(data.len().min(PIECE as usize)))),
                Source::File(reading) => ready!(reading.poll(cx)),
                Source::Passing(passing) => ready!(passing.poll(cx, &this.progress)),
            };
            match piece {
                Some(Ok(data)) => this.held = data,
                Some(Err(e)) => {
                    let gone = [io::ErrorKind::InvalidData, io::ErrorKind::UnexpectedEof];
                    if gone.contains(&e.kind()) {
                        this.progress.changed.store(true, Relaxed);
                    }
                    return Poll::Ready(Some(Err(e)));
                }
                None => return Poll::Ready(None),
            }
        }
        let len = this.held.len().min(this.limit.piece());
        if !std::mem::replace(&mut this.has_turn, true) {
            let turn = this.limit.turn(len);
            let sleep = turn.map(|turn| tokio::time::sleep_until(turn.into()));
            this.pause = sleep.map(Box::pin);
        }
        if let Some(pause) = &mut this.pause {
            ready!(pause.as_mut().poll(cx));
        }
        this.pause = None;
        this.has_turn = false;
        this.progress.take(len as u64);
        Poll::Ready(Some(Ok(Frame::data(this.held.split_to(len)))))
    }

    fn is_end_stream(&self) -> bool {
        self.left() == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[test]
    fn sends_what_was_hashed() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(sends());
    }

    async fn sends() {
        let path = std::env::temp_dir().join(format!("dsync-payload-{}", std::process::id()));
        let data: Vec<u8> = (0..700_000u32)
            .map(|i| (i.wrapping_mul(i) >> 7) as u8)
            .collect();
        std::fs::write(&path, &data).unwrap();
        let (offset, len) = (1024, 600_000);
        let part = &data[1024..][..600_000];
        let range = |hash| Range {
            file: Arc::new(File::open(&path).unwrap()),
            offset,
            len,
            hash,
            is_part: false,
        };
        let stats = Arc::new(Stats::default());
        let sent = || stats.literal_bytes.load(Relaxed);

        let contents = Contents::file(range(*blake3::hash(part).as_bytes())).counted(&stats);
        assert_eq!(
            contents.sha256().await.unwrap(),
            super::super::s3::sha256(part)
        );
        for attempt in 1..=2 {
            let payload = contents.payload();
            assert_eq!(payload.size_hint().exact(), Some(len));
            assert_eq!(payload.collect().await.unwrap().to_bytes(), part);
            assert_eq!(sent(), attempt * len);
        }

        // The last piece does not come if the file has changed.
        let payload = Contents::file(range([0; 32])).counted(&stats).payload();
        let attempt = payload.attempt();
        assert!(payload.collect().await.is_err());
        assert!(attempt.progress.has_changed() && attempt.progress.taken() < len);
        assert!(sent() > 2 * len);
        drop(attempt);
        assert_eq!(sent(), 2 * len);

        // Nor if nobody wants it any more.
        let payload = contents.payload();
        drop(payload.attempt());
        assert!(payload.collect().await.is_err());
        assert_eq!(sent(), 2 * len);
        std::fs::remove_file(path).unwrap();
    }
}
