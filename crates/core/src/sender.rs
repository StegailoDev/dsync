//! Source side of a session: announces the file list and streams file data.

use crate::chunk::{self, Chunk, ChunkHash};
use crate::error::{Context, Error, Result};
use crate::event::{Event, Events};
use crate::lanes::{Lanes, first};
use crate::proto::*;
use crate::scan::{Excludes, SourceTree, join_safe, scan_source, system_time_ns};
use crate::stats::Stats;
use crate::wire::{self, Dec, Frame, read_frame};
use crate::{bail, err};
use bytes::Bytes;
use std::collections::HashMap;
use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, mpsc::Receiver};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

/// Raw bytes per data frame.
pub const BLOCK: usize = 512 * 1024;
/// Files sent whole are split into segments of this size, each on its own
/// stream (and possibly its own lane), written in parallel by the receiver.
pub const SEGMENT: u64 = 8 << 20;
const LIST_FRAME_BYTES: usize = 256 * 1024;

pub const WANT_CHECK: u8 = 1;
pub const WANT_SIG: u8 = 2;

pub struct Want {
    pub index: u64,
    pub check: Option<[u8; 32]>,
    pub sig: Option<(u8, Vec<ChunkHash>)>,
}

impl Want {
    pub fn decode(payload: &[u8]) -> Result<Self> {
        let mut d = Dec::new(payload);
        let index = d.var()?;
        let flags = d.u8()?;
        let check = if flags & WANT_CHECK != 0 {
            Some(d.hash32()?)
        } else {
            None
        };
        let sig = if flags & WANT_SIG != 0 {
            let bits = d.u8()?;
            let n = d.usize()?;
            let raw = d.raw(n.checked_mul(16).ok_or_else(|| err!("bad signature"))?)?;
            let hashes = raw
                .chunks_exact(16)
                .map(|c| c.try_into().expect("16-byte chunk"))
                .collect();
            Some((bits, hashes))
        } else {
            None
        };
        Ok(Self { index, check, sig })
    }
}

pub struct SenderOutcome {
    pub receiver: Totals,
}

pub async fn run_sender(
    lanes: Arc<Lanes>,
    cs: quinn::SendStream,
    mut cr: quinn::RecvStream,
    path: String,
    opts: Arc<Options>,
    stats: Arc<Stats>,
    events: Events,
) -> Result<SenderOutcome> {
    let excludes = Excludes::new(&opts.excludes);
    let tree = tokio::task::spawn_blocking(move || scan_source(&path, &excludes)).await??;
    for e in &tree.entries {
        match e.kind {
            Kind::File => {
                Stats::add(&stats.files, 1);
                Stats::add(&stats.bytes, e.size);
            }
            Kind::Dir => Stats::add(&stats.dirs, 1),
            Kind::Symlink => {}
        }
    }
    Stats::add(&stats.errors, tree.read_errors);
    for warning in &tree.warnings {
        events.warn(warning);
    }
    let tree = Arc::new(tree);
    let list_task = tokio::spawn(send_list(cs, tree.clone()));
    let path_choice = {
        let lanes = lanes.clone();
        tokio::spawn(async move { lanes.choose_path().await })
    };

    lanes.slots.add_permits(opts.jobs.max(1));
    let mut tasks = tokio::task::JoinSet::new();
    let mut buf = Vec::new();
    let abs_path = |entry: &Entry| {
        if tree.single_file {
            Ok(tree.base.join(&entry.path))
        } else {
            join_safe(&tree.base, &entry.path)
        }
    };
    // One at a time: a scan uses several threads itself.
    let scanning = Arc::new(Semaphore::new(1));
    let mut scans = HashMap::new();
    let receiver_totals = loop {
        let Some(ty) = read_frame(&mut cr, &mut buf).await? else {
            bail!("receiver closed the control stream unexpectedly");
        };
        match ty {
            T_PREPARE => {
                let mut d = Dec::new(&buf);
                let (index, bits) = (d.var()?, d.u8()?);
                let entry = tree
                    .entries
                    .get(index as usize)
                    .filter(|e| e.kind == Kind::File)
                    .ok_or_else(|| err!("receiver asked for an invalid entry"))?;
                scans.insert(index, prepare(abs_path(entry)?, bits, scanning.clone()));
            }
            T_WANT => {
                let want = Arc::new(Want::decode(&buf)?);
                let entry = tree
                    .entries
                    .get(want.index as usize)
                    .filter(|e| e.kind == Kind::File)
                    .ok_or_else(|| err!("receiver asked for an invalid entry"))?
                    .clone();
                Stats::add(&stats.files_planned, 1);
                Stats::add(&stats.bytes_planned, entry.size);
                let abs = abs_path(&entry)?;
                let mut scan = scans.remove(&want.index);
                let whole = want.check.is_none() && want.sig.is_none();
                let segments = if whole && entry.size > 2 * SEGMENT {
                    entry.size.div_ceil(SEGMENT)
                } else {
                    1
                };
                for seg in 0..segments {
                    let part = Part {
                        offset: seg * SEGMENT,
                        len: if segments == 1 {
                            entry.size
                        } else {
                            SEGMENT.min(entry.size - seg * SEGMENT)
                        },
                        count: segments,
                        size: entry.size,
                    };
                    let slot = lanes.slots.clone().acquire_owned().await?;
                    let job = Job {
                        want: want.clone(),
                        part,
                        rel: entry.path.clone(),
                        abs: abs.clone(),
                        opts: opts.clone(),
                        stats: stats.clone(),
                    };
                    let scan = scan.take().flatten();
                    tasks.spawn(send_file(lanes.clone(), slot, job, scan, events.clone()));
                }
                while let Some(done) = tasks.try_join_next() {
                    done??;
                }
            }
            T_DONE => break Totals::decode(&mut Dec::new(&buf))?,
            T_ERROR => bail!("receiver error: {}", Dec::new(&buf).str()?),
            T_WARN => events.warn(Dec::new(&buf).str()?),
            T_NOTE => {
                let mut d = Dec::new(&buf);
                match d.u8()? {
                    NOTE_FILE => events.emit(Event::File(d.str()?)),
                    NOTE_DELETED => events.emit(Event::Deleted(d.str()?)),
                    _ => {}
                }
            }
            other => bail!("unexpected frame {other} from receiver"),
        }
    };
    // The receiver has everything, whatever they still wait for.
    drop(tasks);
    path_choice.abort();
    let mut cs = list_task.await??;
    let mut bye = Frame::new(T_BYE);
    stats.totals().encode(&mut bye);
    wire::write(&mut cs, bye.finish()).await?;
    cs.finish()?;
    // The receiver closes the connections once it has read BYE. That message
    // may get lost, but BYE is repeated until it arrives.
    let primary = lanes.connections().swap_remove(0);
    let arrived = async {
        let _ = cs.stopped().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    };
    let closed = async {
        primary.closed().await;
    };
    let _ = tokio::time::timeout(Duration::from_secs(10), first(closed, arrived)).await;
    Ok(SenderOutcome {
        receiver: receiver_totals,
    })
}

async fn send_list(mut cs: quinn::SendStream, tree: Arc<SourceTree>) -> Result<quinn::SendStream> {
    let mut begin = Frame::new(T_LIST_BEGIN);
    begin
        .u8(u8::from(tree.single_file))
        .var(tree.entries.len() as u64);
    wire::write(&mut cs, begin.finish()).await?;
    for warning in &tree.warnings {
        let mut f = Frame::new(T_WARN);
        f.str(warning);
        wire::write(&mut cs, f.finish()).await?;
    }
    let mut frame = Frame::with_capacity(T_ENTRIES, LIST_FRAME_BYTES);
    let mut count = 0u64;
    let mut body = Frame::with_capacity(0, LIST_FRAME_BYTES);
    for entry in &tree.entries {
        entry.encode(&mut body);
        count += 1;
        if body.len() >= LIST_FRAME_BYTES {
            frame.var(count).raw(&body.finish()[5..]);
            wire::write(&mut cs, frame.finish()).await?;
            frame = Frame::with_capacity(T_ENTRIES, LIST_FRAME_BYTES);
            body = Frame::with_capacity(0, LIST_FRAME_BYTES);
            count = 0;
        }
    }
    if count > 0 {
        frame.var(count).raw(&body.finish()[5..]);
        wire::write(&mut cs, frame.finish()).await?;
    }
    let mut end = Frame::new(T_LIST_END);
    end.u8(u8::from(tree.read_errors > 0));
    wire::write(&mut cs, end.finish()).await?;
    Ok(cs)
}

/// The byte range of a file carried by one data stream.
#[derive(Clone, Copy)]
struct Part {
    offset: u64,
    len: u64,
    count: u64,
    /// Size of the whole file as listed.
    size: u64,
}

/// Chunks of a file and their number of bytes, while it is being scanned.
type Scan = (u64, Receiver<Result<Chunk>>);

/// Starts to cut a file into chunks, for a delta that will be asked for.
fn prepare(abs: PathBuf, bits: u8, scanning: Arc<Semaphore>) -> Option<Scan> {
    // Whatever goes wrong here is reported when the file is sent.
    let file = File::open(abs).ok()?;
    let size = file.metadata().ok()?.len();
    let (tx, rx) = std::sync::mpsc::channel();
    tokio::spawn(async move {
        let Ok(_permit) = scanning.acquire_owned().await else {
            return;
        };
        let _ = tokio::task::spawn_blocking(move || scan_into(&file, size, bits, &tx)).await;
    });
    Some((size, rx))
}

fn scan_into(file: &File, size: u64, bits: u8, tx: &std::sync::mpsc::Sender<Result<Chunk>>) {
    let result = chunk::scan(file, size, bits, None, |c| {
        tx.send(Ok(c)).map_err(|_| err!("not needed"))
    });
    if let Err(e) = result {
        let _ = tx.send(Err(e));
    }
}

/// What one data stream has to carry.
struct Job {
    want: Arc<Want>,
    part: Part,
    rel: String,
    abs: PathBuf,
    opts: Arc<Options>,
    stats: Arc<Stats>,
}

/// What a stream added to the statistics.
#[derive(Default)]
struct Sent {
    literal: AtomicU64,
    payload: AtomicU64,
}

/// How an attempt to send something ended.
enum Attempt {
    Sent,
    /// The receiver has it already, or reports why it cannot take it.
    Refused,
    /// It has to be sent on another lane.
    Moved,
}

async fn send_file(
    lanes: Arc<Lanes>,
    mut slot: OwnedSemaphorePermit,
    job: Job,
    mut scan: Option<Scan>,
    events: Events,
) -> Result<()> {
    let job = Arc::new(job);
    let mut counted = false;
    loop {
        let lane = lanes.pick(slot);
        let mut stream = lane.conn().open_uni().await?;
        // Others are small, or cannot be started again.
        let movable = job.part.count > 1;
        let tunnel = lane.tunnel();
        let left = async || match movable {
            true => lanes.left(tunnel).await,
            false => std::future::pending().await,
        };
        let sent = Arc::new(Sent::default());
        let (tx, mut rx) = mpsc::channel::<Bytes>(1);
        let producer = {
            let (job, sent, scan) = (job.clone(), sent.clone(), scan.take());
            tokio::task::spawn_blocking(move || produce(&job, scan, &sent, &tx))
        };
        let copy = async {
            while let Some(frame) = rx.recv().await {
                match stream.write_chunk(frame).await {
                    Ok(()) => {}
                    Err(quinn::WriteError::Stopped(_)) => return Ok(Attempt::Refused),
                    Err(e) => return Err(Error::from(e)),
                }
            }
            Ok(Attempt::Sent)
        };
        let mut attempt = first(copy, async {
            left().await;
            Ok(Attempt::Moved)
        })
        .await?;
        drop(rx);
        let result = producer.await?;
        if matches!(attempt, Attempt::Sent) {
            let changed = result?;
            stream.finish()?;
            if !counted && changed && job.part.offset == 0 {
                Stats::add(&job.stats.files_transferred, 1);
                events.emit(Event::File(&job.rel));
            }
            counted = true;
            drop(lane);
            if !movable {
                return Ok(());
            }
            // Much of it may still be on its way.
            attempt = first(
                async {
                    let _ = stream.stopped().await;
                    Attempt::Sent
                },
                async {
                    left().await;
                    Attempt::Moved
                },
            )
            .await;
        } else {
            drop(lane);
        }
        if !matches!(attempt, Attempt::Moved) {
            return Ok(());
        }
        let _ = stream.reset(MOVED.into());
        let stats = &job.stats;
        stats
            .literal_bytes
            .fetch_sub(sent.literal.load(Relaxed), Relaxed);
        stats
            .payload_bytes
            .fetch_sub(sent.payload.load(Relaxed), Relaxed);
        slot = lanes.slots.clone().acquire_owned().await?;
    }
}

struct Out<'a> {
    tx: &'a mpsc::Sender<Bytes>,
    stats: &'a Stats,
    sent: &'a Sent,
    zstd: Option<zstd::bulk::Compressor<'static>>,
    zbuf: Vec<u8>,
    /// Blocks left to send uncompressed after an incompressible block.
    skip: u32,
    /// The `FILE` header is out.
    started: bool,
}

impl Out<'_> {
    fn send(&mut self, f: Frame) -> Result<()> {
        self.started = true;
        self.tx
            .blocking_send(f.finish())
            .map_err(|_| err!("connection closed"))
    }

    fn count(&self, total: &AtomicU64, sent: &AtomicU64, n: usize) {
        Stats::add(total, n as u64);
        Stats::add(sent, n as u64);
    }

    fn data(&mut self, data: &[u8]) -> Result<()> {
        self.count(&self.stats.literal_bytes, &self.sent.literal, data.len());
        if let Some(z) = self
            .zstd
            .as_mut()
            .filter(|_| self.skip == 0 && data.len() >= 1024)
        {
            self.zbuf.clear();
            self.zbuf
                .reserve(zstd::zstd_safe::compress_bound(data.len()));
            let n = z.compress_to_buffer(data, &mut self.zbuf)?;
            if n < data.len() - data.len() / 32 {
                let mut f = Frame::with_capacity(T_DATA_Z, n + 10);
                f.var(data.len() as u64).raw(&self.zbuf[..n]);
                self.count(&self.stats.payload_bytes, &self.sent.payload, n);
                return self.send(f);
            }
            // Incompressible (media, archives): stop trying for a while.
            self.skip = 16;
        } else if self.skip > 0 {
            self.skip -= 1;
        }
        let mut f = Frame::with_capacity(T_DATA, data.len());
        f.raw(data);
        self.count(&self.stats.payload_bytes, &self.sent.payload, data.len());
        self.send(f)
    }
}

/// Returns `false` when nothing was sent: the file could not be read (the
/// receiver is told) or is the same at the receiver.
fn produce(job: &Job, scan: Option<Scan>, sent: &Sent, tx: &mpsc::Sender<Bytes>) -> Result<bool> {
    let Job {
        want,
        part,
        rel,
        abs,
        opts,
        stats,
    } = job;
    let part = *part;
    let mut out = Out {
        tx,
        stats,
        sent,
        zstd: if opts.compress_level != 0 {
            let mut z = zstd::bulk::Compressor::new(opts.compress_level)?;
            // Blocks are compressed independently: a window larger than a
            // block only costs memory.
            z.set_parameter(zstd::zstd_safe::CParameter::WindowLog(19))?;
            Some(z)
        } else {
            None
        },
        zbuf: Vec::new(),
        skip: 0,
        started: false,
    };
    let result = produce_inner(want, part, rel, abs, scan, &mut out);
    match result {
        Ok(false) => {
            Stats::add(&stats.files_unchanged, 1);
            Ok(false)
        }
        Ok(true) => Ok(true),
        Err(e) if e.message() == "connection closed" => Err(e),
        // The receiver counts and reports the error.
        Err(e) => {
            if !out.started {
                out.send(file_header(
                    want.index, rel, MODE_FULL, part, part.size, None,
                ))?;
            }
            let mut f = Frame::new(T_FAIL);
            f.str(e.message());
            out.send(f)?;
            Ok(false)
        }
    }
}

fn file_header(
    index: u64,
    rel: &str,
    mode: u8,
    part: Part,
    size: u64,
    meta: Option<&std::fs::Metadata>,
) -> Frame {
    let time = |t: Option<std::io::Result<std::time::SystemTime>>| {
        t.and_then(|t| t.ok()).map(system_time_ns).unwrap_or(0)
    };
    let mut f = Frame::new(T_FILE);
    f.var(index)
        .str(rel)
        .u8(mode)
        .var(size)
        .i64(time(meta.map(|m| m.modified())))
        .i64(time(meta.map(|m| m.created())))
        .var(u64::from(meta.map(crate::scan::mode_of).unwrap_or(0)))
        .var(part.offset)
        .var(if part.count > 1 { part.len } else { size })
        .var(part.count);
    f
}

/// Returns `false` when the receiver turned out to have the same contents.
fn produce_inner(
    want: &Want,
    part: Part,
    rel: &str,
    abs: &Path,
    scan: Option<Scan>,
    out: &mut Out<'_>,
) -> Result<bool> {
    let mut file = File::open(abs).with_ctx(|| format!("cannot open {}", abs.display()))?;
    let meta = file.metadata()?;
    if part.count > 1 && meta.len() != part.size {
        bail!("file changed while being sent");
    }
    let header = |mode: u8| file_header(want.index, rel, mode, part, meta.len(), Some(&meta));
    if let Some(expected) = want.check {
        let hash = hash_reader(&mut file)?;
        if hash == expected {
            out.send(header(MODE_UNCHANGED))?;
            let mut end = Frame::new(T_END);
            end.raw(&hash);
            Stats::add(&out.stats.matched_bytes, meta.len());
            out.send(end)?;
            return Ok(false);
        }
        file.seek(SeekFrom::Start(0))?;
    }
    let hash = match &want.sig {
        None => {
            let mut hasher = blake3::Hasher::new();
            out.send(header(MODE_FULL))?;
            let mut buf = vec![0u8; BLOCK];
            let mut reader: Box<dyn std::io::Read> = if part.count > 1 {
                file.seek(SeekFrom::Start(part.offset))?;
                Box::new(std::io::Read::take(&mut file, part.len))
            } else {
                Box::new(&mut file)
            };
            loop {
                let n = chunk::read_full(&mut reader, &mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                out.data(&buf[..n])?;
            }
            hasher.finalize()
        }
        Some((bits, hashes)) => {
            out.send(header(MODE_DELTA))?;
            let mut delta = Delta::new(&file, hashes, out);
            match scan {
                Some((size, chunks)) if size == meta.len() => {
                    chunks.iter().try_for_each(|c| delta.chunk(c?))?;
                }
                _ => chunk::scan(&file, meta.len(), *bits, None, |c| delta.chunk(c))?,
            }
            delta.finish(meta.len())?
        }
    };
    let mut end = Frame::new(T_END);
    end.raw(hash.as_bytes());
    out.send(end)?;
    Ok(true)
}

pub fn hash_reader(reader: &mut impl std::io::Read) -> Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = chunk::read_full(reader, &mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(*hasher.finalize().as_bytes())
}

/// Turns the chunks of a file into references to the receiver's chunks and
/// literal data.
struct Delta<'a, 'o> {
    file: &'a File,
    out: &'a mut Out<'o>,
    known: &'a [ChunkHash],
    index: HashMap<ChunkHash, usize>,
    /// End of the chunks seen so far.
    pos: u64,
    /// Where the bytes start that are still to be sent. They end at `pos`.
    literal: u64,
    /// First and number of the receiver's chunks still to be referred to.
    copy: (usize, usize),
    /// Hash of the hashes, see `MODE_DELTA`.
    hasher: blake3::Hasher,
    buf: Vec<u8>,
}

impl<'a, 'o> Delta<'a, 'o> {
    fn new(file: &'a File, known: &'a [ChunkHash], out: &'a mut Out<'o>) -> Self {
        let mut index = HashMap::with_capacity(known.len());
        for (i, h) in known.iter().enumerate() {
            index.entry(*h).or_insert(i);
        }
        Self {
            file,
            out,
            known,
            index,
            pos: 0,
            literal: 0,
            copy: (0, 0),
            hasher: blake3::Hasher::new(),
            buf: Vec::new(),
        }
    }

    fn chunk(&mut self, chunk: Chunk) -> Result<()> {
        let len = chunk.end - self.pos;
        let hash = chunk.short_hash();
        // Of several equal chunks, the one that continues the last reference.
        let next = self.copy.0 + self.copy.1;
        let found = if self.known.get(next) == Some(&hash) {
            Some(next)
        } else {
            self.index.get(&hash).copied()
        };
        match found {
            Some(i) => {
                self.flush_literal()?;
                if i != next {
                    self.flush_copy()?;
                    self.copy = (i, 0);
                }
                self.copy.1 += 1;
                self.hasher.update(&chunk.hash);
                Stats::add(&self.out.stats.matched_bytes, len);
                self.literal = chunk.end;
            }
            None => self.flush_copy()?,
        }
        self.pos = chunk.end;
        if self.pos - self.literal >= 4 << 20 {
            self.flush_literal()?;
        }
        Ok(())
    }

    /// Later references continue after this one, so its end stays known.
    fn flush_copy(&mut self) -> Result<()> {
        let (start, count) = self.copy;
        if count > 0 {
            let mut f = Frame::new(T_COPY);
            f.var(start as u64).var(count as u64);
            self.out.send(f)?;
            self.copy = (start + count, 0);
        }
        Ok(())
    }

    fn flush_literal(&mut self) -> Result<()> {
        while self.literal < self.pos {
            let n = (self.pos - self.literal).min(BLOCK as u64);
            self.buf.resize(n as usize, 0);
            chunk::read_at(self.file, &mut self.buf, self.literal)?;
            self.hasher.update(blake3::hash(&self.buf).as_bytes());
            self.out.data(&self.buf)?;
            self.literal += n;
        }
        Ok(())
    }

    fn finish(mut self, size: u64) -> Result<blake3::Hash> {
        if self.pos != size {
            bail!("could not be read completely");
        }
        self.flush_literal()?;
        self.flush_copy()?;
        Ok(self.hasher.finalize())
    }
}
