//! Source side of a session: announces the file list and streams file data.

use crate::ErrorKind;
use crate::chunk::{self, Chunk, ChunkHash};
use crate::error::{Context, Error, Result};
use crate::event::{Event, Events};
use crate::filter::Filter;
use crate::lanes::{Lanes, first};
use crate::level::{Levels, kind};
use crate::meta::Meta;
use crate::partial::{self, SEGMENT};
use crate::pool::{Buffer, Compressor};
use crate::proto::*;
use crate::scan::{SourceTree, join_safe, scan_source};
use crate::select::Selection;
use crate::session::error_from;
use crate::stats::{Failed, Stats};
use crate::tasks;
use crate::wire::{self, Block, Dec, Frame, read_frame};
use crate::{bail, err, gone};
use bytes::Bytes;
use std::collections::HashMap;
use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, mpsc};

/// Raw bytes per data frame.
pub const BLOCK: usize = 512 * 1024;
/// Frames up to this size do not travel alone.
const SMALL: usize = 16 << 10;
/// Bytes that one reference stands for at most, roughly.
const COPY: u64 = 32 << 20;
const LIST_FRAME_BYTES: usize = 256 * 1024;

pub const WANT_CHECK: u8 = 1;
pub const WANT_SIG: u8 = 2;
/// With `WANT_SIG`: the hashes follow in `SIG` frames.
pub const WANT_SIG_LATER: u8 = 4;
/// The receiver has some segments already (`F_RESUME`). Not with `WANT_SIG`.
pub const WANT_REST: u8 = 8;

/// Hashes of the receiver's chunks as they arrive. Ends with the signature.
type Hashes = Receiver<Vec<ChunkHash>>;

pub struct Want {
    pub index: u64,
    pub check: Option<[u8; 32]>,
    pub sig: Option<(u8, Mutex<Hashes>)>,
    /// A bit for each segment the receiver has.
    pub have: Option<Vec<u8>>,
}

fn decode_hashes(raw: &[u8]) -> Vec<ChunkHash> {
    raw.chunks_exact(16)
        .map(|c| c.try_into().expect("16-byte chunk"))
        .collect()
}

impl Want {
    /// Also returns where to send the hashes that are still to come.
    pub fn decode(payload: &[u8]) -> Result<(Self, Option<Sender<Vec<ChunkHash>>>)> {
        let mut d = Dec::new(payload);
        let index = d.var()?;
        let flags = d.u8()?;
        let check = if flags & WANT_CHECK != 0 {
            Some(d.hash32()?)
        } else {
            None
        };
        let have = if flags & WANT_REST != 0 {
            Some(d.bytes()?.to_vec())
        } else {
            None
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let sig = if flags & WANT_SIG != 0 {
            let bits = d.u8()?;
            let _ = tx.send(decode_hashes(d.rest()));
            Some((bits, Mutex::new(rx)))
        } else {
            None
        };
        let later = (flags & WANT_SIG_LATER != 0).then_some(tx);
        let want = Self {
            index,
            check,
            sig,
            have,
        };
        Ok((want, later))
    }
}

/// How messages end about files that were changed by something else. They are
/// looked at again while watching.
pub const MEANTIME: &str = "in the meantime";

/// What to send.
pub enum Source {
    Path(String),
    /// Some entries, in one of many rounds on the same connections. Their
    /// numbers start at `first`.
    Round {
        tree: SourceTree,
        first: u64,
    },
}

pub struct SenderOutcome {
    /// What the receiver could not write.
    pub failed: Vec<Failed>,
    pub receiver: Totals,
    /// What followed the totals.
    pub rest: Vec<u8>,
}

#[allow(clippy::too_many_arguments)]
pub async fn run_sender(
    lanes: Arc<Lanes>,
    cs: quinn::SendStream,
    mut cr: quinn::RecvStream,
    source: Source,
    opts: Arc<Options>,
    features: u64,
    stats: Arc<Stats>,
    events: Events,
) -> Result<SenderOutcome> {
    let (tree, first_index, alone) = match source {
        Source::Path(path) => {
            let filter = Filter::new(&opts)?;
            let selection = Selection::new(&opts)?;
            let scan = move || scan_source(&path, &filter, selection.as_ref());
            let tree = tasks::spawn_blocking(scan).await??;
            (tree, 0, true)
        }
        Source::Round { tree, first } => (tree, first, false),
    };
    for e in tree.entries.iter().filter(|_| alone) {
        match e.kind {
            Kind::File => {
                Stats::add(&stats.files, 1);
                Stats::add(&stats.bytes, e.size);
            }
            Kind::Dir => Stats::add(&stats.dirs, 1),
            Kind::Symlink | Kind::Ignored => {}
        }
    }
    Stats::add(&stats.files_ignored, tree.ignored);
    stats.failed(&tree.failed);
    for warning in &tree.warnings {
        events.warn(warning);
    }
    let tree = Arc::new(tree);
    let list_task = tasks::spawn(send_list(cs, tree.clone(), features));
    let path_choice = {
        let (lanes, limit) = (lanes.clone(), opts.bwlimit);
        tasks::spawn(async move {
            if alone {
                lanes.choose_path(limit).await;
            }
        })
    };

    lanes.allow(opts.jobs);
    let levels = Arc::new(Levels::new(opts.compress_level));
    let mut tasks = tasks::Set::new();
    let mut buf = Vec::new();
    let abs_path = |entry: &Entry| {
        if tree.single_file {
            Ok(tree.base.join(&entry.path))
        } else {
            join_safe(&tree.base, &entry.path)
        }
    };
    // Signatures that have not arrived completely.
    let mut signatures = HashMap::<u64, Sender<Vec<ChunkHash>>>::new();
    let (receiver_totals, rest) = loop {
        let Some(ty) = read_frame(&mut cr, &mut buf).await? else {
            return Err(gone!("receiver closed the control stream unexpectedly"));
        };
        match ty {
            T_SIG => {
                let mut d = Dec::new(&buf);
                let (index, last) = (d.var()?, d.u8()? != 0);
                if let Some(tx) = signatures.get(&index) {
                    // Fails if the file could not be sent.
                    let _ = tx.send(decode_hashes(d.rest()));
                }
                if last {
                    signatures.remove(&index);
                }
            }
            T_WANT => {
                let (want, later) = Want::decode(&buf)?;
                let want = Arc::new(want);
                let entry = want
                    .index
                    .checked_sub(first_index)
                    .and_then(|i| tree.entries.get(i as usize))
                    .filter(|e| e.kind == Kind::File)
                    .ok_or_else(|| err!("receiver asked for an invalid entry"))?
                    .clone();
                Stats::add(&stats.files_planned, 1);
                Stats::add(&stats.bytes_planned, entry.size);
                if stats.files_planned.load(Relaxed) == stats.files.load(Relaxed) {
                    // There are no others. The note may come much later, as
                    // starting to send waits for a turn.
                    stats.list_done.store(true, Relaxed);
                }
                let abs = abs_path(&entry)?;
                let whole = want.check.is_none() && want.sig.is_none();
                let segments = if whole && entry.size > 2 * SEGMENT {
                    entry.size.div_ceil(SEGMENT)
                } else {
                    1
                };
                // Files sent whole are split into segments, each on its own
                // stream (and possibly its own lane), written in parallel by
                // the receiver.
                let have = match &want.have {
                    Some(bits) => partial::from_bits(bits, segments as usize)?,
                    None => vec![false; segments as usize],
                };
                let mut first = true;
                for (seg, have) in (0..segments).zip(have) {
                    let (offset, len) = match segments {
                        1 => (0, entry.size),
                        _ => partial::segment(entry.size, SEGMENT, seg),
                    };
                    if have {
                        Stats::add(&stats.matched_bytes, len);
                        continue;
                    }
                    let part = Part {
                        offset,
                        len,
                        count: segments,
                        size: entry.size,
                    };
                    // Waiting here would keep the rest of signatures from arriving
                    // that others wait for. There are only a few of these.
                    let slot = match later {
                        Some(_) => None,
                        None => Some(lanes.slots.clone().acquire_owned().await?),
                    };
                    let job = Job {
                        want: want.clone(),
                        part,
                        first: std::mem::take(&mut first),
                        rel: entry.path.clone(),
                        abs: abs.clone(),
                        opts: opts.clone(),
                        stats: stats.clone(),
                        levels: levels.clone(),
                    };
                    tasks.spawn(send_file(lanes.clone(), slot, job, events.clone()));
                }
                if let Some(tx) = later {
                    signatures.insert(want.index, tx);
                }
                while let Some(done) = tasks.try_join_next() {
                    done??;
                }
            }
            T_DONE => {
                let mut d = Dec::new(&buf);
                break (Totals::decode(&mut d)?, d.rest().to_vec());
            }
            T_ERROR => return Err(error_from(&buf)),
            T_WARN => events.warn(Dec::new(&buf).str()?),
            T_NOTE => {
                let mut d = Dec::new(&buf);
                match d.u8()? {
                    NOTE_FILE => events.emit(Event::File(d.str()?)),
                    NOTE_PLANNED => stats.list_done.store(true, Relaxed),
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
    let totals = stats.totals();
    totals.encode(&mut bye);
    // Version 0.3 does not read this.
    bye.var(totals.files_ignored);
    if alone && features & F_DETAILS != 0 {
        encode_failed(&stats.all_failed(), &mut bye);
    }
    wire::write(&mut cs, bye.finish()).await?;
    cs.finish()?;
    let failed = match alone {
        true => decode_failed(&mut Dec::new(&rest))?,
        false => Vec::new(),
    };
    let outcome = SenderOutcome {
        receiver: receiver_totals,
        failed,
        rest,
    };
    if !alone {
        return Ok(outcome);
    }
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
    Ok(outcome)
}

async fn send_list(
    mut cs: quinn::SendStream,
    tree: Arc<SourceTree>,
    features: u64,
) -> Result<quinn::SendStream> {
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
        entry.encode(&mut body, features);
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
    end.u8(u8::from(!tree.failed.is_empty()));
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

/// What one data stream has to carry.
struct Job {
    want: Arc<Want>,
    part: Part,
    /// Whoever sends this part reports the file.
    first: bool,
    rel: String,
    abs: PathBuf,
    opts: Arc<Options>,
    stats: Arc<Stats>,
    levels: Arc<Levels>,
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
    mut slot: Option<OwnedSemaphorePermit>,
    job: Job,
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
            let (job, sent) = (job.clone(), sent.clone());
            tasks::spawn_blocking(move || produce(&job, &sent, &tx))
        };
        let copy = async {
            let limit = &job.stats.up;
            while let Some(mut frame) = rx.recv().await {
                while !frame.is_empty() {
                    let piece = frame.split_to(frame.len().min(limit.piece()));
                    limit.wait(piece.len()).await;
                    match stream.write_chunk(piece).await {
                        Ok(()) => {}
                        Err(quinn::WriteError::Stopped(_)) => return Ok(Attempt::Refused),
                        Err(e) => return Err(Error::from(e)),
                    }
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
            if !counted && changed && job.first {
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
        slot = Some(lanes.slots.clone().acquire_owned().await?);
    }
}

struct Out<'a> {
    tx: &'a mpsc::Sender<Bytes>,
    stats: &'a Stats,
    sent: &'a Sent,
    /// None if nothing is to be compressed.
    level: Option<&'a Levels>,
    kind: String,
    zstd: Compressor,
    /// Where compressed data goes first.
    packed: [Buffer; 2],
    /// Blocks left to send uncompressed after an incompressible block.
    skip: u32,
    /// What goes out with the next large frame or at the end.
    small: Vec<u8>,
    /// The `FILE` header is out.
    started: bool,
}

impl Out<'_> {
    /// Sends a small frame, together with what follows.
    fn send(&mut self, f: Frame) -> Result<()> {
        self.started = true;
        self.small.extend_from_slice(&f.finish());
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        match self.small.is_empty() {
            true => Ok(()),
            false => {
                let small = std::mem::take(&mut self.small);
                self.send_now(small.into())
            }
        }
    }

    fn send_now(&mut self, bytes: Bytes) -> Result<()> {
        self.tx
            .blocking_send(bytes)
            .map_err(|_| gone!("connection closed"))
    }

    fn send_bytes(&mut self, frame: Bytes) -> Result<()> {
        self.started = true;
        // For a small file, one message has everything.
        if frame.len() <= SMALL {
            self.small.extend_from_slice(&frame);
            return Ok(());
        }
        self.flush()?;
        self.send_now(frame)
    }

    fn count(&self, total: &AtomicU64, sent: &AtomicU64, n: usize) {
        Stats::add(total, n as u64);
        Stats::add(sent, n as u64);
    }

    /// Sends a block, compressed if that is of use. Returns it if it can be used
    /// for the next one.
    fn data(&mut self, mut block: Block) -> Result<Option<Block>> {
        let data = block.payload();
        let len = data.len();
        self.count(&self.stats.literal_bytes, &self.sent.literal, len);
        if let Some(levels) = self.level.filter(|_| self.skip == 0 && len >= 1024) {
            let packed = levels.compress(&self.kind, data, &mut self.zstd, &mut self.packed)?;
            if packed.len() < len - len / 32 {
                let mut size = Frame::new(0);
                size.var(len as u64);
                let size = &size.finish()[5..];
                let mut f = Block::new(T_DATA_Z, size.len() + packed.len());
                let (head, body) = f.payload().split_at_mut(size.len());
                head.copy_from_slice(size);
                body.copy_from_slice(packed);
                let n = packed.len();
                self.count(&self.stats.payload_bytes, &self.sent.payload, n);
                self.send_bytes(f.finish())?;
                return Ok(Some(block));
            }
            // Incompressible (media, archives): stop trying for a while.
            self.skip = 16;
        } else if self.skip > 0 {
            self.skip -= 1;
        }
        self.count(&self.stats.payload_bytes, &self.sent.payload, len);
        self.send_bytes(block.finish())?;
        Ok(None)
    }
}

/// Returns `false` when nothing was sent: the file could not be read (the
/// receiver is told) or is the same at the receiver.
fn produce(job: &Job, sent: &Sent, tx: &mpsc::Sender<Bytes>) -> Result<bool> {
    let Job {
        want,
        part,
        rel,
        abs,
        opts,
        stats,
        levels,
        ..
    } = job;
    let part = *part;
    let mut out = Out {
        tx,
        stats,
        sent,
        level: (opts.compress_level != 0).then_some(levels),
        kind: kind(rel),
        zstd: Compressor::default(),
        packed: Default::default(),
        skip: 0,
        small: Vec::new(),
        started: false,
    };
    let result = produce_inner(want, part, rel, abs, &mut out);
    let result = result.and_then(|sent| out.flush().map(|()| sent));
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
                    want.index,
                    rel,
                    MODE_FULL,
                    part,
                    part.size,
                    Meta::default(),
                ))?;
            }
            out.send(fail_frame(&e))?;
            out.flush()?;
            Ok(false)
        }
    }
}

fn file_header(index: u64, rel: &str, mode: u8, part: Part, size: u64, meta: Meta) -> Frame {
    let mut f = Frame::new(T_FILE);
    f.var(index)
        .str(rel)
        .u8(mode)
        .var(size)
        .i64(meta.mtime)
        .i64(meta.btime)
        .var(u64::from(meta.mode))
        .var(part.offset)
        .var(if part.count > 1 { part.len } else { size })
        .var(part.count);
    // Version 0.2 does not read this far.
    meta.encode_attributes(&mut f);
    f
}

/// Returns `false` when the receiver turned out to have the same contents.
fn produce_inner(
    want: &Want,
    part: Part,
    rel: &str,
    abs: &Path,
    out: &mut Out<'_>,
) -> Result<bool> {
    let mut file = match File::open(abs) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(err!("deleted {MEANTIME}").of(ErrorKind::NotFound));
        }
        file => file.with_ctx(|| format!("cannot open {}", abs.display()))?,
    };
    let meta = file.metadata()?;
    if part.count > 1 && meta.len() != part.size {
        bail!("changed {MEANTIME}");
    }
    let header = |mode: u8| {
        let size = meta.len();
        file_header(want.index, rel, mode, part, size, Meta::read(abs, &meta))
    };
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
            let mut spare = None;
            let mut sent = 0;
            let mut reader: Box<dyn std::io::Read> = if part.count > 1 {
                file.seek(SeekFrom::Start(part.offset))?;
                Box::new(std::io::Read::take(&mut file, part.len))
            } else {
                Box::new(&mut file)
            };
            loop {
                // One more to see that this is the end. The file may have grown.
                let size = match part.len.checked_sub(sent) {
                    Some(rest) => (rest + 1).min(BLOCK as u64) as usize,
                    None => BLOCK,
                };
                let mut block = spare.take().unwrap_or_else(|| Block::new(T_DATA, size));
                block.set_len(size);
                let n = chunk::read_full(&mut reader, block.payload())?;
                if n > 0 {
                    block.set_len(n);
                    sent += n as u64;
                    hasher.update(block.payload());
                    spare = out.data(block)?;
                }
                if n < size {
                    break;
                }
            }
            hasher.finalize()
        }
        Some((bits, hashes)) => {
            out.send(header(MODE_DELTA))?;
            out.flush()?;
            let hashes = hashes.lock().expect("signature lock");
            let mut delta = Delta::new(&file, Known::new(&hashes), out);
            chunk::scan(&file, meta.len(), *bits, None, |c| delta.chunk(c))?;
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
    let mut buf = Buffer::new(chunk::READ);
    loop {
        let n = chunk::read_full(reader, &mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(*hasher.finalize().as_bytes())
}

/// The receiver's chunks, as far as they are known.
struct Known<'a> {
    rx: &'a Hashes,
    complete: bool,
    hashes: Vec<ChunkHash>,
    /// The first of each.
    index: HashMap<ChunkHash, usize>,
}

impl<'a> Known<'a> {
    fn new(rx: &'a Hashes) -> Self {
        Self {
            rx,
            complete: false,
            hashes: Vec::new(),
            index: HashMap::new(),
        }
    }

    /// Waits for more hashes. Returns `false` if there are none.
    fn more(&mut self) -> bool {
        match self.rx.recv() {
            Ok(hashes) => {
                for hash in hashes {
                    self.index.entry(hash).or_insert(self.hashes.len());
                    self.hashes.push(hash);
                }
            }
            Err(_) => self.complete = true,
        }
        !self.complete
    }

    /// Finds a chunk: of several equal ones preferably number `next`.
    fn find(&mut self, hash: &ChunkHash, next: usize) -> Option<usize> {
        while !self.complete && self.hashes.len() <= next {
            self.more();
        }
        if self.hashes.get(next) == Some(hash) {
            return Some(next);
        }
        loop {
            if let Some(i) = self.index.get(hash) {
                return Some(*i);
            }
            if self.complete || !self.more() {
                return None;
            }
        }
    }
}

/// Turns the chunks of a file into references to the receiver's chunks and
/// literal data.
struct Delta<'a, 'o> {
    file: &'a File,
    out: &'a mut Out<'o>,
    known: Known<'a>,
    /// End of the chunks seen so far.
    pos: u64,
    /// Where the bytes start that are still to be sent. They end at `pos`.
    literal: u64,
    /// First and number of the receiver's chunks still to be referred to.
    copy: (usize, usize),
    /// Their size.
    copy_bytes: u64,
    /// Hash of the hashes, see `MODE_DELTA`.
    hasher: blake3::Hasher,
    spare: Option<Block>,
}

impl<'a, 'o> Delta<'a, 'o> {
    fn new(file: &'a File, known: Known<'a>, out: &'a mut Out<'o>) -> Self {
        Self {
            file,
            out,
            known,
            pos: 0,
            literal: 0,
            copy: (0, 0),
            copy_bytes: 0,
            hasher: blake3::Hasher::new(),
            spare: None,
        }
    }

    fn chunk(&mut self, chunk: Chunk) -> Result<()> {
        let len = chunk.end - self.pos;
        let next = self.copy.0 + self.copy.1;
        match self.known.find(&chunk.short_hash(), next) {
            Some(i) => {
                self.flush_literal()?;
                if i != next {
                    self.flush_copy()?;
                    self.copy = (i, 0);
                }
                self.copy.1 += 1;
                self.copy_bytes += len;
                self.hasher.update(&chunk.hash);
                Stats::add(&self.out.stats.matched_bytes, len);
                self.literal = chunk.end;
            }
            None => self.flush_copy()?,
        }
        // The receiver can start while the rest is still being read.
        if self.copy_bytes >= COPY {
            self.flush_copy()?;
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
            self.out.flush()?;
            self.copy = (start + count, 0);
            self.copy_bytes = 0;
        }
        Ok(())
    }

    fn flush_literal(&mut self) -> Result<()> {
        while self.literal < self.pos {
            let n = (self.pos - self.literal).min(BLOCK as u64);
            let block = self.spare.take();
            let mut block = block.unwrap_or_else(|| Block::new(T_DATA, n as usize));
            block.set_len(n as usize);
            chunk::read_at(self.file, block.payload(), self.literal)?;
            self.hasher.update(blake3::hash(block.payload()).as_bytes());
            self.spare = self.out.data(block)?;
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
        // Until then the receiver still uses its old version.
        while self.known.more() {}
        Ok(self.hasher.finalize())
    }
}
