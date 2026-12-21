//! Source side of a session: announces the file list and streams file data.

use crate::chunk::{self, ChunkHash, Chunker};
use crate::error::{Context, Result};
use crate::event::{Event, Events};
use crate::lanes::Lanes;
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
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};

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

    let semaphore = Arc::new(Semaphore::new(opts.jobs.max(1)));
    let mut tasks = tokio::task::JoinSet::new();
    let mut buf = Vec::new();
    let receiver_totals = loop {
        let Some(ty) = read_frame(&mut cr, &mut buf).await? else {
            bail!("receiver closed the control stream unexpectedly");
        };
        match ty {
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
                let abs = if tree.single_file {
                    tree.base.join(&entry.path)
                } else {
                    join_safe(&tree.base, &entry.path)?
                };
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
                    let permit = semaphore.clone().acquire_owned().await?;
                    let lanes = lanes.clone();
                    let opts = opts.clone();
                    let stats = stats.clone();
                    let want = want.clone();
                    let rel = entry.path.clone();
                    let abs = abs.clone();
                    let events = events.clone();
                    tasks.spawn(async move {
                        let result =
                            send_file(&lanes, want, part, rel.clone(), abs, opts, stats).await;
                        drop(permit);
                        if matches!(result, Ok(true)) && part.offset == 0 {
                            events.emit(Event::File(&rel));
                        }
                        result.map(drop)
                    });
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
    while let Some(done) = tasks.join_next().await {
        done??;
    }
    let mut cs = list_task.await??;
    let mut bye = Frame::new(T_BYE);
    stats.totals().encode(&mut bye);
    wire::write(&mut cs, bye.finish()).await?;
    cs.finish()?;
    // The receiver closes the connections once it has read BYE.
    let primary = lanes.connections().swap_remove(0);
    let _ = tokio::time::timeout(Duration::from_secs(10), primary.closed()).await;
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

/// Returns `false` when nothing was sent: the file could not be read (the
/// receiver is told) or is the same at the receiver.
async fn send_file(
    lanes: &Lanes,
    want: Arc<Want>,
    part: Part,
    rel: String,
    abs: PathBuf,
    opts: Arc<Options>,
    stats: Arc<Stats>,
) -> Result<bool> {
    let (conn, _lane) = lanes.pick();
    let mut stream = conn.open_uni().await?;
    let (tx, mut rx) = mpsc::channel::<Bytes>(2);
    let producer =
        tokio::task::spawn_blocking(move || produce(&want, part, rel, abs, &opts, &stats, &tx));
    while let Some(frame) = rx.recv().await {
        stream.write_chunk(frame).await?;
    }
    let sent = producer.await??;
    stream.finish()?;
    Ok(sent)
}

struct Out<'a> {
    tx: &'a mpsc::Sender<Bytes>,
    stats: &'a Stats,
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

    fn data(&mut self, data: &[u8]) -> Result<()> {
        Stats::add(&self.stats.literal_bytes, data.len() as u64);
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
                Stats::add(&self.stats.payload_bytes, n as u64);
                return self.send(f);
            }
            // Incompressible (media, archives): stop trying for a while.
            self.skip = 16;
        } else if self.skip > 0 {
            self.skip -= 1;
        }
        let mut f = Frame::with_capacity(T_DATA, data.len());
        f.raw(data);
        Stats::add(&self.stats.payload_bytes, data.len() as u64);
        self.send(f)
    }
}

fn produce(
    want: &Want,
    part: Part,
    rel: String,
    abs: PathBuf,
    opts: &Options,
    stats: &Stats,
    tx: &mpsc::Sender<Bytes>,
) -> Result<bool> {
    let mut out = Out {
        tx,
        stats,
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
    let result = produce_inner(want, part, &rel, &abs, &mut out);
    match result {
        Ok(false) => {
            Stats::add(&stats.files_unchanged, 1);
            Ok(false)
        }
        Ok(true) => {
            if part.offset == 0 {
                Stats::add(&stats.files_transferred, 1);
            }
            Ok(true)
        }
        Err(e) if e.message() == "connection closed" => Err(e),
        // The receiver counts and reports the error.
        Err(e) => {
            if !out.started {
                out.send(file_header(
                    want.index, &rel, MODE_FULL, part, part.size, None,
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
    let mut hasher = blake3::Hasher::new();
    match &want.sig {
        None => {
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
        }
        Some((bits, hashes)) => {
            out.send(header(MODE_DELTA))?;
            send_delta(&mut file, *bits, hashes, &mut hasher, out)?;
        }
    }
    let mut end = Frame::new(T_END);
    end.raw(hasher.finalize().as_bytes());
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

struct DeltaState<'a, 'o> {
    out: &'a mut Out<'o>,
    index: HashMap<ChunkHash, u32>,
    literal: Vec<u8>,
    copy: Option<(u32, u32)>,
}

impl DeltaState<'_, '_> {
    fn chunk(&mut self, data: &[u8]) -> Result<()> {
        match self.index.get(&chunk::chunk_hash(data)) {
            Some(&idx) => {
                self.flush_literal()?;
                match &mut self.copy {
                    Some((start, count)) if *start + *count == idx => *count += 1,
                    _ => {
                        self.flush_copy()?;
                        self.copy = Some((idx, 1));
                    }
                }
                Stats::add(&self.out.stats.matched_bytes, data.len() as u64);
            }
            None => {
                self.flush_copy()?;
                self.literal.extend_from_slice(data);
                if self.literal.len() >= BLOCK {
                    self.flush_literal()?;
                }
            }
        }
        Ok(())
    }

    fn flush_copy(&mut self) -> Result<()> {
        if let Some((start, count)) = self.copy.take() {
            let mut f = Frame::new(T_COPY);
            f.var(u64::from(start)).var(u64::from(count));
            self.out.send(f)?;
        }
        Ok(())
    }

    fn flush_literal(&mut self) -> Result<()> {
        if self.literal.is_empty() {
            return Ok(());
        }
        let literal = std::mem::take(&mut self.literal);
        for piece in literal.chunks(BLOCK) {
            self.out.data(piece)?;
        }
        self.literal = literal;
        self.literal.clear();
        Ok(())
    }
}

fn send_delta(
    file: &mut File,
    bits: u8,
    hashes: &[ChunkHash],
    hasher: &mut blake3::Hasher,
    out: &mut Out<'_>,
) -> Result<()> {
    let mut index = HashMap::with_capacity(hashes.len());
    for (i, h) in hashes.iter().enumerate() {
        index.entry(*h).or_insert(i as u32);
    }
    let mut state = DeltaState {
        out,
        index,
        literal: Vec::with_capacity(BLOCK * 2),
        copy: None,
    };
    let mut chunker = Chunker::new(bits);
    let mut cur = Vec::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = chunk::read_full(file, &mut buf)?;
        if n == 0 {
            break;
        }
        let mut data = &buf[..n];
        hasher.update(data);
        while let Some(cut) = chunker.next_cut(data) {
            if cur.is_empty() {
                state.chunk(&data[..cut])?;
            } else {
                cur.extend_from_slice(&data[..cut]);
                state.chunk(&cur)?;
                cur.clear();
            }
            data = &data[cut..];
        }
        cur.extend_from_slice(data);
    }
    if !cur.is_empty() {
        state.chunk(&cur)?;
    }
    state.flush_literal()?;
    state.flush_copy()
}
