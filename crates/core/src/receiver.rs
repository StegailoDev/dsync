//! Destination side of a session: compares the incoming list with local
//! files, requests what is missing or different, and installs verified files
//! atomically.

use crate::chunk::{self, Chunk, read_at, write_at};
use crate::error::{Context, Result};
use crate::event::{Event, Events};
use crate::lanes::Lanes;
use crate::proto::*;
use crate::scan::{Excludes, has_trailing_separator, join_safe, ns_to_system_time};
use crate::sender::{WANT_CHECK, WANT_SIG, WANT_SIG_LATER, hash_reader};
use crate::stats::Stats;
use crate::wire::{self, Dec, Frame, read_frame};
use crate::{bail, err};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

/// Files smaller than this are always sent whole.
const DELTA_MIN_SIZE: u64 = 64 * 1024;
const MAX_DECOMPRESSED: usize = 8 * 1024 * 1024;
/// Threads hashing local files to plan delta transfers.
const PLANNERS: usize = 4;
/// From this size on, the sender gets the signature of a file while the old
/// version is still being read here, and answers what it can. If both versions
/// have the same size, the old one is also copied at once: then little has moved,
/// and only the changes are left to write.
const LARGE: u64 = 32 << 20;
/// Number of chunks in one `SIG` frame.
const SIG_PART: usize = 256;
/// Threads copying parts of an old version, and how much is worth one more.
const COPIERS: usize = 8;
const COPIER_BYTES: u64 = 8 << 20;
/// Large files updated at the same time. Each needs disk space for a second copy.
const LARGE_AT_ONCE: usize = 2;

struct Planned {
    target: PathBuf,
    size: u64,
    /// What a delta refers to, when one was requested.
    basis: Option<Basis>,
}

/// The old version of a file.
struct Basis {
    old: Arc<Old>,
    /// A copy of it, made while it is read.
    copy: Option<Temp>,
    /// For large files.
    _permit: Option<OwnedSemaphorePermit>,
}

#[derive(Default)]
struct Old {
    /// As far as it has been read.
    chunks: Mutex<Vec<Chunk>>,
    /// Neither it nor its copy is in use any more.
    complete: AtomicBool,
}

/// A temporary file, deleted when dropped.
struct Temp {
    path: PathBuf,
    file: Option<File>,
}

impl Temp {
    fn new(target: &Path) -> Result<Self> {
        let path = temp_path(target);
        let file = File::create(&path).with_ctx(|| format!("cannot create {}", path.display()))?;
        Ok(Self {
            path,
            file: Some(file),
        })
    }

    fn file(&self) -> &File {
        self.file.as_ref().expect("open until dropped")
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        // Windows deletes only closed files. After an installation there is
        // nothing left under this name.
        self.file = None;
        let _ = fs::remove_file(&self.path);
    }
}

/// Wakes up planners that wait for their turn when a session ends early.
struct CloseOnDrop(Arc<Semaphore>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

struct Shared {
    opts: Arc<Options>,
    stats: Arc<Stats>,
    plans: Mutex<HashMap<u64, Planned>>,
    /// Files arriving in several segments, by list index.
    /// `None` when complete.
    assemblies: Mutex<HashMap<u64, Option<Arc<Mutex<Assembly>>>>>,
    large: Arc<Semaphore>,
    events: Events,
}

/// A file being written by several segment streams at once.
struct Assembly {
    planned: Planned,
    rel: String,
    /// `None` once finished, or if it could not be created.
    tmp: Option<Temp>,
    /// Which segments are complete. Locked while one is written to: the same
    /// segment may arrive again on another connection.
    done: Arc<[Mutex<bool>]>,
    remaining: u64,
    failed: bool,
    mtime: i64,
    btime: i64,
    perm: u32,
}

struct PlanItem {
    index: u64,
    path: String,
    target: PathBuf,
    size: u64,
    check: bool,
    basis: bool,
}

enum Completion {
    Done,
    /// One segment of a file that is still incomplete.
    Partial,
    Retry(u64),
    Failed,
    ConnectionLost(String),
}

struct Dest {
    root: PathBuf,
    single: Option<PathBuf>,
}

impl Dest {
    fn target(&self, rel: &str) -> Result<PathBuf> {
        match &self.single {
            Some(path) => Ok(path.clone()),
            None => join_safe(&self.root, rel),
        }
    }
}

pub struct ReceiverOutcome {
    pub sender: Totals,
}

/// Events of a receiver that runs on the server, on their way to the client.
enum Note {
    Frame(Bytes),
    Flush(oneshot::Sender<()>),
}

/// Runs the receiving half of a session.
///
/// With `forward`, warnings, deletions and dry-run results are also sent to
/// the peer: that is where the user is when the receiver runs on a server.
#[allow(clippy::too_many_arguments)]
pub async fn run_receiver(
    lanes: Arc<Lanes>,
    cs: quinn::SendStream,
    mut cr: quinn::RecvStream,
    dest: String,
    opts: Arc<Options>,
    stats: Arc<Stats>,
    events: Events,
    forward: bool,
) -> Result<ReceiverOutcome> {
    let (notes_tx, mut notes_rx) = mpsc::unbounded_channel::<Note>();
    let events = if forward {
        let notes = notes_tx.clone();
        let dry_run = opts.dry_run;
        Events::new(move |event| {
            events.emit(event);
            let frame = match event {
                Event::Warning(text) => {
                    let mut f = Frame::new(T_WARN);
                    f.str(text);
                    f
                }
                // The sender knows which files it sent.
                Event::File(path) if dry_run => {
                    let mut f = Frame::new(T_NOTE);
                    f.u8(NOTE_FILE).str(path);
                    f
                }
                Event::Deleted(path) => {
                    let mut f = Frame::new(T_NOTE);
                    f.u8(NOTE_DELETED).str(path);
                    f
                }
                _ => return,
            };
            let _ = notes.send(Note::Frame(frame.finish()));
        })
    } else {
        events
    };
    let shared = Arc::new(Shared {
        opts: opts.clone(),
        stats: stats.clone(),
        plans: Mutex::new(HashMap::new()),
        assemblies: Mutex::new(HashMap::new()),
        large: Arc::new(Semaphore::new(LARGE_AT_ONCE)),
        events: events.clone(),
    });
    let _large = CloseOnDrop(shared.large.clone());
    let excludes = Excludes::new(&opts.excludes);

    // Control-stream writer, fed by the planner and the main loop.
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<Bytes>(64);
    let writer = tokio::spawn(async move {
        let mut cs = cs;
        while let Some(frame) = ctrl_rx.recv().await {
            wire::write(&mut cs, frame).await?;
        }
        cs.finish()?;
        Result::<()>::Ok(())
    });
    let forwarder = {
        let ctrl_tx = ctrl_tx.clone();
        tokio::spawn(async move {
            while let Some(note) = notes_rx.recv().await {
                match note {
                    Note::Frame(frame) => {
                        if ctrl_tx.send(frame).await.is_err() {
                            return;
                        }
                    }
                    // Nothing may follow DONE on the control stream.
                    Note::Flush(done) => {
                        let _ = done.send(());
                        return;
                    }
                }
            }
        })
    };

    // Data streams, from every lane of the session.
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<Completion>();
    let acceptor = {
        let mut new_lanes = lanes.watch();
        let shared = shared.clone();
        let done_tx = done_tx.clone();
        tokio::spawn(async move {
            let mut accepting = tokio::task::JoinSet::new();
            let mut primary = true;
            while let Some(conn) = new_lanes.recv().await {
                let shared = shared.clone();
                let done_tx = done_tx.clone();
                accepting.spawn(accept_streams(conn, shared, done_tx, primary));
                primary = false;
            }
            // Keep accepting until aborted.
            while accepting.join_next().await.is_some() {}
        })
    };

    let mut buf = Vec::new();
    let Some(T_LIST_BEGIN) = read_frame(&mut cr, &mut buf).await? else {
        bail!("expected file list from sender");
    };
    let mut d = Dec::new(&buf);
    let single_file = d.u8()? != 0;
    let dest_path = PathBuf::from(if dest.is_empty() { "." } else { dest.as_str() });
    let dest_map = if single_file {
        let target_is_dir = has_trailing_separator(&dest) || dest_path.is_dir();
        if target_is_dir {
            if !opts.dry_run {
                fs::create_dir_all(&dest_path)
                    .with_ctx(|| format!("cannot create {}", dest_path.display()))?;
            }
            Dest {
                root: dest_path,
                single: None,
            }
        } else {
            if let Some(parent) = dest_path.parent().filter(|p| !p.as_os_str().is_empty()) {
                if !opts.dry_run {
                    fs::create_dir_all(parent)?;
                }
            }
            Dest {
                root: dest_path
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_default(),
                single: Some(dest_path),
            }
        }
    } else {
        if !opts.dry_run {
            fs::create_dir_all(&dest_path)
                .with_ctx(|| format!("cannot create {}", dest_path.display()))?;
        }
        Dest {
            root: dest_path,
            single: None,
        }
    };

    // Planners: hash / sign local basis files in parallel, then send WANTs.
    let (plan_tx, plan_rx) = mpsc::channel::<PlanItem>(256);
    let plan_rx = Arc::new(Mutex::new(plan_rx));
    let planners: Vec<_> = (0..PLANNERS)
        .map(|_| {
            let shared = shared.clone();
            let ctrl_tx = ctrl_tx.clone();
            let plan_rx = plan_rx.clone();
            tokio::task::spawn_blocking(move || planner(&plan_rx, &shared, &ctrl_tx))
        })
        .collect();

    let mut keep = HashSet::<String>::new();
    let mut dirs = Vec::<(PathBuf, i64, u32)>::new();
    let mut safe_dirs = HashSet::<PathBuf>::new();
    let mut index = 0u64;
    let list_incomplete = loop {
        let Some(ty) = read_frame(&mut cr, &mut buf).await? else {
            bail!("sender closed the control stream before the end of the list");
        };
        match ty {
            T_ENTRIES => {
                let mut d = Dec::new(&buf);
                let n = d.var()?;
                for _ in 0..n {
                    let entry = Entry::decode(&mut d)?;
                    let i = index;
                    index += 1;
                    let target = dest_map.target(&entry.path)?;
                    if opts.delete {
                        keep.insert(entry.path.clone());
                    }
                    if dest_map.single.is_none() && !opts.dry_run {
                        ensure_no_symlink_parents(&dest_map.root, &target, &mut safe_dirs)?;
                    }
                    match entry.kind {
                        Kind::Dir => {
                            Stats::add(&stats.dirs, 1);
                            if !opts.dry_run {
                                make_dir(&target, opts.delete)?;
                                dirs.push((target, entry.mtime, entry.mode));
                            }
                        }
                        Kind::Symlink => {
                            if !opts.dry_run {
                                if let Err(e) = make_symlink(&target, &entry.link) {
                                    Stats::add(&stats.errors, 1);
                                    events.warn(format!("{}: {e}", entry.path));
                                }
                            }
                        }
                        Kind::File => {
                            Stats::add(&stats.files, 1);
                            Stats::add(&stats.bytes, entry.size);
                            if let Some(item) = plan_file(i, &entry, target, &shared)? {
                                if opts.dry_run {
                                    events.emit(Event::File(&entry.path));
                                    continue;
                                }
                                Stats::add(&stats.files_planned, 1);
                                Stats::add(&stats.bytes_planned, entry.size);
                                plan_tx
                                    .send(item)
                                    .await
                                    .map_err(|_| err!("planner stopped"))?;
                            }
                        }
                    }
                }
            }
            T_WARN => shared.events.warn(Dec::new(&buf).str()?),
            T_LIST_END => break Dec::new(&buf).u8()? != 0,
            T_ERROR => bail!("sender error: {}", Dec::new(&buf).str()?),
            other => bail!("unexpected frame {other} from sender"),
        }
    };
    stats.list_done.store(true, Relaxed);
    drop(plan_tx);
    let mut expected = 0;
    for planner in planners {
        expected += planner.await??;
    }

    let mut completed = 0u64;
    while completed < expected {
        match done_rx.recv().await {
            Some(Completion::Done | Completion::Failed) => completed += 1,
            Some(Completion::Partial) => {}
            Some(Completion::Retry(i)) => {
                completed += 1;
                expected += 1;
                let mut f = Frame::new(T_WANT);
                f.var(i).u8(0);
                ctrl_tx
                    .send(f.finish())
                    .await
                    .map_err(|_| err!("control stream closed"))?;
            }
            Some(Completion::ConnectionLost(e)) => bail!("connection lost: {e}"),
            None => bail!("transfer tasks stopped unexpectedly"),
        }
    }
    acceptor.abort();

    if !opts.dry_run {
        // Directory times last: creating files inside touches them.
        for (dir, mtime, mode) in dirs.iter().rev() {
            if opts.preserve_perms {
                set_mode(dir, *mode);
            }
            let _ = set_dir_mtime(dir, *mtime);
        }
    }
    if opts.delete && dest_map.single.is_none() {
        if list_incomplete {
            // What could not be read at the source is not gone from it.
            events.warn("the source could not be read completely, nothing was deleted");
        } else {
            delete_extraneous(&dest_map.root, &keep, &excludes, &shared);
        }
    }
    let (flush_tx, flushed) = oneshot::channel();
    if notes_tx.send(Note::Flush(flush_tx)).is_ok() {
        let _ = flushed.await;
    }
    let _ = forwarder.await;

    let mut done = Frame::new(T_DONE);
    stats.totals().encode(&mut done);
    ctrl_tx
        .send(done.finish())
        .await
        .map_err(|_| err!("control stream closed"))?;
    drop(ctrl_tx);
    writer.await??;

    let sender_totals = loop {
        let Some(ty) = read_frame(&mut cr, &mut buf).await? else {
            bail!("sender closed the session without a summary");
        };
        match ty {
            T_BYE => break Totals::decode(&mut Dec::new(&buf))?,
            T_WARN => shared.events.warn(Dec::new(&buf).str()?),
            T_ERROR => bail!("sender error: {}", Dec::new(&buf).str()?),
            other => bail!("unexpected frame {other} from sender"),
        }
    };
    lanes.close_all(b"done");
    Ok(ReceiverOutcome {
        sender: sender_totals,
    })
}

async fn accept_streams(
    conn: quinn::Connection,
    shared: Arc<Shared>,
    done_tx: mpsc::UnboundedSender<Completion>,
    primary: bool,
) {
    loop {
        match conn.accept_uni().await {
            Ok(stream) => {
                let shared = shared.clone();
                let done_tx = done_tx.clone();
                tokio::spawn(async move {
                    let completion = match receive_file(stream, &shared).await {
                        Ok(c) => c,
                        Err(e) => {
                            Stats::add(&shared.stats.errors, 1);
                            shared.events.warn(e.to_string());
                            Completion::Failed
                        }
                    };
                    let _ = done_tx.send(completion);
                });
            }
            Err(e) => {
                // Losing an extra lane only fails the streams it carried.
                if primary {
                    let _ = done_tx.send(Completion::ConnectionLost(crate::relay::describe(
                        &conn, &e,
                    )));
                }
                return;
            }
        }
    }
}

/// Decides what to do with one file of the list. Returns `None` when the
/// local copy is already current.
fn plan_file(
    index: u64,
    entry: &Entry,
    target: PathBuf,
    shared: &Shared,
) -> Result<Option<PlanItem>> {
    let opts = &shared.opts;
    let local = fs::symlink_metadata(&target).ok();
    let mut basis = false;
    let mut check = false;
    match local {
        None => {}
        Some(meta) if meta.is_file() => {
            let same = meta.len() == entry.size
                && meta
                    .modified()
                    .map(|t| (crate::scan::system_time_ns(t) - entry.mtime).abs() < 1_000)
                    .unwrap_or(false);
            if same && !opts.checksum {
                if opts.preserve_perms && !opts.dry_run {
                    set_mode(&target, entry.mode);
                }
                Stats::add(&shared.stats.files_unchanged, 1);
                return Ok(None);
            }
            check = opts.checksum && meta.len() == entry.size;
            basis =
                !opts.whole_file && entry.size >= DELTA_MIN_SIZE && meta.len() >= DELTA_MIN_SIZE;
        }
        Some(meta) => {
            if opts.dry_run {
                return Ok(Some(dummy(index, entry, target)));
            }
            if meta.is_dir() {
                if !opts.delete {
                    bail!(
                        "cannot replace directory {} with a file (use --delete)",
                        target.display()
                    );
                }
                fs::remove_dir_all(&target)?;
            } else {
                fs::remove_file(&target)?;
            }
        }
    }
    Ok(Some(PlanItem {
        index,
        path: entry.path.clone(),
        target,
        size: entry.size,
        check,
        basis,
    }))
}

fn dummy(index: u64, entry: &Entry, target: PathBuf) -> PlanItem {
    PlanItem {
        index,
        path: entry.path.clone(),
        target,
        size: entry.size,
        check: false,
        basis: false,
    }
}

fn planner(
    rx: &Mutex<mpsc::Receiver<PlanItem>>,
    shared: &Shared,
    ctrl_tx: &mpsc::Sender<Bytes>,
) -> Result<u64> {
    let mut sent = 0u64;
    loop {
        let Some(item) = rx.lock().expect("plan lock").blocking_recv() else {
            break;
        };
        let bits = chunk::avg_bits_for(item.size);
        let mut flags = 0u8;
        let mut check_hash = None;
        let want = |flags: u8, check: Option<[u8; 32]>| {
            let mut f = Frame::new(T_WANT);
            f.var(item.index).u8(flags);
            if let Some(h) = check {
                f.raw(&h);
            }
            f
        };
        let mut basis = None;
        if item.check || item.basis {
            match File::open(&item.target) {
                Ok(mut file) => {
                    if item.check {
                        check_hash = Some(hash_reader(&mut file)?);
                        flags |= WANT_CHECK;
                        file.seek(SeekFrom::Start(0))?;
                    }
                    if item.basis {
                        let size = file.metadata()?.len();
                        if size.min(item.size) >= LARGE {
                            let f = want(flags | WANT_SIG | WANT_SIG_LATER, check_hash);
                            want_large(item, &file, size, f, shared, ctrl_tx)?;
                            sent += 1;
                            continue;
                        }
                        match read_basis(&file, size, bits) {
                            Ok(b) => {
                                basis = Some(b);
                                flags |= WANT_SIG;
                            }
                            // Then the whole file is sent.
                            Err(e) => shared
                                .events
                                .warn(format!("cannot use the old version of {}: {e}", item.path)),
                        }
                    }
                }
                Err(e) => shared
                    .events
                    .warn(format!("cannot read old version of {}: {e}", item.path)),
            }
        }
        let mut f = want(flags, check_hash);
        if let Some(basis) = &basis {
            f.u8(bits);
            for chunk in basis.old.chunks.lock().expect("chunks lock").iter() {
                f.raw(&chunk.short_hash());
            }
        }
        shared.plans.lock().expect("plans lock").insert(
            item.index,
            Planned {
                target: item.target,
                size: item.size,
                basis,
            },
        );
        ctrl_tx
            .blocking_send(f.finish())
            .map_err(|_| err!("control stream closed"))?;
        sent += 1;
    }
    Ok(sent)
}

/// Asks for a large file, and sends the signature of its old version while that
/// is being read.
fn want_large(
    item: PlanItem,
    file: &File,
    old_size: u64,
    mut want: Frame,
    shared: &Shared,
    ctrl_tx: &mpsc::Sender<Bytes>,
) -> Result<()> {
    let bits = chunk::avg_bits_for(item.size);
    let send = |f: Frame| {
        ctrl_tx
            .blocking_send(f.finish())
            .map_err(|_| err!("control stream closed"))
    };
    let permit = tokio::runtime::Handle::current()
        .block_on(shared.large.clone().acquire_owned())
        .map_err(|_| err!("session ended"))?;
    let copy = if old_size == item.size {
        // Without it, the old version is copied later.
        Temp::new(&item.target).ok()
    } else {
        None
    };
    let copy_to = copy.as_ref().and_then(|t| t.file().try_clone().ok());
    let old = Arc::new(Old::default());
    shared.plans.lock().expect("plans lock").insert(
        item.index,
        Planned {
            target: item.target,
            size: item.size,
            basis: Some(Basis {
                old: old.clone(),
                copy: copy.filter(|_| copy_to.is_some()),
                _permit: Some(permit),
            }),
        },
    );
    want.u8(bits);
    send(want)?;
    let part = |last: bool| {
        let mut f = Frame::with_capacity(T_SIG, SIG_PART * 16 + 16);
        f.var(item.index).u8(u8::from(last));
        f
    };
    let (mut f, mut count) = (part(false), 0);
    let result = chunk::scan(file, old_size, bits, copy_to.as_ref(), |c| {
        old.chunks.lock().expect("chunks lock").push(c);
        f.raw(&c.short_hash());
        count += 1;
        if count % SIG_PART == 0 {
            send(std::mem::replace(&mut f, part(false)))?;
        }
        Ok(())
    });
    if let Err(e) = result {
        if ctrl_tx.is_closed() {
            return Err(e);
        }
        // What was read so far can still be used.
        shared.events.warn(format!(
            "cannot use all of the old version of {}: {e}",
            item.path
        ));
    }
    drop(copy_to);
    old.complete.store(true, Release);
    send(f)?;
    send(part(true))
}

/// Cuts the old version of a file into chunks.
fn read_basis(file: &File, size: u64, bits: u8) -> Result<Basis> {
    let mut chunks = Vec::new();
    chunk::scan(file, size, bits, None, |c| {
        chunks.push(c);
        Ok(())
    })?;
    Ok(Basis {
        old: Arc::new(Old {
            chunks: Mutex::new(chunks),
            complete: true.into(),
        }),
        copy: None,
        _permit: None,
    })
}

enum Msg {
    Frame(u8, Vec<u8>),
}

async fn receive_file(mut stream: quinn::RecvStream, shared: &Arc<Shared>) -> Result<Completion> {
    let mut buf = Vec::new();
    match read_frame(&mut stream, &mut buf).await? {
        Some(T_FILE) => {}
        Some(T_MOVED) => return Ok(Completion::Partial),
        _ => bail!("data stream without a file header"),
    }
    let mut d = Dec::new(&buf);
    let index = d.var()?;
    let rel = d.str()?.to_string();
    let mode = d.u8()?;
    let size = d.var()?;
    let mtime = d.i64()?;
    let btime = d.i64()?;
    let perm = d.var()? as u32;
    let offset = d.var()?;
    let len = d.var()?;
    let count = d.var()?;
    if count > 1 {
        let seg = Segment {
            index,
            rel,
            mode,
            size,
            offset,
            len,
            count,
            mtime,
            btime,
            perm,
        };
        return receive_segment(stream, seg, shared).await;
    }
    let mut planned = shared
        .plans
        .lock()
        .expect("plans lock")
        .remove(&index)
        .ok_or_else(|| err!("sender sent an unrequested file: {rel}"))?;

    let (tx, rx) = mpsc::channel::<Msg>(1);
    let writer = {
        let shared = shared.clone();
        tokio::task::spawn_blocking(move || {
            write_file(rx, &mut planned, mode, mtime, btime, perm, &shared).map(|c| (c, planned))
        })
    };
    loop {
        let mut frame = Vec::new();
        match read_frame(&mut stream, &mut frame).await {
            Ok(Some(ty)) => {
                let last = ty == T_END || ty == T_FAIL;
                if tx.send(Msg::Frame(ty, frame)).await.is_err() || last {
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => {
                drop(tx);
                let _ = writer.await;
                return Err(e.context(&rel));
            }
        }
    }
    drop(tx);
    let (completion, planned) = writer.await?.with_ctx(|| rel.clone())?;
    if let Completion::Retry(_) = completion {
        shared.events.warn(format!(
            "{rel}: delta verification failed, retrying whole file"
        ));
        shared.plans.lock().expect("plans lock").insert(
            index,
            Planned {
                basis: None,
                ..planned
            },
        );
        return Ok(Completion::Retry(index));
    }
    if matches!(completion, Completion::Done) && mode != MODE_UNCHANGED {
        shared.events.emit(Event::File(&rel));
    }
    Ok(completion)
}

struct Segment {
    index: u64,
    rel: String,
    mode: u8,
    size: u64,
    offset: u64,
    len: u64,
    count: u64,
    mtime: i64,
    btime: i64,
    perm: u32,
}

/// Finds or starts the assembly a segment belongs to. Every segment of a
/// file gets the same assembly, so exactly one of them completes the file.
/// Returns `None` if that has happened.
fn assembly_for(seg: &Segment, shared: &Shared) -> Result<Option<Arc<Mutex<Assembly>>>> {
    let mut plans = shared.plans.lock().expect("plans lock");
    let mut assemblies = shared.assemblies.lock().expect("assemblies lock");
    if let Some(a) = assemblies.get(&seg.index) {
        return Ok(a.clone());
    }
    let planned = plans
        .remove(&seg.index)
        .ok_or_else(|| err!("sender sent an unrequested file: {}", seg.rel))?;
    let valid = seg.mode == MODE_FULL
        && seg.size == planned.size
        && seg.count == seg.size.div_ceil(crate::sender::SEGMENT)
        && seg.count <= 1 << 20;
    let create = || {
        if !valid {
            bail!("unexpected segments");
        }
        let tmp = Temp::new(&planned.target)?;
        tmp.file().set_len(seg.size)?;
        Ok(tmp)
    };
    let tmp = match create() {
        Ok(tmp) => Some(tmp),
        Err(e) => {
            Stats::add(&shared.stats.errors, 1);
            shared.events.warn(format!("{}: {e}", seg.rel));
            None
        }
    };
    let a = Arc::new(Mutex::new(Assembly {
        planned,
        rel: seg.rel.clone(),
        failed: tmp.is_none(),
        tmp,
        done: (0..if valid { seg.count } else { 0 })
            .map(|_| Mutex::new(false))
            .collect(),
        remaining: seg.count,
        mtime: seg.mtime,
        btime: seg.btime,
        perm: seg.perm,
    }));
    assemblies.insert(seg.index, Some(a.clone()));
    Ok(Some(a))
}

async fn receive_segment(
    mut stream: quinn::RecvStream,
    seg: Segment,
    shared: &Arc<Shared>,
) -> Result<Completion> {
    let Some(asm) = assembly_for(&seg, shared)? else {
        let _ = stream.stop(MOVED.into());
        return Ok(Completion::Partial);
    };
    let done = asm.lock().expect("assembly lock").done.clone();
    let segment = (seg.offset / crate::sender::SEGMENT) as usize;
    let in_range = seg.len > 0
        && seg.offset % crate::sender::SEGMENT == 0
        && seg
            .offset
            .checked_add(seg.len)
            .is_some_and(|end| end <= seg.size);
    let file = {
        let a = asm.lock().expect("assembly lock");
        if a.failed || !in_range {
            None
        } else {
            a.tmp.as_ref().and_then(|t| t.file().try_clone().ok())
        }
    };
    let result = match file {
        None => Err(err!("skipped")),
        Some(_) if *done[segment].lock().expect("segment lock") => {
            let _ = stream.stop(MOVED.into());
            return Ok(Completion::Partial);
        }
        Some(file) => {
            let (tx, rx) = mpsc::channel::<Msg>(1);
            let writer = {
                let shared = shared.clone();
                let (offset, len) = (seg.offset, seg.len);
                tokio::task::spawn_blocking(move || {
                    write_segment(rx, &file, offset, len, &done[segment], &shared.stats)
                })
            };
            let mut result = Ok(true);
            loop {
                let mut frame = Vec::new();
                match read_frame(&mut stream, &mut frame).await {
                    Ok(Some(ty)) => {
                        let last = matches!(ty, T_END | T_FAIL | T_MOVED);
                        if tx.send(Msg::Frame(ty, frame)).await.is_err() || last {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        result = Err(e);
                        break;
                    }
                }
            }
            drop(tx);
            let written = writer.await?;
            result.and(written)
        }
    };
    if let Ok(false) = result {
        let _ = stream.stop(MOVED.into());
        return Ok(Completion::Partial);
    }
    let finished = {
        let mut a = asm.lock().expect("assembly lock");
        if let Err(e) = &result {
            if !a.failed {
                a.failed = true;
                Stats::add(&shared.stats.errors, 1);
                shared.events.warn(format!("{}: {e}", a.rel));
            }
        }
        a.remaining -= 1;
        a.remaining == 0
    };
    if !finished {
        return Ok(Completion::Partial);
    }
    shared
        .assemblies
        .lock()
        .expect("assemblies lock")
        .insert(seg.index, None);
    let shared = shared.clone();
    tokio::task::spawn_blocking(move || {
        let mut a = asm.lock().expect("assembly lock");
        let tmp = a.tmp.take();
        if a.failed {
            return Completion::Failed;
        }
        let tmp = tmp.expect("assembly file");
        match install(tmp, &a.planned.target, a.mtime, a.btime, a.perm, &shared) {
            Ok(()) => {
                shared.events.emit(Event::File(&a.rel));
                Completion::Done
            }
            Err(e) => {
                Stats::add(&shared.stats.errors, 1);
                shared.events.warn(format!("{}: {e}", a.rel));
                Completion::Failed
            }
        }
    })
    .await
    .map_err(Into::into)
}

/// Writes one segment at its offset and checks its length and hash. Returns
/// `false` if it arrives, or has arrived, on another connection.
fn write_segment(
    mut rx: mpsc::Receiver<Msg>,
    file: &File,
    offset: u64,
    len: u64,
    done: &Mutex<bool>,
    stats: &Stats,
) -> Result<bool> {
    let mut hasher = blake3::Hasher::new();
    let mut inflater = Inflater::default();
    let (mut pos, mut payload_bytes) = (0u64, 0u64);
    while let Some(Msg::Frame(ty, payload)) = rx.blocking_recv() {
        let mut done = done.lock().expect("segment lock");
        if ty == T_MOVED || *done {
            stats.literal_bytes.fetch_sub(pos, Relaxed);
            stats.payload_bytes.fetch_sub(payload_bytes, Relaxed);
            return Ok(false);
        }
        match ty {
            T_DATA | T_DATA_Z => {
                let (data, wire_len) = inflater.data(ty, &payload)?;
                if pos + data.len() as u64 > len {
                    bail!("segment longer than announced");
                }
                write_at(file, data, offset + pos)?;
                hasher.update(data);
                pos += data.len() as u64;
                payload_bytes += wire_len as u64;
                Stats::add(&stats.literal_bytes, data.len() as u64);
                Stats::add(&stats.payload_bytes, wire_len as u64);
            }
            T_END => {
                let expected = Dec::new(&payload).hash32()?;
                if pos != len {
                    bail!("segment shorter than announced");
                }
                if *hasher.finalize().as_bytes() != expected {
                    bail!("content hash mismatch after transfer");
                }
                *done = true;
                return Ok(true);
            }
            T_FAIL => bail!("{}", Dec::new(&payload).str()?),
            other => bail!("unexpected frame {other} in file data"),
        }
    }
    bail!("data stream ended before the end of the segment")
}

/// Turns DATA / DATA_Z payloads into raw bytes.
#[derive(Default)]
struct Inflater {
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    out: Vec<u8>,
}

impl Inflater {
    /// Returns the raw bytes and the size they had on the wire.
    fn data<'a>(&'a mut self, ty: u8, payload: &'a [u8]) -> Result<(&'a [u8], usize)> {
        if ty == T_DATA {
            return Ok((payload, payload.len()));
        }
        let mut d = Dec::new(payload);
        let raw_len = d.usize()?;
        if raw_len > MAX_DECOMPRESSED {
            bail!("compressed block too large");
        }
        let z = match self.zstd.as_mut() {
            Some(z) => z,
            None => self.zstd.insert(zstd::bulk::Decompressor::new()?),
        };
        self.out.clear();
        self.out.reserve(raw_len);
        let compressed = d.rest();
        let n = z.decompress_to_buffer(compressed, &mut self.out)?;
        if n != raw_len {
            bail!("corrupt compressed block");
        }
        Ok((&self.out, compressed.len()))
    }
}

fn temp_path(target: &Path) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let n = COUNTER.fetch_add(1, Relaxed);
    target.with_file_name(format!(".{name}.{}-{n}.dsync-tmp", std::process::id()))
}

fn write_file(
    mut rx: mpsc::Receiver<Msg>,
    planned: &mut Planned,
    mode: u8,
    mtime: i64,
    btime: i64,
    perm: u32,
    shared: &Shared,
) -> Result<Completion> {
    let stats = &shared.stats;
    if mode == MODE_UNCHANGED {
        if let Some(Msg::Frame(ty, payload)) = rx.blocking_recv() {
            match ty {
                T_END => {
                    let _ = apply_times(&planned.target, None, mtime, btime);
                    if shared.opts.preserve_perms {
                        set_mode(&planned.target, perm);
                    }
                    Stats::add(&stats.files_unchanged, 1);
                    Stats::add(&stats.matched_bytes, planned.size);
                    return Ok(Completion::Done);
                }
                T_FAIL => bail!("{}", Dec::new(&payload).str()?),
                other => bail!("unexpected frame {other}"),
            }
        }
        bail!("stream ended early");
    }
    let basis = planned.basis.take();
    let is_delta = basis.is_some();
    let (tmp, ok) = write_temp(&mut rx, &planned.target, basis, mode, stats)?;
    if !ok {
        if is_delta {
            return Ok(Completion::Retry(0));
        }
        bail!("content hash mismatch after transfer");
    }
    install(tmp, &planned.target, mtime, btime, perm, shared)?;
    Ok(Completion::Done)
}

/// Writes the incoming file into a temporary one. Also returns whether the
/// hash matched.
fn write_temp(
    rx: &mut mpsc::Receiver<Msg>,
    target: &Path,
    basis: Option<Basis>,
    mode: u8,
    stats: &Stats,
) -> Result<(Temp, bool)> {
    let is_delta = mode == MODE_DELTA;
    let (known, copy, _permit) = match basis {
        Some(b) if is_delta => (b.old, b.copy, b._permit),
        None if is_delta => bail!("delta data without a basis file"),
        _ => Default::default(),
    };
    let copied = copy.is_some();
    let tmp = match copy {
        Some(copy) => copy,
        None => Temp::new(target)?,
    };
    let old = is_delta.then(|| File::open(target)).transpose()?;
    let mut hasher = blake3::Hasher::new();
    let mut inflater = Inflater::default();
    let mut pos = 0u64;
    while let Some(Msg::Frame(ty, payload)) = rx.blocking_recv() {
        match ty {
            T_DATA | T_DATA_Z => {
                let (data, wire_len) = inflater.data(ty, &payload)?;
                write_at(tmp.file(), data, pos)?;
                pos += data.len() as u64;
                if is_delta {
                    hasher.update(blake3::hash(data).as_bytes());
                } else {
                    hasher.update(data);
                }
                Stats::add(&stats.literal_bytes, data.len() as u64);
                Stats::add(&stats.payload_bytes, wire_len as u64);
            }
            T_COPY => {
                let Some(old) = &old else {
                    bail!("copy instruction without a basis file");
                };
                let mut d = Dec::new(&payload);
                let start = d.usize()?;
                let count = d.usize()?;
                let (from, range) = {
                    let chunks = known.chunks.lock().expect("chunks lock");
                    let range = start
                        .checked_add(count)
                        .and_then(|end| chunks.get(start..end))
                        .filter(|r| !r.is_empty())
                        .ok_or_else(|| err!("copy instruction out of range"))?;
                    let from = start.checked_sub(1).map_or(0, |i| chunks[i].end);
                    (from, range.to_vec())
                };
                let len = range[range.len() - 1].end - from;
                if copied && from == pos {
                    // Hashed when it was copied here.
                    for chunk in &range {
                        hasher.update(&chunk.hash);
                    }
                    Stats::add(&stats.matched_bytes, len);
                } else {
                    for hash in copy_chunks(old, &range, from, tmp.file(), pos, stats)? {
                        hasher.update(&hash);
                    }
                }
                pos += len;
            }
            T_END => {
                let expected = Dec::new(&payload).hash32()?;
                if is_delta && !known.complete.load(Acquire) {
                    bail!("the sender did not wait for the whole signature");
                }
                if copied {
                    tmp.file().set_len(pos)?;
                }
                return Ok((tmp, *hasher.finalize().as_bytes() == expected));
            }
            T_FAIL => bail!("{}", Dec::new(&payload).str()?),
            other => bail!("unexpected frame {other} in file data"),
        }
    }
    bail!("data stream ended before the end of the file")
}

/// Copies consecutive chunks of `old`, the first of which starts at `from`, to
/// `pos` in `new`. Returns the hashes of what was copied.
fn copy_chunks(
    old: &File,
    chunks: &[Chunk],
    from: u64,
    new: &File,
    pos: u64,
    stats: &Stats,
) -> Result<Vec<chunk::Hash>> {
    let copy = |chunks: &[Chunk], mut from: u64, mut pos: u64| -> Result<Vec<chunk::Hash>> {
        let mut buf = Vec::new();
        let mut hashes = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let len = chunk.end - from;
            buf.resize(len as usize, 0);
            read_at(old, &mut buf, from)?;
            write_at(new, &buf, pos)?;
            hashes.push(*blake3::hash(&buf).as_bytes());
            from = chunk.end;
            pos += len;
            Stats::add(&stats.matched_bytes, len);
        }
        Ok(hashes)
    };
    let bytes = chunks.last().map_or(0, |c| c.end - from);
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(COPIERS)
        .min((bytes / COPIER_BYTES) as usize);
    if threads < 2 {
        return copy(chunks, from, pos);
    }
    let copy = &copy;
    std::thread::scope(|s| {
        let mut start = from;
        let parts: Vec<_> = chunks
            .chunks(chunks.len().div_ceil(threads))
            .map(|part| {
                let (at, to) = (start, pos + (start - from));
                start = part[part.len() - 1].end;
                s.spawn(move || copy(part, at, to))
            })
            .collect();
        let mut hashes = Vec::with_capacity(chunks.len());
        for part in parts {
            hashes.extend(part.join().map_err(|_| err!("copying stopped"))??);
        }
        Ok(hashes)
    })
}

/// Puts a finished file in its place.
fn install(
    mut tmp: Temp,
    target: &Path,
    mtime: i64,
    btime: i64,
    perm: u32,
    shared: &Shared,
) -> Result<()> {
    if shared.opts.fsync {
        tmp.file().sync_all()?;
    }
    apply_times(&tmp.path, Some(tmp.file()), mtime, btime)?;
    if shared.opts.preserve_perms {
        set_mode(&tmp.path, perm);
    }
    tmp.file = None;
    replace(&tmp.path, target)?;
    Stats::add(&shared.stats.files_transferred, 1);
    Ok(())
}

fn replace(tmp: &Path, target: &Path) -> Result<()> {
    match fs::rename(tmp, target) {
        Ok(()) => Ok(()),
        Err(e) => {
            // Windows refuses to replace read-only files.
            if let Ok(meta) = fs::metadata(target) {
                if meta.permissions().readonly() {
                    let mut perms = meta.permissions();
                    #[allow(clippy::permissions_set_readonly_false)]
                    perms.set_readonly(false);
                    fs::set_permissions(target, perms)?;
                    fs::rename(tmp, target)?;
                    return Ok(());
                }
            }
            Err(err!("cannot install {}: {e}", target.display()))
        }
    }
}

#[cfg_attr(not(windows), allow(unused_mut))]
fn apply_times(path: &Path, file: Option<&File>, mtime: i64, btime: i64) -> Result<()> {
    let mut times = fs::FileTimes::new().set_modified(ns_to_system_time(mtime));
    #[cfg(windows)]
    if btime != 0 {
        use std::os::windows::fs::FileTimesExt;
        times = times.set_created(ns_to_system_time(btime));
    }
    let _ = btime;
    match file {
        Some(f) => f.set_times(times)?,
        None => fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .set_times(times)?,
    }
    Ok(())
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::symlink_metadata(path) {
        if !meta.file_type().is_symlink() && meta.permissions().mode() & 0o7777 != mode {
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode));
        }
    }
}

#[cfg(not(unix))]
fn set_mode(_path: &Path, _mode: u32) {}

#[cfg(unix)]
fn set_dir_mtime(dir: &Path, mtime: i64) -> Result<()> {
    let f = File::open(dir)?;
    f.set_modified(ns_to_system_time(mtime))?;
    Ok(())
}

#[cfg(windows)]
fn set_dir_mtime(dir: &Path, mtime: i64) -> Result<()> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_WRITE_ATTRIBUTES: u32 = 0x100;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    let f = fs::OpenOptions::new()
        .access_mode(FILE_WRITE_ATTRIBUTES)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)?;
    f.set_modified(ns_to_system_time(mtime))?;
    Ok(())
}

fn make_dir(target: &Path, delete: bool) -> Result<()> {
    match fs::symlink_metadata(target) {
        Ok(m) if m.is_dir() => Ok(()),
        Ok(_) => {
            if !delete {
                bail!(
                    "cannot replace file {} with a directory (use --delete)",
                    target.display()
                );
            }
            fs::remove_file(target)?;
            fs::create_dir_all(target)?;
            Ok(())
        }
        Err(_) => {
            fs::create_dir_all(target)
                .with_ctx(|| format!("cannot create {}", target.display()))?;
            Ok(())
        }
    }
}

#[cfg(unix)]
fn make_symlink(target: &Path, link: &str) -> Result<()> {
    if let Ok(meta) = fs::symlink_metadata(target) {
        if meta.file_type().is_symlink() {
            if fs::read_link(target).ok().as_deref() == Some(Path::new(link)) {
                return Ok(());
            }
            fs::remove_file(target)?;
        } else if meta.is_dir() {
            bail!("a directory is in the way of symlink {}", target.display());
        } else {
            fs::remove_file(target)?;
        }
    }
    std::os::unix::fs::symlink(link, target)?;
    Ok(())
}

#[cfg(not(unix))]
fn make_symlink(target: &Path, _link: &str) -> Result<()> {
    bail!(
        "symlinks are not supported on this platform, skipped {}",
        target.display()
    )
}

/// Refuses to write through a symlinked directory inside the destination,
/// which a hostile or confused peer could otherwise use to escape it.
fn ensure_no_symlink_parents(
    root: &Path,
    target: &Path,
    safe: &mut HashSet<PathBuf>,
) -> Result<()> {
    let Ok(rel) = target.strip_prefix(root) else {
        return Ok(());
    };
    let mut cur = root.to_path_buf();
    let mut parts = rel.components().peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            break;
        }
        cur.push(part);
        if safe.contains(&cur) {
            continue;
        }
        if let Ok(meta) = fs::symlink_metadata(&cur) {
            if meta.file_type().is_symlink() {
                bail!("refusing to write through symlink {}", cur.display());
            }
            safe.insert(cur.clone());
        }
    }
    Ok(())
}

fn delete_extraneous(root: &Path, keep: &HashSet<String>, excludes: &Excludes, shared: &Shared) {
    let mut stack = vec![(root.to_path_buf(), String::new())];
    while let Some((dir, prefix)) = stack.pop() {
        let Ok(read) = fs::read_dir(&dir) else {
            continue;
        };
        for item in read.flatten() {
            let name = item.file_name().to_string_lossy().into_owned();
            let rel = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}/{name}")
            };
            let Ok(ft) = item.file_type() else { continue };
            let is_dir = ft.is_dir() && !ft.is_symlink();
            if excludes.matches(&rel, &name, is_dir) {
                continue;
            }
            if keep.contains(&rel) {
                if is_dir {
                    stack.push((item.path(), rel));
                }
                continue;
            }
            let result = if shared.opts.dry_run {
                Ok(())
            } else if is_dir {
                fs::remove_dir_all(item.path())
            } else {
                fs::remove_file(item.path())
            };
            match result {
                Ok(()) => {
                    Stats::add(&shared.stats.files_deleted, 1);
                    shared.events.emit(Event::Deleted(&rel));
                }
                Err(e) => {
                    Stats::add(&shared.stats.errors, 1);
                    shared.events.warn(format!("cannot delete {rel}: {e}"));
                }
            }
        }
    }
}
