//! Destination side of a session: compares the incoming list with local
//! files, requests what is missing or different, and installs verified files
//! atomically.

use crate::chunk::{self, Chunk, read_at, write_at};
use crate::error::{Context, Result};
use crate::event::{Event, Events};
use crate::filter::Filter;
use crate::lanes::{Lanes, first};
use crate::meta::{self, Meta};
use crate::partial::{self, SEGMENT, Temp};
use crate::pool::{Buffer, Decompressor};
use crate::proto::*;
use crate::removal::{self, Removal};
use crate::scan::{entry_from_meta, has_trailing_separator, join_safe};
use crate::sender::{MEANTIME, WANT_CHECK, WANT_REST, WANT_SIG, WANT_SIG_LATER, hash_reader};
use crate::session::error_from;
use crate::stats::{Failed, Stats};
use crate::tasks;
use crate::watch::Sig;
use crate::wire::{self, Dec, Frame, read_block, read_frame};
use crate::{ErrorKind, bail, err, gone};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{
    AtomicBool,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

/// Files up to this size are received completely before they are written.
const SMALL: u64 = 64 * 1024;
const SMALL_FRAMES: usize = 4;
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
    /// What an earlier attempt left, and which segments are complete.
    rest: Option<(Temp, Vec<bool>)>,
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

/// Wakes up planners that wait for their turn when a session ends early.
struct CloseOnDrop(Arc<Semaphore>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

struct Shared {
    opts: Arc<Options>,
    features: u64,
    stats: Arc<Stats>,
    plans: Mutex<HashMap<u64, Planned>>,
    /// Files arriving in several segments, by list index.
    /// `None` when complete.
    assemblies: Mutex<HashMap<u64, Option<Arc<Mutex<Assembly>>>>>,
    large: Arc<Semaphore>,
    events: Events,
    guard: Option<Guard>,
    /// Set before the first file.
    removal: OnceLock<Removal>,
}

/// What a round may replace, see [`Round`].
struct Guard {
    first: u64,
    expected: Expected,
    listed: Mutex<Vec<Listed>>,
}

type Expected = Box<dyn Fn(usize, &str) -> Option<Sig> + Send + Sync>;
type Finish = Box<dyn FnOnce(&[Listed], &mut Frame) + Send>;

/// An entry of a round and, once it is in place, how it is there. That is not
/// looked up afterwards: something else may have changed it again.
pub type Listed = (Entry, Option<Entry>);

/// One of many rounds on the same connections. Nothing is replaced that is not
/// known, and an entry that cannot be written does not end the round.
pub struct Round {
    /// Number of the first entry. No two rounds share numbers.
    pub first: u64,
    /// What there is at the place of an entry, by its number in this round and
    /// its path.
    pub expected: Expected,
    pub streams: Arc<tokio::sync::Mutex<DataStreams>>,
    /// Adds to the last message, given the entries and which are in place.
    pub finish: Finish,
}

impl Shared {
    fn removal(&self) -> &Removal {
        self.removal.get().expect("the destination is known")
    }

    /// Whether the entry may replace what is there.
    fn may_replace(&self, index: u64, target: &Path) -> bool {
        let Some(guard) = &self.guard else {
            return true;
        };
        let i = (index - guard.first) as usize;
        let expected = {
            let listed = guard.listed.lock().expect("list lock");
            (guard.expected)(i, &listed[i].0.path)
        };
        Sig::is_at(expected.as_ref(), target)
    }

    /// The entry is as listed now.
    fn in_place(&self, index: u64) {
        if let Some(guard) = &self.guard {
            let i = (index - guard.first) as usize;
            let (entry, there) = &mut guard.listed.lock().expect("list lock")[i];
            *there = Some(entry.clone());
        }
    }

    /// Like `in_place`, for a file that is at `path` now, or will be moved to
    /// its place.
    fn file_in_place(&self, index: u64, path: &Path) -> Result<()> {
        if let Some(guard) = &self.guard {
            let meta = fs::symlink_metadata(path)?;
            let i = (index - guard.first) as usize;
            let (entry, there) = &mut guard.listed.lock().expect("list lock")[i];
            let name = entry.path.clone();
            *there = Some(entry_from_meta(
                Kind::File,
                name,
                path,
                &meta,
                String::new(),
            ));
        }
        Ok(())
    }

    fn not_in_place(&self, index: u64) {
        if let Some(guard) = &self.guard {
            let i = (index - guard.first) as usize;
            guard.listed.lock().expect("list lock")[i].1 = None;
        }
    }
}

/// A file being written by several segment streams at once.
struct Assembly {
    planned: Planned,
    rel: String,
    /// `None` once finished, or if it could not be created.
    tmp: Option<Arc<Temp>>,
    /// Which segments are complete. Locked while one is written to: the same
    /// segment may arrive again on another connection.
    done: Arc<[Mutex<bool>]>,
    remaining: u64,
    failed: bool,
    meta: Meta,
}

struct PlanItem {
    index: u64,
    path: String,
    target: PathBuf,
    size: u64,
    meta: Meta,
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
    /// What the sender could not read.
    pub failed: Vec<Failed>,
    /// The entries of a round.
    pub listed: Vec<Listed>,
}

pub enum Incoming {
    Stream(quinn::RecvStream),
    /// The first connection of the session is gone.
    Lost(String),
}

/// The data streams of a session, from all its connections.
pub struct DataStreams {
    rx: mpsc::UnboundedReceiver<Incoming>,
    acceptor: tasks::Task<()>,
}

impl DataStreams {
    pub fn new(lanes: &Lanes) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut new_lanes = lanes.watch();
        let acceptor = tasks::spawn(async move {
            let mut accepting = tasks::Set::new();
            let mut primary = true;
            while let Some(conn) = new_lanes.recv().await {
                accepting.spawn(accept_streams(conn, tx.clone(), primary));
                primary = false;
            }
            // Keep accepting until aborted.
            while accepting.join_next().await.is_some() {}
        });
        Self { rx, acceptor }
    }
}

impl Drop for DataStreams {
    fn drop(&mut self) {
        self.acceptor.abort();
    }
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
    features: u64,
    stats: Arc<Stats>,
    events: Events,
    forward: bool,
    round: Option<Round>,
) -> Result<ReceiverOutcome> {
    let (notes_tx, mut notes_rx) = mpsc::unbounded_channel::<Note>();
    // For what the peer knows already.
    let here = events.clone();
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
    let (guard, streams, finish) = match round {
        Some(round) => {
            let guard = Guard {
                first: round.first,
                expected: round.expected,
                listed: Mutex::default(),
            };
            (Some(guard), round.streams, Some(round.finish))
        }
        None => {
            let streams = DataStreams::new(&lanes);
            (None, Arc::new(tokio::sync::Mutex::new(streams)), None)
        }
    };
    let alone = guard.is_none();
    let first_index = guard.as_ref().map_or(0, |g| g.first);
    let shared = Arc::new(Shared {
        opts: opts.clone(),
        features,
        stats: stats.clone(),
        plans: Mutex::new(HashMap::new()),
        assemblies: Mutex::new(HashMap::new()),
        large: Arc::new(Semaphore::new(LARGE_AT_ONCE)),
        events: events.clone(),
        guard,
        removal: OnceLock::new(),
    });
    let _large = CloseOnDrop(shared.large.clone());
    let filter = Filter::new(&opts)?;

    // Control-stream writer, fed by the planner and the main loop.
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<Bytes>(64);
    let writer = tasks::spawn(async move {
        let mut cs = cs;
        while let Some(frame) = ctrl_rx.recv().await {
            wire::write(&mut cs, frame).await?;
        }
        cs.finish()?;
        Result::<()>::Ok(())
    });
    let forwarder = {
        let ctrl_tx = ctrl_tx.clone();
        tasks::spawn(async move {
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

    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<Completion>();
    let receive = {
        let shared = shared.clone();
        async move {
            let mut streams = streams.lock().await;
            while let Some(incoming) = streams.rx.recv().await {
                match incoming {
                    Incoming::Stream(stream) => {
                        tasks::spawn(receive(stream, shared.clone(), done_tx.clone()));
                    }
                    Incoming::Lost(why) => {
                        let _ = done_tx.send(Completion::ConnectionLost(why));
                    }
                }
            }
            std::future::pending().await
        }
    };
    let main = async {
        let mut buf = Vec::new();
        match read_frame(&mut cr, &mut buf).await? {
            Some(T_LIST_BEGIN) => {}
            // The reason follows.
            None => return Err(gone!("the sender closed the session without a file list")),
            Some(_) => bail!("expected file list from sender"),
        }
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

        let removal = Removal::new(&dest_map.root, &opts)?;
        let removal = shared.removal.get_or_init(|| removal);

        // Planners: hash / sign local basis files in parallel, then send WANTs.
        let (plan_tx, plan_rx) = mpsc::channel::<PlanItem>(256);
        let plan_rx = Arc::new(Mutex::new(plan_rx));
        let planners: Vec<_> = (0..PLANNERS)
            .map(|_| {
                let shared = shared.clone();
                let ctrl_tx = ctrl_tx.clone();
                let plan_rx = plan_rx.clone();
                tasks::spawn_blocking(move || planner(&plan_rx, &shared, &ctrl_tx))
            })
            .collect();

        let mut keep = HashSet::<String>::new();
        let mut dirs = Vec::<(PathBuf, Meta)>::new();
        let mut safe_dirs = HashSet::<PathBuf>::new();
        let mut index = first_index;
        let list_incomplete = loop {
            let Some(ty) = read_frame(&mut cr, &mut buf).await? else {
                return Err(gone!(
                    "sender closed the control stream before the end of the list"
                ));
            };
            match ty {
                T_ENTRIES => {
                    let mut d = Dec::new(&buf);
                    let n = d.var()?;
                    for _ in 0..n {
                        let entry = Entry::decode(&mut d, features)?;
                        let i = index;
                        index += 1;
                        if entry.kind == Kind::Ignored {
                            keep.insert(entry.path);
                            continue;
                        }
                        if let Some(guard) = &shared.guard {
                            let mut listed = guard.listed.lock().expect("list lock");
                            listed.push((entry.clone(), None));
                        }
                        let target = match dest_map.target(&entry.path) {
                            Ok(target) => target,
                            Err(e) if !alone => {
                                events.warn(e.to_string());
                                continue;
                            }
                            Err(e) => return Err(e),
                        };
                        if opts.delete {
                            keep.insert(entry.path.clone());
                        }
                        if dest_map.single.is_none() && !opts.dry_run {
                            let root = &dest_map.root;
                            match ensure_no_symlink_parents(root, &target, &mut safe_dirs) {
                                Err(e) if !alone => {
                                    events.warn(e.to_string());
                                    continue;
                                }
                                result => result?,
                            }
                        }
                        if entry.kind != Kind::Dir && !shared.may_replace(i, &target) {
                            events.warn(format!(
                                "{}: its place was taken, or changed {MEANTIME}",
                                entry.path
                            ));
                            continue;
                        }
                        match entry.kind {
                            Kind::Dir => {
                                Stats::add(&stats.dirs, 1);
                                if !opts.dry_run {
                                    match make_dir(&target, opts.delete, removal) {
                                        Err(e) if !alone => {
                                            events.warn(e.to_string());
                                            continue;
                                        }
                                        result => result?,
                                    }
                                    shared.in_place(i);
                                    dirs.push((target, entry.meta));
                                }
                            }
                            Kind::Symlink => {
                                if !opts.dry_run {
                                    if let Err(e) = make_symlink(&target, &entry.link, removal) {
                                        stats.fail(&events, &entry.path, &e);
                                    } else {
                                        shared.in_place(i);
                                    }
                                }
                            }
                            Kind::Ignored => {}
                            Kind::File => {
                                Stats::add(&stats.files, 1);
                                Stats::add(&stats.bytes, entry.size);
                                let item = plan_file(i, &entry, target, &shared);
                                let item = item.unwrap_or_else(|e| {
                                    stats.fail(&events, &entry.path, &e);
                                    None
                                });
                                if let Some(item) = item {
                                    if opts.dry_run {
                                        Stats::add(&stats.files_transferred, 1);
                                        events.emit(Event::File(&entry.path));
                                        continue;
                                    }
                                    Stats::add(&stats.files_planned, 1);
                                    Stats::add(&stats.bytes_planned, entry.size);
                                    plan_tx
                                        .send(item)
                                        .await
                                        .map_err(|_| gone!("planner stopped"))?;
                                }
                            }
                        }
                    }
                }
                T_WARN => here.warn(Dec::new(&buf).str()?),
                T_LIST_END => break Dec::new(&buf).u8()? != 0,
                T_ERROR => return Err(error_from(&buf)),
                other => bail!("unexpected frame {other} from sender"),
            }
        };
        stats.list_done.store(true, Relaxed);
        drop(plan_tx);
        let mut expected = 0;
        for planner in planners {
            expected += planner.await??;
        }
        let mut note = Frame::new(T_NOTE);
        note.u8(NOTE_PLANNED);
        // If that fails, it is noticed below.
        let _ = ctrl_tx.send(note.finish()).await;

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
                        .map_err(|_| gone!("control stream closed"))?;
                }
                Some(Completion::ConnectionLost(e)) => {
                    return Err(gone!("connection lost: {e}"));
                }
                None => return Err(gone!("transfer tasks stopped unexpectedly")),
            }
        }
        if !opts.dry_run {
            // Directory times last: creating files inside touches them.
            for (dir, meta) in dirs.iter().rev() {
                let _ = meta.apply(dir, None, opts.preserve_perms);
            }
        }
        if opts.delete && dest_map.single.is_none() {
            if list_incomplete {
                // What could not be read at the source is not gone from it.
                events.warn("the source could not be read completely, nothing was deleted");
            } else {
                let dry_run = opts.dry_run;
                delete_extraneous(removal, &keep, &filter, dry_run, &stats, &events);
            }
        }
        Result::<()>::Ok(())
    };
    first(main, receive).await?;
    let (flush_tx, flushed) = oneshot::channel();
    if notes_tx.send(Note::Flush(flush_tx)).is_ok() {
        let _ = flushed.await;
    }
    let _ = forwarder.await;

    let mut done = Frame::new(T_DONE);
    stats.totals().encode(&mut done);
    if alone && features & F_DETAILS != 0 {
        encode_failed(&stats.all_failed(), &mut done);
    }
    let mut listed = Vec::new();
    if let Some(guard) = &shared.guard {
        listed = std::mem::take(&mut *guard.listed.lock().expect("list lock"));
    }
    if let Some(finish) = finish {
        (listed, done) = tasks::spawn_blocking(move || {
            finish(&listed, &mut done);
            (listed, done)
        })
        .await?;
    }
    ctrl_tx
        .send(done.finish())
        .await
        .map_err(|_| gone!("control stream closed"))?;
    drop(ctrl_tx);
    writer.await??;

    let mut buf = Vec::new();
    let (sender, failed) = loop {
        let Some(ty) = read_frame(&mut cr, &mut buf).await? else {
            return Err(gone!("sender closed the session without a summary"));
        };
        match ty {
            T_BYE => {
                let mut d = Dec::new(&buf);
                let mut totals = Totals::decode(&mut d)?;
                if !d.is_empty() {
                    totals.files_ignored = d.var()?;
                }
                break (totals, decode_failed(&mut d)?);
            }
            T_WARN => here.warn(Dec::new(&buf).str()?),
            T_ERROR => return Err(error_from(&buf)),
            other => bail!("unexpected frame {other} from sender"),
        }
    };
    if alone {
        lanes.close_all(b"done");
    }
    Ok(ReceiverOutcome {
        sender,
        failed,
        listed,
    })
}

async fn accept_streams(
    conn: quinn::Connection,
    tx: mpsc::UnboundedSender<Incoming>,
    primary: bool,
) {
    loop {
        match conn.accept_uni().await {
            Ok(stream) => {
                let _ = tx.send(Incoming::Stream(stream));
            }
            Err(e) => {
                // Losing an extra lane only fails the streams it carried.
                if primary {
                    let _ = tx.send(Incoming::Lost(crate::relay::describe(&conn, &e)));
                }
                return;
            }
        }
    }
}

async fn receive(
    stream: quinn::RecvStream,
    shared: Arc<Shared>,
    done_tx: mpsc::UnboundedSender<Completion>,
) {
    let mut rel = String::new();
    let completion = match receive_file(stream, &shared, &mut rel).await {
        Ok(c) => c,
        Err(e) => {
            let text = e.to_string();
            shared.stats.fail_as(&shared.events, &rel, &e, &text);
            Completion::Failed
        }
    };
    let _ = done_tx.send(completion);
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
        Some(local) if local.is_file() => {
            let same = local.len() == entry.size
                && local
                    .modified()
                    .map(|t| (meta::system_time_ns(t) - entry.meta.mtime).abs() < 1_000)
                    .unwrap_or(false);
            if same && !opts.checksum {
                if !opts.dry_run {
                    entry.meta.correct(&target, &local, opts.preserve_perms);
                }
                Stats::add(&shared.stats.files_unchanged, 1);
                // If it is gone by now, that is noticed as any other change.
                let _ = shared.file_in_place(index, &target);
                return Ok(None);
            }
            check = opts.checksum && local.len() == entry.size;
            basis =
                !opts.whole_file && entry.size >= DELTA_MIN_SIZE && local.len() >= DELTA_MIN_SIZE;
        }
        Some(local) => {
            let removal = shared.removal();
            if opts.dry_run {
                if local.is_dir() && opts.delete {
                    removal.allow(removal.files_in(&target, true))?;
                }
                return Ok(Some(dummy(index, entry, target)));
            }
            if local.is_dir() {
                if !opts.delete {
                    let e = err!("a directory is in the way");
                    return Err(e.of(ErrorKind::Conflict).hint("--delete allows it"));
                }
                removal.clear(&target, true)?;
            } else {
                removal.remove_file(&target)?;
            }
        }
    }
    Ok(Some(PlanItem {
        index,
        path: entry.path.clone(),
        target,
        size: entry.size,
        meta: entry.meta,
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
        meta: entry.meta,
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
        if let Some((tmp, have)) = rest_of(&item, shared) {
            let done = (0..).zip(&have).filter(|(_, have)| **have);
            let bytes = done
                .map(|(i, _)| partial::segment(item.size, SEGMENT, i).1)
                .sum();
            Stats::add(&shared.stats.matched_bytes, bytes);
            if bytes == item.size {
                // It was interrupted at the very end.
                install(tmp, &item.target, item.meta, shared, item.index)?;
                shared.events.emit(Event::File(&item.path));
                continue;
            }
            let mut f = want(WANT_REST, None);
            f.bytes(&partial::to_bits(&have));
            shared.plans.lock().expect("plans lock").insert(
                item.index,
                Planned {
                    target: item.target,
                    size: item.size,
                    basis: None,
                    rest: Some((tmp, have)),
                },
            );
            ctrl_tx
                .blocking_send(f.finish())
                .map_err(|_| gone!("control stream closed"))?;
            sent += 1;
            continue;
        }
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
                rest: None,
            },
        );
        ctrl_tx
            .blocking_send(f.finish())
            .map_err(|_| gone!("control stream closed"))?;
        sent += 1;
    }
    Ok(sent)
}

/// Tells versions of a source file apart.
fn identity(size: u64, mtime: i64) -> [u8; 32] {
    *blake3::hash(format!("dsync {size} {mtime}").as_bytes()).as_bytes()
}

/// Finds what an earlier attempt left of a large file.
fn rest_of(item: &PlanItem, shared: &Shared) -> Option<(Temp, Vec<bool>)> {
    // With `checksum`, size and modification time are not enough to tell that
    // it still is the same version.
    let possible =
        shared.features & F_RESUME != 0 && !shared.opts.checksum && item.size > 2 * SEGMENT;
    if !possible {
        return None;
    }
    if !shared.opts.resume {
        Temp::forget(&item.target);
        return None;
    }
    Temp::resume(
        &item.target,
        item.size,
        SEGMENT,
        &identity(item.size, item.meta.mtime),
        partial::plain_hash,
    )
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
            .map_err(|_| gone!("control stream closed"))
    };
    let permit = tokio::runtime::Handle::current()
        .block_on(shared.large.clone().acquire_owned())
        .map_err(|_| gone!("session ended"))?;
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
            rest: None,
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
    Frame(u8, Buffer),
}

/// Tells in `name` which file it is.
async fn receive_file(
    mut stream: quinn::RecvStream,
    shared: &Arc<Shared>,
    name: &mut String,
) -> Result<Completion> {
    let mut buf = Vec::new();
    match read_frame(&mut stream, &mut buf).await? {
        Some(T_FILE) => {}
        Some(T_MOVED) => return Ok(Completion::Partial),
        _ => bail!("data stream without a file header"),
    }
    let mut d = Dec::new(&buf);
    let index = d.var()?;
    if shared.guard.as_ref().is_some_and(|g| index < g.first) {
        // A copy of something that has already arrived in an earlier round.
        let _ = stream.stop(MOVED.into());
        return Ok(Completion::Partial);
    }
    let rel = d.str()?.to_string();
    name.clone_from(&rel);
    let mode = d.u8()?;
    let size = d.var()?;
    let mtime = d.i64()?;
    let btime = d.i64()?;
    let mode_bits = d.var()? as u32;
    let offset = d.var()?;
    let len = d.var()?;
    let count = d.var()?;
    // Version 0.2 does not send them.
    let attributes = if d.is_empty() {
        None
    } else {
        Meta::decode_attributes(&mut d)?
    };
    let meta = Meta {
        mtime,
        btime,
        mode: mode_bits,
        attributes,
    };
    if count > 1 {
        let seg = Segment {
            index,
            rel,
            mode,
            size,
            offset,
            len,
            count,
            meta,
        };
        return receive_segment(stream, seg, shared).await;
    }
    let mut planned = shared
        .plans
        .lock()
        .expect("plans lock")
        .remove(&index)
        .ok_or_else(|| err!("sender sent an unrequested file: {rel}"))?;

    // Of a small file, everything is there before a thread writes it.
    let mut first = Vec::new();
    let mut complete = false;
    while size <= SMALL && first.len() < SMALL_FRAMES && !complete {
        let Some((ty, frame)) = read_block(&mut stream).await.map_err(|e| e.context(&rel))? else {
            break;
        };
        complete = ty == T_END || ty == T_FAIL;
        first.push(Msg::Frame(ty, frame));
    }
    let (tx, rx) = mpsc::channel::<Msg>(first.len().max(1));
    for msg in first {
        let _ = tx.try_send(msg);
    }
    let writer = {
        let shared = shared.clone();
        tasks::spawn_blocking(move || {
            write_file(rx, &mut planned, mode, meta, &shared, index).map(|c| (c, planned))
        })
    };
    while !complete {
        match read_block(&mut stream).await {
            Ok(Some((ty, frame))) => {
                complete = ty == T_END || ty == T_FAIL;
                if tx.send(Msg::Frame(ty, frame)).await.is_err() {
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
    meta: Meta,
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
    let mut planned = plans
        .remove(&seg.index)
        .ok_or_else(|| err!("sender sent an unrequested file: {}", seg.rel))?;
    let valid = seg.mode == MODE_FULL
        && seg.size == planned.size
        && seg.count == seg.size.div_ceil(SEGMENT)
        && seg.count <= 1 << 20;
    let mut create = || {
        if !valid {
            bail!("unexpected segments");
        }
        match planned.rest.take() {
            Some(rest) => Ok(rest),
            None => {
                let (target, size) = (&planned.target, seg.size);
                let id = identity(size, seg.meta.mtime);
                let tmp = match shared.opts.resume {
                    true => Temp::resumable(target, size, SEGMENT, &id)?,
                    false => Temp::sized(target, size)?,
                };
                Ok((tmp, vec![false; seg.count as usize]))
            }
        }
    };
    let (tmp, have) = match create() {
        Ok((tmp, have)) => (Some(Arc::new(tmp)), have),
        Err(e) => {
            shared.stats.fail(&shared.events, &seg.rel, &e);
            (
                None,
                vec![false; if valid { seg.count as usize } else { 0 }],
            )
        }
    };
    let remaining = match valid {
        true => have.iter().filter(|have| !**have).count() as u64,
        false => seg.count,
    };
    let a = Arc::new(Mutex::new(Assembly {
        planned,
        rel: seg.rel.clone(),
        failed: tmp.is_none(),
        tmp,
        done: have.into_iter().map(Mutex::new).collect(),
        remaining,
        meta: seg.meta,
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
    let segment = (seg.offset / SEGMENT) as usize;
    let in_range = seg.len > 0
        && seg.offset % SEGMENT == 0
        && seg
            .offset
            .checked_add(seg.len)
            .is_some_and(|end| end <= seg.size);
    let file = {
        let a = asm.lock().expect("assembly lock");
        if a.failed || !in_range {
            Err(err!("skipped"))
        } else if a.meta.mtime != seg.meta.mtime {
            Err(err!("changed {MEANTIME}"))
        } else {
            a.tmp.clone().ok_or_else(|| err!("skipped"))
        }
    };
    let result = match file {
        Err(e) => Err(e),
        Ok(_) if *done[segment].lock().expect("segment lock") => {
            let _ = stream.stop(MOVED.into());
            return Ok(Completion::Partial);
        }
        Ok(file) => {
            let (tx, rx) = mpsc::channel::<Msg>(1);
            let writer = {
                let shared = shared.clone();
                let (offset, len) = (seg.offset, seg.len);
                tasks::spawn_blocking(move || {
                    write_segment(rx, &file, offset, len, &done[segment], &shared.stats)
                })
            };
            let mut result = Ok(true);
            loop {
                match read_block(&mut stream).await {
                    Ok(Some((ty, frame))) => {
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
                shared.stats.fail(&shared.events, &a.rel, e);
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
    tasks::spawn_blocking(move || {
        let mut a = asm.lock().expect("assembly lock");
        let tmp = a.tmp.take();
        if a.failed {
            return Completion::Failed;
        }
        let tmp = tmp.and_then(Arc::into_inner).expect("only used by writers");
        match install(tmp, &a.planned.target, a.meta, &shared, seg.index) {
            Ok(()) => {
                shared.events.emit(Event::File(&a.rel));
                Completion::Done
            }
            Err(e) => {
                shared.stats.fail(&shared.events, &a.rel, &e);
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
    tmp: &Temp,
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
                tmp.write(data, offset + pos)?;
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
                    return Err(err!("content hash mismatch after transfer").of(ErrorKind::Corrupt));
                }
                tmp.complete(offset / SEGMENT, &expected);
                *done = true;
                return Ok(true);
            }
            T_FAIL => return Err(why_failed(&payload)),
            other => bail!("unexpected frame {other} in file data"),
        }
    }
    bail!("data stream ended before the end of the segment")
}

/// Turns DATA / DATA_Z payloads into raw bytes.
#[derive(Default)]
struct Inflater {
    zstd: Decompressor,
    out: Buffer,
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
        self.out.resize(raw_len);
        let compressed = d.rest();
        let n = self.zstd.decompress(compressed, &mut self.out)?;
        if n != raw_len {
            bail!("corrupt compressed block");
        }
        Ok((&self.out, compressed.len()))
    }
}

fn write_file(
    mut rx: mpsc::Receiver<Msg>,
    planned: &mut Planned,
    mode: u8,
    meta: Meta,
    shared: &Shared,
    index: u64,
) -> Result<Completion> {
    let stats = &shared.stats;
    if mode == MODE_UNCHANGED {
        if let Some(Msg::Frame(ty, payload)) = rx.blocking_recv() {
            match ty {
                T_END => {
                    let _ = meta.apply(&planned.target, None, shared.opts.preserve_perms);
                    Stats::add(&stats.files_unchanged, 1);
                    Stats::add(&stats.matched_bytes, planned.size);
                    shared.file_in_place(index, &planned.target)?;
                    return Ok(Completion::Done);
                }
                T_FAIL => return Err(why_failed(&payload)),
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
        return Err(err!("content hash mismatch after transfer").of(ErrorKind::Corrupt));
    }
    install(tmp, &planned.target, meta, shared, index)?;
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
                tmp.write(data, pos)?;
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
            T_FAIL => return Err(why_failed(&payload)),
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
        let mut buf = Buffer::default();
        let mut hashes = Vec::with_capacity(chunks.len());
        let mut rest = chunks;
        while !rest.is_empty() {
            // Many small ones at once.
            let fit = rest.partition_point(|c| c.end - from <= chunk::READ as u64);
            let (now, later) = rest.split_at(fit.max(1));
            let len = now[now.len() - 1].end - from;
            buf.resize(len as usize);
            read_at(old, &mut buf, from)?;
            write_at(new, &buf, pos)?;
            let mut start = from;
            for chunk in now {
                let part = &buf[(start - from) as usize..(chunk.end - from) as usize];
                hashes.push(*blake3::hash(part).as_bytes());
                start = chunk.end;
            }
            from += len;
            pos += len;
            rest = later;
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
                let scope = tasks::current();
                s.spawn(move || tasks::within(scope, || copy(part, at, to)))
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
fn install(tmp: Temp, target: &Path, meta: Meta, shared: &Shared, index: u64) -> Result<()> {
    if shared.opts.fsync {
        tmp.file().sync_all()?;
    }
    meta.apply(tmp.path(), Some(tmp.file()), shared.opts.preserve_perms)?;
    if !shared.may_replace(index, target) {
        bail!("replaced or changed {MEANTIME}");
    }
    shared.file_in_place(index, tmp.path())?;
    if let Err(e) = shared.removal().install(tmp, target) {
        shared.not_in_place(index);
        return Err(e);
    }
    Stats::add(&shared.stats.files_transferred, 1);
    Ok(())
}

/// Deletes a file, on Windows also a read-only one.
pub fn remove_file(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(_) if meta::unprotect(path) => fs::remove_file(path),
        result => result,
    }
}

pub fn make_dir(target: &Path, delete: bool, removal: &Removal) -> Result<()> {
    match fs::symlink_metadata(target) {
        Ok(m) if m.is_dir() => Ok(()),
        Ok(_) => {
            if !delete {
                let e = err!("cannot replace file {} with a directory", target.display());
                return Err(e.of(ErrorKind::Conflict).hint("--delete allows it"));
            }
            removal.clear(target, false)?;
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
fn make_symlink(target: &Path, link: &str, removal: &Removal) -> Result<()> {
    if let Ok(meta) = fs::symlink_metadata(target) {
        if meta.file_type().is_symlink() {
            if fs::read_link(target).ok().as_deref() == Some(Path::new(link)) {
                return Ok(());
            }
            removal.remove_file(target)?;
        } else if meta.is_dir() {
            bail!("a directory is in the way of symlink {}", target.display());
        } else {
            removal.remove_file(target)?;
        }
    }
    std::os::unix::fs::symlink(link, target)?;
    Ok(())
}

#[cfg(not(unix))]
fn make_symlink(target: &Path, _link: &str, _removal: &Removal) -> Result<()> {
    bail!(
        "symlinks are not supported on this platform, skipped {}",
        target.display()
    )
}

/// Refuses to write through a symlinked directory inside the destination,
/// which a hostile or confused peer could otherwise use to escape it.
pub fn ensure_no_symlink_parents(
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

/// Whether the time of a file at the destination is one that is copied. When it
/// was created there does not matter.
fn is_time_right(item: &fs::DirEntry, filter: &Filter) -> bool {
    if !filter.has_times() {
        return true;
    }
    let modified = item.metadata().and_then(|m| m.modified());
    modified.is_ok_and(|time| filter.wants_time(meta::system_time_ns(time)))
}

/// Whether there is something in a directory that must not be deleted.
fn has_ignored(dir: &Path, rel: &str, filter: &Filter) -> bool {
    let Ok(read) = fs::read_dir(dir) else {
        return true;
    };
    read.flatten().any(|item| {
        let rel = format!("{rel}/{}", item.file_name().to_string_lossy());
        let is_dir = item.file_type().is_ok_and(|t| t.is_dir());
        filter.excludes(&rel, is_dir)
            || match is_dir {
                true => has_ignored(&item.path(), &rel, filter),
                false => !is_time_right(&item, filter),
            }
    })
}

/// Deletes what is not in the source, unless that is more than allowed.
pub fn delete_extraneous(
    removal: &Removal,
    keep: &HashSet<String>,
    filter: &Filter,
    dry_run: bool,
    stats: &Stats,
    events: &Events,
) {
    let mut extra = Vec::new();
    let mut stack = vec![(removal.root().to_path_buf(), String::new())];
    while let Some((dir, prefix)) = stack.pop() {
        if tasks::check().is_err() {
            return;
        }
        let Ok(read) = fs::read_dir(&dir) else {
            continue;
        };
        for item in read.flatten() {
            let name = item.file_name().to_string_lossy().into_owned();
            let below = |name: &str| match prefix.as_str() {
                "" => name.to_string(),
                _ => format!("{prefix}/{name}"),
            };
            let rel = below(&name);
            let Ok(ft) = item.file_type() else { continue };
            let is_dir = ft.is_dir() && !ft.is_symlink();
            if filter.excludes(&rel, is_dir) {
                continue;
            }
            // What is left of an interrupted transfer that will be continued.
            let unfinished = partial::unfinished(&name).is_some_and(|of| keep.contains(&below(of)));
            if keep.contains(&rel) || unfinished {
                if is_dir {
                    stack.push((item.path(), rel));
                }
                continue;
            }
            if !filter.is_empty() {
                // A directory has to stay if something in it does.
                if is_dir && has_ignored(&item.path(), &rel, filter) {
                    stack.push((item.path(), rel));
                    continue;
                }
                if !is_dir && !is_time_right(&item, filter) {
                    continue;
                }
            }
            if is_dir && removal.is_around_backup(&item.path()) {
                stack.push((item.path(), rel));
                continue;
            }
            extra.push((item.path(), rel, is_dir));
        }
    }
    let files = extra
        .iter()
        .map(|(path, _, is_dir)| removal.files_in(path, *is_dir));
    if let Err(e) = removal.allow(files.sum()) {
        return removal::skip(&e, stats, events);
    }
    for (path, rel, is_dir) in extra {
        if tasks::check().is_err() {
            return;
        }
        let result = match is_dir {
            _ if dry_run => Ok(()),
            true => removal.remove_dir(&path),
            false => removal.remove_file(&path),
        };
        match result {
            Ok(()) => {
                Stats::add(&stats.files_deleted, 1);
                events.emit(Event::Deleted(&rel));
            }
            Err(e) => {
                stats.fail_as(events, &rel, &e, &format!("cannot delete {rel}: {e}"));
            }
        }
    }
}
