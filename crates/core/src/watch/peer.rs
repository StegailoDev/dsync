//! The server's part of a session that watches, and what both sides do alike.
//!
//! On its control stream, the server sends `CHANGES`: first all there is in its
//! directory, then whatever changes. The client decides what to do, and asks for
//! it on streams of their own, each of which starts with `ROUND`:
//! * `PUSH` and `PULL` continue like the control stream of a copy, with some of
//!   the entries. At the end of a `PUSH`, the server says which entries are in
//!   place and what they look like there.
//! * `APPLY` moves and deletes, and `HASH` returns hashes of files.
//!
//! Every request says what is expected in place of what it changes, and nothing
//! else is touched.

use super::index::{Changes, Index, Sig, Watch, parent};
use super::state::{decode_sig, encode_sig};
use crate::error::Result;
use crate::event::Events;
use crate::lanes::Lanes;
use crate::proto::*;
use crate::receiver::{DataStreams, Listed, Round, ensure_no_symlink_parents, run_receiver};
use crate::removal::Removal;
use crate::scan::{SourceTree, join_safe};
use crate::sender::{Source, hash_reader, run_sender};
use crate::stats::Stats;
use crate::tasks;
use crate::wire::{self, Dec, Frame, read_frame};
use crate::{bail, err};
use std::collections::HashSet;
use std::fs::{self, File};
use std::path::{MAIN_SEPARATOR, Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

pub const PUSH: u8 = 0;
pub const PULL: u8 = 1;
pub const APPLY: u8 = 2;
pub const HASH: u8 = 3;

const FRAME_BYTES: usize = 256 * 1024;
/// Files read at the same time to compare them.
const READERS: usize = 4;

pub type Hash = [u8; 32];

fn encode_expected(sig: Option<&Sig>, f: &mut Frame) {
    f.u8(u8::from(sig.is_some()));
    if let Some(sig) = sig {
        encode_sig(sig, f);
    }
}

fn decode_expected(d: &mut Dec<'_>) -> Result<Option<Sig>> {
    Ok(match d.u8()? {
        0 => None,
        _ => Some(decode_sig(d)?),
    })
}

/// Parts of `CHANGES`: number, whether it is the last part, paths that are gone,
/// and entries.
async fn send_changes(cs: &mut quinn::SendStream, c: Changes, features: u64) -> Result<()> {
    let (mut removed, mut changed) = (c.removed.iter().peekable(), c.changed.iter().peekable());
    loop {
        let mut gone = Frame::new(0);
        let mut count = [0; 2];
        while let Some(path) = removed.next_if(|_| gone.len() < FRAME_BYTES) {
            gone.str(path);
            count[0] += 1;
        }
        let mut entries = Frame::new(0);
        while let Some(e) = changed.next_if(|_| gone.len() + entries.len() < FRAME_BYTES) {
            e.encode(&mut entries, features);
            count[1] += 1;
        }
        let last = removed.peek().is_none() && changed.peek().is_none();
        let mut f = Frame::with_capacity(T_CHANGES, gone.len() + entries.len() + 32);
        f.var(c.seq).u8(u8::from(last));
        f.var(count[0]).raw(&gone.finish()[5..]);
        f.var(count[1]).raw(&entries.finish()[5..]);
        wire::write(cs, f.finish()).await?;
        if last {
            return Ok(());
        }
    }
}

/// Adds a part to the changes, and returns whether it was the last one.
pub fn receive_changes(payload: &[u8], features: u64, to: &mut Changes) -> Result<bool> {
    let mut d = Dec::new(payload);
    to.seq = d.var()?;
    let last = d.u8()? != 0;
    for _ in 0..d.var()? {
        to.removed.push(d.str()?.to_string());
    }
    for _ in 0..d.var()? {
        to.changed.push(Entry::decode(&mut d, features)?);
    }
    Ok(last)
}

/// A file that only has another name now.
#[derive(Clone)]
pub struct Move {
    pub from: String,
    pub to: String,
    pub expected: Sig,
    pub hash: Hash,
}

#[derive(Default)]
pub struct Work {
    pub moves: Vec<Move>,
    /// What is in a directory comes before it.
    pub deletes: Vec<(String, Sig)>,
}

impl Work {
    fn paths(&self) -> impl Iterator<Item = &String> {
        let moves = self.moves.iter().flat_map(|m| [&m.from, &m.to]);
        moves.chain(self.deletes.iter().map(|(path, _)| path))
    }
}

/// What came of some [`Work`].
#[derive(Default)]
pub struct Done {
    /// Every change up to this one has to be known before the next decision.
    pub seq: u64,
    /// What the moved files look like, if they could be moved.
    pub moved: Vec<Option<Sig>>,
    pub deleted: Vec<bool>,
}

pub fn encode_work(w: &Work) -> Frame {
    let mut f = Frame::new(T_ROUND);
    f.u8(APPLY).var(w.moves.len() as u64);
    for m in &w.moves {
        f.str(&m.from).str(&m.to).raw(&m.hash);
        encode_sig(&m.expected, &mut f);
    }
    f.var(w.deletes.len() as u64);
    for (path, sig) in &w.deletes {
        f.str(path);
        encode_sig(sig, &mut f);
    }
    f
}

fn decode_work(d: &mut Dec<'_>) -> Result<Work> {
    let mut work = Work::default();
    for _ in 0..d.var()? {
        work.moves.push(Move {
            from: d.str()?.to_string(),
            to: d.str()?.to_string(),
            hash: d.hash32()?,
            expected: decode_sig(d)?,
        });
    }
    for _ in 0..d.var()? {
        work.deletes.push((d.str()?.to_string(), decode_sig(d)?));
    }
    Ok(work)
}

fn encode_done(done: &Done) -> Frame {
    let mut f = Frame::new(T_DONE);
    f.var(done.seq).var(done.moved.len() as u64);
    for sig in &done.moved {
        encode_expected(sig.as_ref(), &mut f);
    }
    f.var(done.deleted.len() as u64);
    for ok in &done.deleted {
        f.u8(u8::from(*ok));
    }
    f
}

pub fn decode_done(payload: &[u8]) -> Result<Done> {
    let mut d = Dec::new(payload);
    let mut done = Done {
        seq: d.var()?,
        ..Done::default()
    };
    for _ in 0..d.var()? {
        done.moved.push(decode_expected(&mut d)?);
    }
    for _ in 0..d.var()? {
        done.deleted.push(d.u8()? != 0);
    }
    Ok(done)
}

/// Moves and deletes. What cannot be done is left as it is.
pub fn apply(index: &Index, work: &Work, removal: &Removal, events: &Events) -> Done {
    let mut done = Done::default();
    let mut safe = HashSet::new();
    let mut place = |path: &str| -> Result<PathBuf> {
        let abs = join_safe(&index.root, path)?;
        ensure_no_symlink_parents(&index.root, &abs, &mut safe)?;
        Ok(abs)
    };
    let mut moved = Vec::new();
    for m in &work.moves {
        let mut try_to = || -> Result<()> {
            let (from, to) = (place(&m.from)?, place(&m.to)?);
            let same = Sig::is_at(Some(&m.expected), &from)
                && Sig::is_at(None, &to)
                && hash_reader(&mut File::open(&from)?)? == m.hash;
            if !same {
                bail!("changed in the meantime");
            }
            if let Some(dir) = to.parent() {
                fs::create_dir_all(dir)?;
            }
            Ok(fs::rename(&from, &to)?)
        };
        // If not, the file is copied.
        moved.push(try_to().is_ok());
    }
    for (path, expected) in &work.deletes {
        let mut try_to = || -> Result<bool> {
            let abs = place(path)?;
            if !Sig::is_at(Some(expected), &abs) {
                return Ok(false);
            }
            match expected.kind {
                Kind::Dir => fs::remove_dir(&abs)?,
                _ => removal.remove_file(&abs)?,
            }
            Ok(true)
        };
        done.deleted.push(try_to().unwrap_or_else(|e| {
            events.warn(format!("cannot delete {path}: {e}"));
            false
        }));
    }
    // New directories, too.
    let parents = work.moves.iter().filter_map(|m| parent(&m.to));
    let parents: Vec<String> = parents.map(str::to_string).collect();
    done.seq = index.refresh(parents.iter().chain(work.paths()));
    done.moved = work
        .moves
        .iter()
        .zip(moved)
        .map(|(m, moved)| moved.then(|| m.expected.clone()))
        .collect();
    done
}

pub fn encode_paths<'a>(f: &mut Frame, paths: impl ExactSizeIterator<Item = &'a String>) {
    f.var(paths.len() as u64);
    for path in paths {
        f.str(path);
    }
}

fn decode_paths(d: &mut Dec<'_>) -> Result<Vec<String>> {
    let count = d.var()?;
    (0..count).map(|_| Ok(d.str()?.to_string())).collect()
}

pub fn encode_hashes(hashes: &[Option<Hash>]) -> Frame {
    let mut f = Frame::with_capacity(T_DONE, hashes.len() * 33);
    for hash in hashes {
        f.u8(u8::from(hash.is_some()));
        f.raw(&hash.unwrap_or_default());
    }
    f
}

pub fn decode_hashes(payload: &[u8]) -> Result<Vec<Option<Hash>>> {
    let mut d = Dec::new(payload);
    let mut hashes = Vec::new();
    while !d.is_empty() {
        let there = d.u8()? != 0;
        hashes.push(there.then_some(d.hash32()?));
    }
    Ok(hashes)
}

/// Hashes files, `None` for those that cannot be read.
pub fn hash_files(root: &Path, paths: &[String]) -> Vec<Option<Hash>> {
    let hash = |path: &String| -> Result<Hash> {
        let abs = join_safe(root, path)?;
        if !fs::symlink_metadata(&abs)?.is_file() {
            bail!("not a file");
        }
        ensure_no_symlink_parents(root, &abs, &mut HashSet::new())?;
        hash_reader(&mut File::open(&abs)?)
    };
    let next = AtomicUsize::new(0);
    let hashes = Mutex::new(vec![None; paths.len()]);
    let work = || {
        while let Some((i, path)) = {
            let i = next.fetch_add(1, Relaxed);
            paths.get(i).map(|path| (i, path))
        } {
            let hash = hash(path).ok();
            hashes.lock().expect("hashes lock")[i] = hash;
        }
    };
    std::thread::scope(|s| {
        for _ in 0..READERS.min(paths.len()) {
            let scope = tasks::current();
            s.spawn(|| tasks::within(scope, work));
        }
    });
    hashes.into_inner().expect("hashes lock")
}

/// The entries of a round and which of them are in place, on the receiving side.
/// Returns the number of the last change, and what is in place now.
pub fn received(index: &Index, listed: &[Listed]) -> (u64, Vec<Option<Sig>>) {
    let seq = index.refresh(listed.iter().map(|(e, _)| &e.path));
    let sigs = listed
        .iter()
        .map(|(_, there)| match there {
            Some(there) if there.kind == Kind::File => Some(index.sig(there)),
            Some(there) => index.sig_at(&there.path),
            None => None,
        })
        .collect();
    (seq, sigs)
}

/// Reads what the server added to `DONE` at the end of a `PUSH`.
pub fn decode_received(payload: &[u8]) -> Result<(u64, Vec<Option<Sig>>)> {
    let mut d = Dec::new(payload);
    let seq = d.var()?;
    let mut sigs = Vec::new();
    while !d.is_empty() {
        sigs.push(decode_expected(&mut d)?);
    }
    Ok((seq, sigs))
}

pub fn encode_push(first: u64, expected: &[Option<Sig>]) -> Frame {
    let mut f = Frame::with_capacity(T_ROUND, expected.len() * 16 + 16);
    f.u8(PUSH).var(first).var(expected.len() as u64);
    for sig in expected {
        encode_expected(sig.as_ref(), &mut f);
    }
    f
}

pub fn encode_pull(first: u64, paths: &[String]) -> Frame {
    let mut f = Frame::new(T_ROUND);
    f.u8(PULL).var(first);
    encode_paths(&mut f, paths.iter());
    f
}

pub fn tree(index: &Index, entries: Vec<Entry>) -> SourceTree {
    SourceTree {
        base: index.root.clone(),
        entries,
        single_file: false,
        top: None,
        warnings: Vec::new(),
        failed: Vec::new(),
        ignored: 0,
    }
}

/// The same directory, as a place to copy into.
pub fn into(root: &Path) -> Result<String> {
    let path = root.to_str();
    let path = path.ok_or_else(|| err!("{} is not valid UTF-8", root.display()))?;
    Ok(format!(
        "{}{MAIN_SEPARATOR}",
        path.trim_end_matches(['/', MAIN_SEPARATOR])
    ))
}

struct Server {
    lanes: Arc<Lanes>,
    index: Arc<Index>,
    streams: Arc<tokio::sync::Mutex<DataStreams>>,
    opts: Arc<Options>,
    features: u64,
    /// Whether the client may change something here.
    writes: bool,
    removal: Arc<Removal>,
    /// The limits for all rounds together.
    stats: Stats,
    events: Events,
}

/// Runs until the client leaves.
#[allow(clippy::too_many_arguments)]
pub async fn serve(
    conn: quinn::Connection,
    lanes: Arc<Lanes>,
    mut cs: quinn::SendStream,
    root: String,
    mut options: Options,
    features: u64,
    watch: u64,
    events: Events,
) -> Result<()> {
    // The client asks for every single deletion.
    options.delete = false;
    options.max_delete = None;
    let root = Path::new(&root).to_path_buf();
    let writes = watch & W_WRITES != 0;
    let removal = match writes {
        true => Removal::new(&root, &options)?,
        false => Removal::new(&root, &Options::default())?,
    };
    let (index, mut changes) = Index::new(&root, &options, events.clone())?;
    let watching = {
        let (index, events) = (index.clone(), events.clone());
        tasks::spawn_blocking(move || {
            let watch = (watch & W_ONCE == 0).then(|| Watch::start(&index.root, &events));
            index.scan();
            watch
        })
        .await?
    };
    let server = Arc::new(Server {
        streams: Arc::new(tokio::sync::Mutex::new(DataStreams::new(&lanes))),
        lanes: lanes.clone(),
        index: index.clone(),
        stats: Stats::new(&options),
        opts: Arc::new(options),
        features,
        writes,
        removal: Arc::new(removal),
        events: events.clone(),
    });
    // Everything ends with this function.
    let mut tasks = tasks::Set::new();
    if let Some(watch) = watching {
        tasks.spawn(watch.run(index));
    }
    let limit = server.opts.bwlimit;
    tasks.spawn(async move { lanes.choose_path(limit).await });
    tasks.spawn(async move {
        while let Some(c) = changes.recv().await {
            if send_changes(&mut cs, c, features).await.is_err() {
                return;
            }
        }
    });
    while let Ok((cs, cr)) = conn.accept_bi().await {
        let server = server.clone();
        tasks.spawn(async move {
            if let Err(e) = server.round(cs, cr).await {
                server.events.warn(e.to_string());
            }
        });
        while tasks.try_join_next().is_some() {}
    }
    Ok(())
}

impl Server {
    async fn round(&self, mut cs: quinn::SendStream, mut cr: quinn::RecvStream) -> Result<()> {
        let mut buf = Vec::new();
        let Some(T_ROUND) = read_frame(&mut cr, &mut buf).await? else {
            bail!("unexpected request");
        };
        let mut d = Dec::new(&buf);
        let kind = d.u8()?;
        if matches!(kind, PUSH | APPLY) && !self.writes {
            bail!("unexpected request to change something");
        }
        // Only the client reports.
        let (stats, events) = (Arc::new(self.stats.apart()), self.events.clone());
        let index = self.index.clone();
        let reply = match kind {
            PUSH => {
                let first = d.var()?;
                let count = d.var()?;
                let expected: Result<Vec<_>> =
                    (0..count).map(|_| decode_expected(&mut d)).collect();
                let expected = expected?;
                let round = Round {
                    first,
                    expected: Box::new(move |i, _| expected.get(i).cloned().flatten()),
                    streams: self.streams.clone(),
                    finish: Box::new(move |listed, f| {
                        let (seq, sigs) = received(&index, listed);
                        f.var(seq);
                        for sig in &sigs {
                            encode_expected(sig.as_ref(), f);
                        }
                    }),
                };
                run_receiver(
                    self.lanes.clone(),
                    cs,
                    cr,
                    into(&self.index.root)?,
                    self.opts.clone(),
                    self.features,
                    stats,
                    events,
                    true,
                    Some(round),
                )
                .await?;
                return Ok(());
            }
            PULL => {
                let first = d.var()?;
                let paths = decode_paths(&mut d)?;
                let tree = tree(&index, index.entries(paths.iter()));
                let source = Source::Round { tree, first };
                let (lanes, opts) = (self.lanes.clone(), self.opts.clone());
                run_sender(lanes, cs, cr, source, opts, self.features, stats, events).await?;
                return Ok(());
            }
            APPLY => {
                let work = decode_work(&mut d)?;
                let quiet = Events::default();
                let removal = self.removal.clone();
                let run = move || encode_done(&apply(&index, &work, &removal, &quiet));
                tasks::spawn_blocking(run).await?
            }
            HASH => {
                let paths = decode_paths(&mut d)?;
                let run = move || encode_hashes(&hash_files(&index.root, &paths));
                tasks::spawn_blocking(run).await?
            }
            other => bail!("unknown request {other}"),
        };
        wire::write(&mut cs, reply.finish()).await?;
        cs.finish()?;
        Ok(())
    }
}
