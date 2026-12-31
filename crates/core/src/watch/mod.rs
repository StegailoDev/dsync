//! Keeps two directories the same, for as long as it runs or once.
//!
//! Each side keeps an [`Index`] of what is in its directory. The client gets
//! all changes from both, compares them with what was the same before
//! ([`Synced`]), and has them copied, moved or deleted in rounds.

mod index;
mod peer;
mod places;
mod state;

pub use index::Sig;
pub use peer::serve;

use crate::error::{Error, Result};
use crate::event::{self, Event, Events};
use crate::lanes::first;
use crate::proto::*;
use crate::receiver::{DataStreams, Round, run_receiver};
use crate::removal::{self, Removal};
use crate::sender::{MEANTIME, Source, run_sender};
use crate::session::{Config, Location, Report, Session};
use crate::stats::{Failed, Stats, report_progress};
use crate::tasks;
use crate::web::both;
use crate::wire::{self, read_frame};
use crate::{ErrorKind, bail, err, misuse};
use index::{Changes, Index, Watch, below, parent};
use peer::{Done, Hash, Move, Work};
use state::{Action, Both, Rules, Synced};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// The sides, wherever their number matters. The source may be either.
const CONFLICT: &str = "changed on both sides, nothing was copied (see --prefer)";
const LOCAL: usize = 0;
const REMOTE: usize = 1;

/// Entries in one round, at most.
const AT_ONCE: usize = 5000;
/// Files compared in one request, at most.
const COMPARE_AT_ONCE: usize = 500;
/// Smaller files are copied again rather than moved.
const MOVE_FROM: u64 = 64 * 1024;
/// How often to try again what did not work.
const TRY_AGAIN: Duration = Duration::from_secs(30);
/// How often to store what is the same on both sides, at most.
const SAVE_EVERY: Duration = Duration::from_secs(2);
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// Watches until something fails that trying again does not help with.
pub async fn watch(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    let src = Location::parse_inner(src)?;
    let dst = Location::parse_inner(dst)?;
    no_times(cfg)?;
    if cfg.options.files.is_some() {
        misuse!("--files-from only works for copying once");
    }
    if cfg.options.dry_run {
        misuse!("watching cannot be tried without changing anything; see --two-way");
    }
    crate::session::check_login(&src, Some(&dst), cfg)?;
    let cfg = &removal::prepare(cfg)?;
    match (&src, &dst) {
        (Location::Web(_), _) | (_, Location::Web(_)) => misuse!("web servers cannot be watched"),
        (Location::S3(_), _) | (_, Location::S3(_)) => places::watch(&src, &dst, cfg).await,
        _ => run(&src, &dst, cfg, false).await,
    }
}

/// A file that is changed would seem to be deleted, or the other way round.
pub fn no_times(cfg: &Config) -> Result<()> {
    if cfg.options.has_times() {
        misuse!("--since and --before only work for copying in one direction, once");
    }
    Ok(())
}

/// Makes both sides the same, and keeps them so unless `once`.
pub async fn run(src: &Location, dst: &Location, cfg: &Config, once: bool) -> Result<Report> {
    no_times(cfg)?;
    let mut engine = Engine::new(src, dst, cfg, once)?;
    let mut failures = 0;
    let mut connected = false;
    loop {
        let before = Instant::now();
        let why = match engine.session().await {
            Ok(()) => return Ok(engine.report()),
            Err(Stop::Final(e)) => return Err(e),
            Err(Stop::Lost(e, worked)) => {
                connected |= worked;
                if worked && before.elapsed() > LONGEST_WAIT {
                    failures = 0;
                }
                if !connected || (once && failures >= cfg.retries) {
                    return Err(e);
                }
                e
            }
        };
        let wait = Duration::from_secs(1 << failures.min(5)).min(LONGEST_WAIT);
        failures += 1;
        cfg.events
            .warn(format!("{why}; trying again in {} s", wait.as_secs()));
        tokio::time::sleep(wait).await;
    }
}

/// Why a session ended.
enum Stop {
    Final(Error),
    /// The connection failed, and whether it had worked.
    Lost(Error, bool),
}

/// Once it has worked, whatever fails does so because of the connection.
impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        Self::Lost(e, true)
    }
}

struct Engine<'a> {
    cfg: &'a Config,
    once: bool,
    rules: Rules,
    /// The directory on this side, and the other one.
    root: PathBuf,
    remote: Location,
    names: [String; 2],
    synced: Synced,
    /// When it was stored, and how long that took.
    saved: (Instant, Duration),
    unsaved: bool,
    /// What there is on both sides.
    now: [BTreeMap<String, Sig>; 2],
    /// Number of the last change from each.
    seen: [u64; 2],
    /// Paths to look at.
    pending: BTreeSet<String>,
    /// What did not work, and how both sides were then.
    failed: HashMap<String, [Option<Sig>; 2]>,
    /// The same for what has changed on both sides.
    conflicts: HashMap<String, [Option<Sig>; 2]>,
    /// What is being copied: from which side, and how it was there. If the
    /// connection breaks, it may have arrived.
    under_way: HashMap<String, (usize, Sig)>,
    /// Files that are copied because they could not be moved.
    unmovable: HashSet<String>,
    started: Instant,
    stats: Arc<Stats>,
    deleted: u64,
    net: [u64; 3],
    rtt: Duration,
    connections: usize,
}

/// A connected session.
struct Live {
    session: Session,
    conn: quinn::Connection,
    index: Arc<Index>,
    changes: [mpsc::UnboundedReceiver<Changes>; 2],
    streams: Arc<tokio::sync::Mutex<DataStreams>>,
    opts: Arc<Options>,
    stats: Arc<Stats>,
    events: [Events; 2],
    /// The same for what has not worked before.
    again: [Events; 2],
    rounds: AtomicU64,
    removal: Arc<Removal>,
    /// Ends with the session.
    _tasks: tasks::Set<()>,
}

/// What a round copied: the path and what is now on both sides.
type Copied = Vec<(String, Both)>;

impl<'a> Engine<'a> {
    fn new(src: &Location, dst: &Location, cfg: &'a Config, once: bool) -> Result<Self> {
        let (local, remote, src_side) = match (src, dst) {
            (Location::Local(a), b) => (a, b, LOCAL),
            (a, Location::Local(b)) => (b, a, REMOTE),
            _ => misuse!("either the source or the destination must be local"),
        };
        let root = std::path::absolute(if local.is_empty() { "." } else { local })?;
        let mut remote = remote.clone();
        if let Location::Local(path) = &mut remote {
            let other = std::path::absolute(&*path)?;
            let real = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
            let (a, b) = (real(&root), real(&other));
            if a.starts_with(&b) || b.starts_with(&a) {
                misuse!("one of the directories is inside the other one");
            }
            *path = peer::into(&other)?;
        }
        let names = [peer::into(&root)?, name_of(&remote)];
        let rules = Rules {
            two_way: cfg.two_way,
            delete: cfg.options.delete,
            prefer: cfg.prefer,
            src: src_side,
        };
        let synced = Synced::load([&names[0], &names[1]]);
        Ok(Self {
            cfg,
            once,
            rules,
            root,
            remote,
            names,
            synced,
            saved: (Instant::now(), Duration::ZERO),
            unsaved: false,
            now: Default::default(),
            seen: [0; 2],
            pending: BTreeSet::new(),
            failed: HashMap::new(),
            conflicts: HashMap::new(),
            under_way: HashMap::new(),
            unmovable: HashSet::new(),
            started: Instant::now(),
            stats: Arc::new(Stats::new(&cfg.options)),
            deleted: 0,
            net: [0; 3],
            rtt: Duration::ZERO,
            connections: 0,
        })
    }

    fn writes(&self, side: usize) -> bool {
        self.rules.two_way || self.rules.src != side
    }

    /// Whether there was so much that an empty side has to be a mistake.
    fn was_full(&self) -> bool {
        self.rules.two_way && !self.rules.delete && self.synced.entries.len() > 1
    }

    /// One connection. Returns when both sides are the same, if only once.
    async fn session(&mut self) -> Result<(), Stop> {
        let exists = match std::fs::metadata(&self.root) {
            Ok(meta) if meta.is_dir() => true,
            Ok(_) => return self.stop(format!("{} is not a directory", self.names[LOCAL])),
            Err(_) if self.was_full() => return Err(Stop::Final(self.emptied(LOCAL))),
            Err(_) if self.writes(LOCAL) => false,
            Err(e) => return self.stop(format!("cannot read {}: {e}", self.names[LOCAL])),
        };
        let mut flags = 0;
        for (flag, set) in [
            (W_WRITES, self.writes(REMOTE)),
            (W_ONCE, self.once),
            (W_EXISTS, exists && !self.was_full()),
        ] {
            flags |= if set { flag } else { 0 };
        }
        let mut cfg = self.cfg.clone();
        // Times and sizes tell what has changed, and deletions are asked for.
        cfg.options.checksum = false;
        cfg.options.delete = false;
        cfg.options.max_delete = None;
        let stats = self.stats.clone();
        let session = Session::start(&self.remote, Role::Watch, flags, &cfg, stats)
            .await
            .map_err(|e| Stop::Lost(e, false))?;
        if !exists && !cfg.options.dry_run {
            if let Err(e) = std::fs::create_dir_all(&self.root) {
                return self.stop(format!("cannot create {}: {e}", self.names[LOCAL]));
            }
        }
        let mut live = Live::start(session, self, &cfg).map_err(Stop::Final)?;
        let result = self.converse(&mut live).await;
        if self.unsaved {
            self.save();
        }
        let lost = live.session.is_lost();
        let reason = live.conn.close_reason();
        let Live {
            session, _tasks, ..
        } = live;
        drop(_tasks);
        let net = session.end().await;
        self.net = [
            self.net[0] + net.udp_tx,
            self.net[1] + net.udp_rx,
            self.net[2] + net.lost,
        ];
        self.rtt = net.rtt;
        self.connections = net.connections;
        result.map_err(|e| match (e, reason) {
            (Stop::Lost(..), Some(quinn::ConnectionError::TimedOut)) => {
                Stop::Lost(err!("connection lost: no answer"), true)
            }
            // Whatever failed first because of it.
            (Stop::Lost(..), _) if lost => Stop::Lost(err!("connection lost"), true),
            (e, _) => e,
        })
    }

    fn stop<T>(&self, why: String) -> Result<T, Stop> {
        Err(Stop::Final(err!("{why}")))
    }

    fn emptied(&self, side: usize) -> Error {
        err!(
            "everything in {} is gone; stopped so that it is not deleted in {}, too",
            self.names[side],
            self.names[1 - side]
        )
        .of(ErrorKind::Conflict)
        .hint("add --delete if that is what you want")
    }

    async fn converse(&mut self, live: &mut Live) -> Result<(), Stop> {
        let lost = Stop::from;
        self.now = Default::default();
        self.seen = [0; 2];
        for side in [LOCAL, REMOTE] {
            self.wait_for(side, 1, live).await.map_err(lost)?;
        }
        // What is gone from both sides since the last time.
        self.pending.extend(self.synced.entries.keys().cloned());
        let mut try_again = Instant::now() + TRY_AGAIN;
        let mut told = false;
        loop {
            for side in [LOCAL, REMOTE] {
                while let Ok(changes) = live.changes[side].try_recv() {
                    self.note(side, changes);
                }
            }
            let quiet = self.pending.is_empty() && Instant::now() >= try_again;
            if quiet {
                try_again = Instant::now() + TRY_AGAIN;
                self.pending = self.failed.drain().map(|(path, _)| path).collect();
            }
            if !self.pending.is_empty() {
                if self.was_full() {
                    for side in [LOCAL, REMOTE] {
                        if self.now[side].is_empty() && !self.now[1 - side].is_empty() {
                            return Err(Stop::Final(self.emptied(side)));
                        }
                    }
                }
                self.step(live, quiet).await?;
                if self.cfg.options.dry_run {
                    return Ok(());
                }
                continue;
            }
            if self.once {
                return Ok(());
            }
            if !told {
                told = true;
                let (files, _, bytes) = self.count();
                self.cfg.events.emit(Event::Watching { files, bytes });
            }
            let mut until = try_again;
            if self.unsaved {
                let save = self.saved.0 + SAVE_EVERY.max(self.saved.1 * 20);
                if Instant::now() >= save {
                    self.save();
                } else {
                    until = until.min(save);
                }
            }
            let [local, remote] = &mut live.changes;
            let next = first(async { (LOCAL, local.recv().await) }, async {
                (REMOTE, remote.recv().await)
            });
            match tokio::time::timeout_at(until.into(), next).await {
                Ok((side, Some(changes))) => self.note(side, changes),
                Ok((_, None)) => return Err(lost(err!("the other side has stopped"))),
                Err(_) => {}
            }
        }
    }

    fn save(&mut self) {
        let started = Instant::now();
        if let Err(e) = self.synced.save() {
            self.cfg
                .events
                .warn(format!("cannot store what is synchronized: {e}"));
        }
        self.saved = (Instant::now(), started.elapsed());
        self.unsaved = false;
    }

    fn note(&mut self, side: usize, changes: Changes) {
        self.seen[side] = changes.seq;
        for path in changes.removed {
            self.now[side].remove(&path);
            // Its directory may have waited for this.
            if let Some(parent) = parent(&path) {
                self.pending.insert(parent.to_string());
            }
            self.pending.insert(path);
        }
        for entry in changes.changed {
            let sig = Sig::of(&entry, self.cfg.options.preserve_perms);
            self.now[side].insert(entry.path.clone(), sig);
            self.pending.insert(entry.path);
        }
    }

    /// Waits until all changes up to this one are known.
    async fn wait_for(&mut self, side: usize, seq: u64, live: &mut Live) -> Result<()> {
        while self.seen[side] < seq {
            let changes = live.changes[side].recv().await;
            let changes = changes.ok_or_else(|| err!("the other side has stopped"))?;
            self.note(side, changes);
        }
        Ok(())
    }

    fn both(&self, path: &str) -> [Option<&Sig>; 2] {
        [self.now[0].get(path), self.now[1].get(path)]
    }

    fn state(&self, path: &str) -> [Option<Sig>; 2] {
        self.both(path).map(|sig| sig.cloned())
    }

    fn agree(&mut self, path: String, both: Both) {
        self.conflicts.remove(&path);
        self.synced.entries.insert(path, both);
        self.unsaved = true;
    }

    /// Looks at the pending paths and does what is needed.
    async fn step(&mut self, live: &mut Live, quiet: bool) -> Result<(), Stop> {
        let started = Instant::now();
        let before = self.stats.literal_bytes.load(Relaxed);
        let mut result = event::Synced::default();
        let mut plan = self.plan(live).await?;
        if self.cfg.options.dry_run {
            if self.cfg.options.max_delete.is_some() {
                // Files that only move are not deleted.
                let work = self.work(&mut plan.clone(), live).await?;
                self.check_deletes(&work)?;
            }
            for from in [LOCAL, REMOTE] {
                for path in &plan.copies[from] {
                    let name = self.name(from, path);
                    Stats::add(&self.stats.files_transferred, 1);
                    self.cfg.events.emit(Event::File(&name));
                }
                for path in plan.deletes[1 - from].iter().rev() {
                    let name = self.name(from, path);
                    self.deleted += 1;
                    self.cfg.events.emit(Event::Deleted(&name));
                }
            }
            return Ok(());
        }
        let work = self.work(&mut plan, live).await?;
        self.check_deletes(&work)?;
        self.apply(work, live, quiet, &mut result).await?;

        let events = match quiet {
            true => &live.again,
            false => &live.events,
        };
        for from in [LOCAL, REMOTE] {
            for path in &plan.copies[from] {
                if let Some(sig) = self.now[from].get(path) {
                    self.under_way.insert(path.clone(), (from, sig.clone()));
                }
            }
        }
        let progress = (self.cfg.progress && !quiet)
            .then(|| tasks::spawn(report_progress(self.stats.clone(), self.cfg.events.clone())));
        let [push, pull] = &plan.copies;
        let expected = |paths: &BTreeSet<String>, at: usize| -> HashMap<String, Sig> {
            let sigs = paths.iter();
            sigs.filter_map(|p| Some((p.clone(), self.now[at].get(p)?.clone())))
                .collect()
        };
        let (at_remote, at_local) = (expected(push, REMOTE), expected(pull, LOCAL));
        let (pushed, pulled) = both(
            live.push(push, at_remote, &events[LOCAL]),
            live.pull(pull, Arc::new(at_local), &events[REMOTE]),
        )
        .await;
        if let Some(progress) = progress {
            progress.abort();
            // Nothing of it may follow what is reported below.
            let _ = progress.await;
        }
        let mut tried = plan.tried;
        for (from, copied) in [(LOCAL, pushed), (REMOTE, pulled)] {
            // What arrived before a connection broke is found the next time.
            let (copied, seq) = copied?;
            for (path, both) in copied {
                if both[0].kind == Kind::File {
                    match from == self.rules.src {
                        true => result.to_dst += 1,
                        false => result.to_src += 1,
                    }
                }
                tried.remove(&path);
                self.agree(path, both);
            }
            self.wait_for(1 - from, seq, live).await?;
        }
        self.under_way.clear();
        self.failed.extend(tried);
        result.literal_bytes = self.stats.literal_bytes.load(Relaxed) - before;
        result.elapsed = started.elapsed();
        if result.to_dst + result.to_src + result.deleted + result.moved > 0 {
            self.cfg.events.emit(Event::Synced(result));
        }
        Ok(())
    }

    /// Whether as many files may be deleted on each side.
    fn check_deletes(&self, work: &[Work; 2]) -> Result<(), Stop> {
        let Some(most) = self.cfg.options.max_delete else {
            return Ok(());
        };
        for work in work {
            let files = work.deletes.iter().filter(|(_, sig)| sig.kind != Kind::Dir);
            let files = files.count() as u64;
            if files > most {
                return Err(Stop::Final(removal::too_many(files, most)));
            }
        }
        Ok(())
    }

    fn name(&self, from: usize, path: &str) -> String {
        name(self.rules, from, path)
    }

    /// Decides what to do about the pending paths.
    async fn plan(&mut self, live: &Live) -> Result<Plan> {
        let mut plan = Plan::default();
        let mut compare = Vec::new();
        for path in std::mem::take(&mut self.pending) {
            self.has_arrived(&path);
            let now = self.both(&path);
            let is_link = |sig: &Option<&Sig>| sig.is_some_and(|s| s.kind == Kind::Symlink);
            if !live.links() && now.iter().any(is_link) {
                continue;
            }
            if let Some(then) = self.failed.get(&path) {
                if now == [then[0].as_ref(), then[1].as_ref()] {
                    continue;
                }
                self.failed.remove(&path);
            }
            let now = self.both(&path);
            match self.rules.action(now, self.synced.entries.get(&path)) {
                Action::Nothing => {}
                Action::Forget => {
                    self.conflicts.remove(&path);
                    self.unsaved |= self.synced.entries.remove(&path).is_some();
                }
                Action::Same => {
                    if let [Some(a), Some(b)] = self.state(&path) {
                        self.agree(path, [a, b]);
                    }
                }
                Action::Copy(from) => {
                    plan.copies[from].insert(path);
                }
                Action::Delete(side) => {
                    plan.deletes[side].insert(path);
                }
                Action::Compare => compare.push(path),
                Action::Conflict => self.conflict(path, &mut plan),
            }
        }
        for paths in compare.chunks(COMPARE_AT_ONCE) {
            let paths = paths.to_vec();
            let (here, there) = both(
                live.hash(LOCAL, paths.clone()),
                live.hash(REMOTE, paths.clone()),
            )
            .await;
            for (path, hashes) in paths.into_iter().zip(here?.into_iter().zip(there?)) {
                match (hashes, self.state(&path)) {
                    ((Some(a), Some(b)), [Some(x), Some(y)]) if a == b => {
                        self.agree(path, [x, y]);
                    }
                    _ => self.conflict(path, &mut plan),
                }
            }
        }
        self.complete(&mut plan);
        for path in plan.copies.iter().chain(&plan.deletes).flatten() {
            plan.tried.insert(path.clone(), self.state(path));
        }
        Ok(plan)
    }

    /// Finds out whether something was copied just before a connection broke.
    fn has_arrived(&mut self, path: &str) {
        let Some((from, sent)) = self.under_way.remove(path) else {
            return;
        };
        let there = self.now[1 - from].get(path);
        if let Some(there) = there.filter(|there| there.same_as(&sent)) {
            let both = match from {
                LOCAL => [sent, there.clone()],
                _ => [there.clone(), sent],
            };
            self.agree(path.to_string(), both);
        }
    }

    fn conflict(&mut self, path: String, plan: &mut Plan) {
        let state = self.state(&path);
        if let [Some(a), Some(b)] = &state {
            if let Some(from) = self.rules.winner([a, b]) {
                plan.copies[from].insert(path);
                return;
            }
        }
        if self.conflicts.get(&path) != Some(&state) {
            self.cfg.events.warn(format!("{path}: {CONFLICT}"));
            self.conflicts.insert(path, state);
        }
    }

    /// Makes sure that directories exist for what is copied, and that nothing is
    /// deleted along with one.
    fn complete(&mut self, plan: &mut Plan) {
        for from in [LOCAL, REMOTE] {
            let to = 1 - from;
            for path in plan.copies[from].clone() {
                let mut possible = true;
                for (i, _) in path.match_indices('/') {
                    let dir = &path[..i];
                    match self.now[to].get(dir) {
                        _ if plan.copies[from].contains(dir) => {}
                        Some(sig) if sig.kind == Kind::Dir => {
                            plan.deletes[to].remove(dir);
                        }
                        // It is in conflict.
                        Some(_) => possible = false,
                        None => {
                            // Something in it has changed since it was deleted.
                            plan.deletes[from].remove(dir);
                            plan.copies[from].insert(dir.to_string());
                        }
                    }
                }
                if !possible {
                    plan.copies[from].remove(&path);
                }
            }
        }
        for from in [LOCAL, REMOTE] {
            let to = 1 - from;
            // Something else is in the way.
            for path in plan.copies[from].clone() {
                let [Some(new), Some(old)] = [from, to].map(|side| self.now[side].get(&path))
                else {
                    continue;
                };
                if new.kind != old.kind && (new.kind == Kind::Dir || old.kind == Kind::Dir) {
                    plan.deletes[to].insert(path);
                }
            }
            // The deepest first.
            for path in plan.deletes[to].clone().into_iter().rev() {
                let mut inside = self.now[to].range(below(&path));
                if inside.all(|(path, _)| plan.deletes[to].contains(path)) {
                    continue;
                }
                plan.deletes[to].remove(&path);
                if plan.copies[from].remove(&path) {
                    let inside: Vec<_> = plan.copies[from].range(below(&path)).cloned().collect();
                    for path in inside {
                        plan.copies[from].remove(&path);
                    }
                    self.cfg.events.warn(format!(
                        "{path}: there is a directory with other files in its place"
                    ));
                    self.failed.insert(path.clone(), self.state(&path));
                }
            }
        }
    }

    /// What to delete on each side, and what to move there instead of copying it.
    async fn work(&mut self, plan: &mut Plan, live: &Live) -> Result<[Work; 2]> {
        let mut work = [Work::default(), Work::default()];
        for from in [LOCAL, REMOTE] {
            let to = 1 - from;
            let mut gone = HashMap::new();
            for path in &plan.deletes[to] {
                if let Some(sigs) = self.synced.entries.get(path) {
                    if sigs[from].kind == Kind::File && sigs[from].size >= MOVE_FROM {
                        gone.insert((sigs[from].size, sigs[from].mtime), path.clone());
                    }
                }
            }
            let mut moves = Vec::new();
            if !gone.is_empty() {
                for path in &plan.copies[from] {
                    let ([Some(new), None], false) = (
                        [from, to].map(|side| self.now[side].get(path)),
                        self.unmovable.contains(path),
                    ) else {
                        continue;
                    };
                    if let Some(old) = gone.remove(&(new.size, new.mtime)) {
                        moves.push((old, path.clone()));
                    }
                }
            }
            for moves in moves.chunks(COMPARE_AT_ONCE) {
                let paths = moves.iter().map(|(_, new)| new.clone()).collect();
                let hashes = live.hash(from, paths).await?;
                for ((old, new), hash) in moves.iter().zip(hashes) {
                    let (Some(hash), Some(expected)) = (hash, self.now[to].get(old)) else {
                        continue;
                    };
                    plan.deletes[to].remove(old);
                    plan.copies[from].remove(new);
                    work[to].moves.push(Move {
                        from: old.clone(),
                        to: new.clone(),
                        expected: expected.clone(),
                        hash,
                    });
                }
            }
            // From the end, so that directories come last.
            for path in plan.deletes[to].iter().rev() {
                if let Some(sig) = self.now[to].get(path) {
                    work[to].deletes.push((path.clone(), sig.clone()));
                }
            }
        }
        Ok(work)
    }

    async fn apply(
        &mut self,
        work: [Work; 2],
        live: &mut Live,
        quiet: bool,
        result: &mut event::Synced,
    ) -> Result<()> {
        let events = match quiet {
            true => Events::default(),
            false => self.cfg.events.clone(),
        };
        for (side, work) in work.into_iter().enumerate() {
            for work in parts(work) {
                let states: Vec<_> = work.deletes.iter().map(|(p, _)| self.state(p)).collect();
                let (work, done) = live.apply(side, work, &events).await?;
                self.wait_for(side, done.seq, live).await?;
                for (m, sig) in work.moves.into_iter().zip(done.moved) {
                    let other = self.now[1 - side].get(&m.to).cloned();
                    if let (Some(sig), Some(other)) = (sig, other) {
                        let name = self.name(1 - side, &format!("{} => {}", m.from, m.to));
                        self.cfg.events.emit(Event::File(&name));
                        result.moved += 1;
                        let both = match side {
                            LOCAL => [sig, other],
                            _ => [other, sig],
                        };
                        self.agree(m.to, both);
                    } else {
                        self.unmovable.insert(m.to.clone());
                        self.pending.extend([m.from, m.to]);
                    }
                }
                let deletes = work.deletes.into_iter().zip(done.deleted);
                for (((path, _), deleted), state) in deletes.zip(states) {
                    if deleted {
                        let name = self.name(1 - side, &path);
                        self.cfg.events.emit(Event::Deleted(&name));
                        result.deleted += 1;
                        self.deleted += 1;
                    } else {
                        self.failed.insert(path, state);
                    }
                }
            }
        }
        Ok(())
    }

    /// Files, directories and bytes in the source.
    fn count(&self) -> (u64, u64, u64) {
        let sigs = self.now[self.rules.src].values();
        sigs.fold((0, 0, 0), |(files, dirs, bytes), sig| match sig.kind {
            Kind::File => (files + 1, dirs, bytes + sig.size),
            Kind::Dir => (files, dirs + 1, bytes),
            Kind::Symlink | Kind::Ignored => (files, dirs, bytes),
        })
    }

    fn report(&self) -> Report {
        let (files, dirs, bytes) = self.count();
        let done = self.stats.totals();
        let totals = Totals {
            files,
            dirs,
            bytes,
            files_unchanged: files.saturating_sub(done.files_transferred),
            files_deleted: self.deleted,
            errors: (self.failed.len() + self.conflicts.len()) as u64,
            ..done
        };
        Report {
            receiver: totals,
            sender: Totals::default(),
            elapsed: self.started.elapsed(),
            udp_tx: self.net[0],
            udp_rx: self.net[1],
            rtt: self.rtt,
            lost_packets: self.net[2],
            connections: self.connections,
            push: self.rules.src == LOCAL,
            files_to_src: 0,
            failed: self.all_failed(),
        }
    }

    /// What is not the same on both sides, and why. The other side only tells the
    /// user.
    fn all_failed(&self) -> Vec<Failed> {
        let known = self.stats.all_failed();
        let known: HashMap<_, _> = known.into_iter().map(|e| (e.path.clone(), e)).collect();
        let unknown = err!("it could not be copied or deleted");
        let failed = self.failed.keys().map(|path| match known.get(path) {
            Some(e) => e.clone(),
            None => Failed::new(path, &unknown),
        });
        let conflict = err!("{CONFLICT}").of(ErrorKind::Conflict);
        let conflicts = self.conflicts.keys();
        let conflicts = conflicts.map(|path| Failed::new(path, &conflict));
        failed.chain(conflicts).collect()
    }
}

impl Drop for Engine<'_> {
    fn drop(&mut self) {
        if self.unsaved {
            self.save();
        }
    }
}

/// With an arrow that says to which side it goes, if there are two directions.
fn name(rules: Rules, from: usize, path: &str) -> String {
    match (rules.two_way, from == rules.src) {
        (false, _) => path.to_string(),
        (true, true) => format!("-> {path}"),
        (true, false) => format!("<- {path}"),
    }
}

/// Tells remote directories apart.
fn name_of(place: &Location) -> String {
    let path = |p: &str| p.trim_end_matches('/').to_string();
    match place {
        Location::Ssh { target, path: p } => format!("{target}:{}", path(p)),
        Location::Daemon {
            host,
            port,
            path: p,
        } => format!("dsync://{host}:{port}/{}", path(p)),
        Location::Local(p) | Location::Web(p) => p.clone(),
        Location::S3(_) => String::new(),
    }
}

/// Splits work into parts that fit in a message.
fn parts(mut work: Work) -> Vec<Work> {
    let mut parts = Vec::new();
    // Files are moved out of directories before those are deleted.
    while !work.moves.is_empty() {
        let rest = work.moves.split_off(work.moves.len().min(AT_ONCE));
        parts.push(Work {
            moves: std::mem::replace(&mut work.moves, rest),
            ..Work::default()
        });
    }
    while !work.deletes.is_empty() {
        let rest = work.deletes.split_off(work.deletes.len().min(AT_ONCE));
        parts.push(Work {
            deletes: std::mem::replace(&mut work.deletes, rest),
            ..Work::default()
        });
    }
    parts
}

#[derive(Clone, Default)]
struct Plan {
    /// By the side they come from.
    copies: [BTreeSet<String>; 2],
    /// By the side they are on.
    deletes: [BTreeSet<String>; 2],
    /// How everything above was when it was planned.
    tried: HashMap<String, [Option<Sig>; 2]>,
}

impl Live {
    fn start(mut session: Session, engine: &Engine, cfg: &Config) -> Result<Self> {
        let events = cfg.events.clone();
        let removal = match engine.writes(LOCAL) {
            true => Removal::new(&engine.root, &cfg.options)?,
            false => Removal::new(&engine.root, &Options::default())?,
        };
        let (index, local) = Index::new(&engine.root, &cfg.options, events.clone())?;
        let mut tasks = tasks::Set::new();
        {
            let (index, once) = (index.clone(), engine.once);
            tasks.spawn(async move {
                let watch = {
                    let index = index.clone();
                    tasks::spawn_blocking(move || {
                        let watch = (!once).then(|| Watch::start(&index.root, &events));
                        index.scan();
                        watch
                    })
                };
                if let Ok(Some(watch)) = watch.await {
                    watch.run(index).await;
                }
            });
        }
        let (tx, remote) = mpsc::unbounded_channel();
        let (cs, mut cr) = session.control.take().expect("not used yet");
        let features = session.features;
        tasks.spawn(async move {
            // The server takes the end of it for a goodbye.
            let _cs = cs;
            let mut buf = Vec::new();
            let mut changes = Changes::default();
            while let Ok(Some(T_CHANGES)) = read_frame(&mut cr, &mut buf).await {
                match peer::receive_changes(&buf, features, &mut changes) {
                    Ok(true) => {
                        let _ = tx.send(std::mem::take(&mut changes));
                    }
                    Ok(false) => {}
                    Err(_) => return,
                }
            }
        });
        let lanes = session.lanes.clone();
        let limit = cfg.options.bwlimit;
        tasks.spawn(async move { lanes.choose_path(limit).await });
        let told = Arc::new(Mutex::new(HashSet::new()));
        // Something else may be at work on the files. That only matters if it
        // does not go away.
        let events = |from: usize, again: bool| {
            let (rules, once) = (engine.rules, engine.once);
            let (events, told) = (cfg.events.clone(), told.clone());
            Events::new(move |event| match event {
                Event::File(path) => events.emit(Event::File(&name(rules, from, path))),
                Event::Warning(text) if !once => {
                    let passing = text.ends_with(MEANTIME);
                    let is_new = || told.lock().expect("told lock").insert(text.to_string());
                    if passing == again && (!again || is_new()) {
                        events.emit(event);
                    }
                }
                event => events.emit(event),
            })
        };
        Ok(Self {
            conn: session.lanes.connections().swap_remove(0),
            streams: Arc::new(tokio::sync::Mutex::new(DataStreams::new(&session.lanes))),
            session,
            index,
            changes: [local, remote],
            opts: Arc::new(cfg.options.clone()),
            stats: engine.stats.clone(),
            events: [events(LOCAL, false), events(REMOTE, false)],
            again: [events(LOCAL, true), events(REMOTE, true)],
            rounds: AtomicU64::new(1),
            removal: Arc::new(removal),
            _tasks: tasks,
        })
    }

    /// Whether both sides can have symbolic links.
    fn links(&self) -> bool {
        cfg!(unix) && self.session.watch & W_NO_LINKS == 0
    }

    /// The number of the first entry in a new round.
    fn first(&self) -> u64 {
        self.rounds.fetch_add(1, Relaxed) << 32
    }

    async fn ask(&self, request: wire::Frame) -> Result<Vec<u8>> {
        let (mut cs, mut cr) = self.conn.open_bi().await?;
        wire::write(&mut cs, request.finish()).await?;
        cs.finish()?;
        let mut buf = Vec::new();
        match read_frame(&mut cr, &mut buf).await? {
            Some(T_DONE) => Ok(buf),
            _ => bail!("the other side did not answer"),
        }
    }

    async fn hash(&self, side: usize, paths: Vec<String>) -> Result<Vec<Option<Hash>>> {
        let count = paths.len();
        let hashes = if side == LOCAL {
            let index = self.index.clone();
            tasks::spawn_blocking(move || peer::hash_files(&index.root, &paths)).await?
        } else {
            let mut f = wire::Frame::new(T_ROUND);
            f.u8(peer::HASH);
            peer::encode_paths(&mut f, paths.iter());
            peer::decode_hashes(&self.ask(f).await?)?
        };
        if hashes.len() != count {
            bail!("unexpected number of hashes");
        }
        Ok(hashes)
    }

    async fn apply(&self, side: usize, work: Work, events: &Events) -> Result<(Work, Done)> {
        if side == LOCAL {
            let (index, events) = (self.index.clone(), events.clone());
            let removal = self.removal.clone();
            let run = move || {
                let done = peer::apply(&index, &work, &removal, &events);
                (work, done)
            };
            return Ok(tasks::spawn_blocking(run).await?);
        }
        let done = peer::decode_done(&self.ask(peer::encode_work(&work)).await?)?;
        for ((path, _), deleted) in work.deletes.iter().zip(&done.deleted) {
            if !deleted {
                events.warn(format!("cannot delete {path}"));
            }
        }
        Ok((work, done))
    }

    /// Copies to the server. Returns the number of the last change there, too.
    async fn push(
        &self,
        paths: &BTreeSet<String>,
        there: HashMap<String, Sig>,
        events: &Events,
    ) -> Result<(Copied, u64)> {
        let mut copied = Vec::new();
        let mut last = 0;
        let paths: Vec<_> = paths.iter().collect();
        for paths in paths.chunks(AT_ONCE) {
            let entries = self.index.entries(paths.iter().copied());
            let expected: Vec<_> = entries
                .iter()
                .map(|e| there.get(&e.path).cloned())
                .collect();
            let sent: Vec<_> = entries
                .iter()
                .map(|e| (e.path.clone(), self.index.sig(e)))
                .collect();
            let first = self.first();
            let (mut cs, cr) = self.conn.open_bi().await?;
            wire::write(&mut cs, peer::encode_push(first, &expected).finish()).await?;
            let tree = peer::tree(&self.index, entries);
            let outcome = run_sender(
                self.session.lanes.clone(),
                cs,
                cr,
                Source::Round { tree, first },
                self.opts.clone(),
                self.session.features,
                self.stats.clone(),
                events.clone(),
            )
            .await?;
            let (seq, sigs) = peer::decode_received(&outcome.rest)?;
            last = seq;
            for ((path, here), there) in sent.into_iter().zip(sigs) {
                if let Some(there) = there {
                    copied.push((path, [here, there]));
                }
            }
        }
        Ok((copied, last))
    }

    /// Copies from the server.
    async fn pull(
        &self,
        paths: &BTreeSet<String>,
        here: Arc<HashMap<String, Sig>>,
        events: &Events,
    ) -> Result<(Copied, u64)> {
        let mut copied = Vec::new();
        let mut last = 0;
        let paths: Vec<_> = paths.iter().cloned().collect();
        for paths in paths.chunks(AT_ONCE) {
            let first = self.first();
            let (mut cs, cr) = self.conn.open_bi().await?;
            wire::write(&mut cs, peer::encode_pull(first, paths).finish()).await?;
            let received = Arc::new(Mutex::new(Default::default()));
            let round = Round {
                first,
                expected: {
                    let here = here.clone();
                    Box::new(move |_, path| here.get(path).cloned())
                },
                streams: self.streams.clone(),
                finish: {
                    let (index, received) = (self.index.clone(), received.clone());
                    Box::new(move |listed, _| {
                        *received.lock().expect("round lock") = peer::received(&index, listed);
                    })
                },
            };
            let outcome = run_receiver(
                self.session.lanes.clone(),
                cs,
                cr,
                peer::into(&self.index.root)?,
                self.opts.clone(),
                self.session.features,
                self.stats.clone(),
                events.clone(),
                false,
                Some(round),
            )
            .await?;
            let (seq, sigs) = std::mem::take(&mut *received.lock().expect("round lock"));
            last = seq;
            for ((entry, _), here) in outcome.listed.into_iter().zip(sigs) {
                if let Some(here) = here {
                    let there = self.index.sig(&entry);
                    copied.push((entry.path, [here, there]));
                }
            }
        }
        Ok((copied, last))
    }
}
