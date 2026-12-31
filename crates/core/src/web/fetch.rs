//! Downloads files through many connections at once.
//!
//! Every connection reads one range of a file for as long as it can. One that
//! has nothing left to do takes over a part of the largest rest, and at the
//! very end also what a much slower connection is still busy with. So all of
//! them finish at about the same time.
//!
//! Servers may refuse or even ban those who open many connections. So their
//! number grows only as long as all of them deliver, and requests are short
//! enough that connections are rarely given up.

use super::digest::Digest;
use super::hash::{Hashes, Units, from_units, hash_part, in_parallel, merge};
use super::http::Url;
use super::s3::{self, Known};
use super::source::{Body, Connection, Failure, Source};
use crate::chunk::read_at;
use crate::err;
use crate::error::{Error, Result};
use crate::event::{Event, Events};
use crate::meta::Meta;
use crate::partial::{self, Temp};
use crate::removal::Removal;
use crate::session::Config;
use crate::stats::Stats;
use crate::tasks;
use crate::tasks::Task;
use std::collections::{HashMap, VecDeque};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Bytes written and hashed at once.
const BUFFER: usize = 256 << 10;
/// A file has about this many segments, unless they get too small or large.
const SEGMENTS: u64 = 512;
/// How often idle connections look for something to do.
const IDLE: Duration = Duration::from_millis(200);
/// Expected rest of a segment, in seconds, that makes it worth loading twice.
const SLOW: f64 = 1.0;
/// Size of a request while the speed is not known.
pub const FIRST_REQUEST: u64 = 8 << 20;
/// Shorter rests, in seconds, are not worth another connection.
const SHORT: f64 = 0.5;
/// While they all deliver, there may be this many times more connections.
const GROWTH: usize = 4;
/// Files up to this size are small: most of the time goes into waiting for
/// the server's answer.
pub const SMALL: u64 = 1 << 20;
/// Pause after a connection failed before the number grows again. It doubles
/// every time.
const HOLD: Duration = Duration::from_secs(10);

/// A file to download.
pub struct Item {
    /// For the user.
    pub name: String,
    pub target: PathBuf,
    pub size: u64,
    pub meta: Meta,
    pub url: Url,
    /// Tells the server which version of the file is meant.
    pub validator: Option<String>,
    /// Tells versions of the file apart here.
    pub identity: [u8; 32],
    pub digest: Option<Digest>,
    /// Name in S3.
    pub key: Option<String>,
    /// `meta` and the checksum come with the first answer.
    pub late: bool,
    /// Of what is in S3, if it tells which parts the file at `target` has.
    pub known: Option<Known>,
}

/// A file from S3 that is in place.
pub struct Loaded {
    pub key: Option<String>,
    pub etag: String,
    pub known: Known,
}

pub struct Pool {
    source: Source,
    queue: Mutex<Queue>,
    /// There may be something to do.
    changed: Notify,
    /// There may be reason for more connections.
    grow: Notify,
    stats: Arc<Stats>,
    events: Events,
    retries: u32,
    permissions: bool,
    /// What has arrived of large files stays after an interruption.
    resume: bool,
    fsync: bool,
    loaded: Mutex<Vec<Loaded>>,
    connections: AtomicUsize,
    /// The most connections in use at the same time.
    peak: AtomicUsize,
    removal: OnceLock<Removal>,
}

#[derive(Default)]
struct Queue {
    items: VecDeque<Item>,
    /// Items whose parts are not known yet.
    preparing: usize,
    /// Segments that nobody loads.
    parts: VecDeque<Part>,
    active: HashMap<u64, Active>,
    next_id: u64,
    /// No more items will follow.
    closed: bool,
    /// Connections, or tasks that try to get one.
    workers: usize,
    /// Those that got data.
    delivering: usize,
    most: usize,
    /// How many to start with.
    at_first: usize,
    /// The same as `most` while there are enough small files for all of them.
    most_for_small: usize,
    /// No more connections before this.
    hold: Option<Instant>,
    refusals: u32,
    /// How long a segment usually takes.
    typical: f64,
    /// The user wants it to be slow, so loading something twice does not help.
    is_limited: bool,
}

/// Consecutive segments, `to` is the first that does not belong to them.
struct Part {
    file: Arc<Loading>,
    from: u64,
    to: u64,
}

/// What a connection is busy with, at the moment with segment `part.from`.
struct Active {
    part: Part,
    /// First segment that was not asked for yet.
    asked: u64,
    since: Instant,
    /// Received of the segment.
    bytes: u64,
    /// Someone else loads the segment, too.
    doubled: bool,
}

struct Loading {
    item: Item,
    /// Size of a segment.
    segment: u64,
    /// What the hashes are of, see [`Units`].
    unit: u64,
    hashes: Mutex<Vec<Option<[u8; 32]>>>,
    temp: Mutex<Option<Arc<Temp>>>,
    done: Vec<AtomicBool>,
    left: AtomicU64,
    failed: AtomicBool,
    /// What the server told about the file.
    known: Mutex<Option<Known>>,
}

enum Work {
    Item(Box<Item>),
    Part(u64, Arc<Loading>),
}

impl Queue {
    fn start(&mut self, part: Part) -> Work {
        let file = part.file.clone();
        self.next_id += 1;
        self.active.insert(
            self.next_id,
            Active {
                asked: part.from + 1,
                part,
                since: Instant::now(),
                bytes: 0,
                doubled: false,
            },
        );
        Work::Part(self.next_id, file)
    }

    /// How many connections there may be now.
    fn allowed(&self) -> usize {
        let growing = self.hold.is_none_or(|until| until < Instant::now());
        let small = self.items.iter().take(self.workers + 1);
        let most = match small.filter(|item| item.size <= SMALL).count() > self.workers {
            true => self.most.max(self.most_for_small),
            false => self.most,
        };
        match self.refusals {
            _ if self.workers == 0 => self.at_first.clamp(1, most.max(1)),
            _ if !growing || self.delivering < self.workers => self.workers,
            0 => (self.workers * GROWTH).min(most).max(self.workers),
            _ => (self.workers + 1).min(most).max(self.workers),
        }
    }

    /// Adds as many as may be started now and returns their number.
    fn grow(&mut self) -> usize {
        let new = self.allowed() - self.workers;
        self.workers += new;
        new
    }

    /// The server does not want another connection.
    fn refuse(&mut self) {
        let pause = HOLD * (1 << self.refusals.min(6));
        self.hold = Some(Instant::now() + pause);
        self.refusals += 1;
    }

    fn is_finished(&self) -> bool {
        self.closed
            && self.items.is_empty()
            && self.parts.is_empty()
            && self.active.is_empty()
            && self.preparing == 0
    }

    /// Takes something from another connection.
    fn steal(&mut self) -> Option<Part> {
        // Those that will come soon should get as much.
        let expected = match self.refusals {
            0 => self.most,
            _ => self.workers,
        };
        let idle = expected.saturating_sub(self.active.len()).max(1) as u64;
        let take = |a: &mut Active, count: u64| {
            let to = a.part.to;
            a.part.to -= count;
            Some(Part {
                file: a.part.file.clone(),
                from: to - count,
                to,
            })
        };
        let free = |a: &Active| a.part.to - a.asked.clamp(a.part.from + 1, a.part.to);
        let most = self.active.values_mut().max_by_key(|a| free(a))?;
        if free(most) > 0 {
            let count = free(most).div_ceil(idle + 1);
            return take(most, count);
        }
        let rest = |a: &Active| a.part.to - a.part.from - 1;
        let most = self.active.values_mut().max_by_key(|a| rest(a))?;
        if rest(most) as f64 * self.typical > SHORT {
            let count = rest(most).div_ceil(2);
            return take(most, count);
        }
        if self.is_limited {
            return None;
        }
        let limit = SLOW.max(1.5 * self.typical);
        let slow = self.active.values_mut().find(|a| {
            let time = a.since.elapsed().as_secs_f64();
            let file = &a.part.file;
            let left = file.range(a.part.from).1.saturating_sub(a.bytes) as f64;
            !a.doubled && time > limit / 2.0 && left * time / a.bytes.max(1) as f64 > limit
        })?;
        slow.doubled = true;
        Some(Part {
            file: slow.part.file.clone(),
            from: slow.part.from,
            to: slow.part.from + 1,
        })
    }
}

impl Loading {
    /// Offset and length of a segment.
    fn range(&self, index: u64) -> (u64, u64) {
        partial::segment(self.item.size, self.segment, index)
    }

    /// Of the whole file, if all of it was hashed on its way.
    fn hashes(&self) -> Option<Hashes> {
        let units = self.hashes.lock().expect("hashes");
        let units: Vec<_> = units.iter().copied().collect::<Option<_>>()?;
        Some(from_units(&units, self.unit, s3::part_size(self.item.size)))
    }

    fn put_hashes(&self, segment: u64, new: &[[u8; 32]]) {
        let mut all = self.hashes.lock().expect("hashes");
        put_hashes(&mut all, segment * self.segment, self.unit, new);
    }

    fn is_done(&self, index: u64) -> bool {
        self.done[index as usize].load(Relaxed)
    }

    fn temp(&self) -> Option<Arc<Temp>> {
        self.temp.lock().expect("temp lock").clone()
    }
}

/// Copies the segments that are missing from the version of the file that is
/// there. Returns the hashes of their units.
fn copy_from(
    old: &Path,
    blocks: &str,
    temp: &Temp,
    size: u64,
    segment: u64,
    have: &[bool],
) -> Result<Vec<Option<Vec<[u8; 32]>>>> {
    let old = File::open(old)?;
    let matches = s3::search(&old, old.metadata()?.len(), blocks, size)?;
    in_parallel(have.len() as u64, |i| {
        let (offset, len) = partial::segment(size, segment, i);
        let covers = |m: &&s3::Match| m.object <= offset && offset + len <= m.object + m.len;
        let Some(m) = matches.iter().find(covers).filter(|_| !have[i as usize]) else {
            return Ok(None);
        };
        let from = m.file + (offset - m.object);
        let mut buf = vec![0; BUFFER.min(len as usize)];
        let mut hasher = Units::new(unit_size(size, segment), offset);
        let mut done = 0;
        while done < len {
            let n = (len - done).min(BUFFER as u64) as usize;
            read_at(&old, &mut buf[..n], from + done)?;
            temp.write(&buf[..n], offset + done)?;
            hasher.update(&buf[..n]);
            done += n as u64;
        }
        let hashes = hasher.finish();
        temp.complete(i, &merge(&hashes));
        Ok(Some(hashes))
    })
}

fn put_hashes(all: &mut [Option<[u8; 32]>], offset: u64, unit: u64, new: &[[u8; 32]]) {
    let first = offset.checked_div(unit).unwrap_or(0) as usize;
    for (old, new) in all[first..].iter_mut().zip(new) {
        *old = Some(*new);
    }
}

fn segment_size(size: u64) -> u64 {
    (size / SEGMENTS)
        .next_power_of_two()
        .clamp(1 << 20, 64 << 20)
}

fn unit_size(size: u64, segment: u64) -> u64 {
    match size > segment {
        true => segment.min(s3::part_size(size)),
        false => 0,
    }
}

impl Pool {
    pub fn new(source: Source, stats: Arc<Stats>, cfg: &Config, permissions: bool) -> Arc<Self> {
        Arc::new(Self {
            source,
            queue: Mutex::new(Queue {
                is_limited: cfg.options.bwlimit.is_some(),
                ..Queue::default()
            }),
            changed: Notify::new(),
            grow: Notify::new(),
            stats,
            events: cfg.events.clone(),
            retries: cfg.retries,
            permissions,
            resume: cfg.options.resume,
            fsync: cfg.options.fsync,
            loaded: Mutex::default(),
            connections: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            removal: OnceLock::new(),
        })
    }

    /// Tells what becomes of the files that are there, before any is added.
    pub fn replace_with(&self, removal: Removal) {
        let _ = self.removal.set(removal);
    }

    pub fn removal(&self) -> &Removal {
        self.removal.get().expect("the destination is known")
    }

    pub fn add(&self, item: Item) {
        Stats::add(&self.stats.files_planned, 1);
        Stats::add(&self.stats.bytes_planned, item.size);
        self.queue().items.push_back(item);
        self.changed.notify_one();
    }

    /// No more files will be added.
    pub fn close(&self) {
        self.queue().closed = true;
        self.changed.notify_waiters();
    }

    /// Whether files get the mode that came with them.
    pub fn permissions(&self) -> bool {
        self.permissions
    }

    /// Starts with more than one connection, for servers that do not mind.
    pub fn start_with(&self, count: usize) {
        self.queue().at_first = count;
    }

    /// Allows more connections for many small files.
    pub fn allow_for_small(&self, count: usize) {
        self.queue().most_for_small = count;
    }

    pub fn source(&self) -> &Source {
        &self.source
    }

    pub fn take_loaded(&self) -> Vec<Loaded> {
        std::mem::take(&mut self.loaded.lock().expect("loaded"))
    }

    /// Bytes from the source, without those that were there already.
    pub fn received_so_far(&self) -> u64 {
        self.stats.literal_bytes.load(Relaxed)
    }

    /// Whether the server did not want as many connections.
    pub fn was_refused(&self) -> bool {
        self.queue().refusals > 0
    }

    pub fn peak(&self) -> usize {
        self.peak.load(Relaxed)
    }

    /// How many connections can be of use for a file.
    pub fn useful(size: u64) -> usize {
        size.div_ceil(segment_size(size)).max(1) as usize
    }

    /// Loads everything that was and will be added, with up to `count`
    /// connections. The data of `first` belongs to the first file, from its
    /// beginning on. Files that fail are reported and counted.
    pub async fn run(
        self: &Arc<Self>,
        count: usize,
        mut first: Option<(Connection, Body)>,
    ) -> Result<()> {
        self.queue().most = count;
        let mut workers = tasks::Set::new();
        loop {
            {
                let mut q = self.queue();
                if q.is_finished() {
                    break;
                }
                for _ in 0..q.grow() {
                    workers.spawn(self.clone().work(first.take()));
                }
            }
            let _ = tokio::time::timeout(IDLE, self.grow.notified()).await;
            while let Some(result) = workers.try_join_next() {
                result?;
            }
        }
        while let Some(result) = workers.join_next().await {
            result?;
        }
        Ok(())
    }

    fn queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().expect("queue lock")
    }

    async fn work(self: Arc<Self>, first: Option<(Connection, Body)>) {
        let mut link = Link {
            pool: self.clone(),
            conn: None,
            first: None,
            delivers: false,
            reused: false,
        };
        if let Some((conn, body)) = first {
            link.conn = Some(conn);
            link.first = Some(body);
            link.connected();
        }
        if !link.connect_early().await {
            return;
        }
        while let Some(work) = self.take().await {
            let part = match work {
                Work::Item(item) => self.prepare(*item).await,
                Work::Part(id, file) => Some((id, file)),
            };
            if let Some((id, file)) = part {
                if !link.load(id, &file).await {
                    break;
                }
            }
        }
        link.disconnect();
        let mut q = self.queue();
        q.workers -= 1;
        q.delivering -= usize::from(link.delivers);
        drop(q);
        self.grow.notify_one();
    }

    /// Finds something to do. Waits as long as there may be more later.
    async fn take(&self) -> Option<Work> {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            {
                let mut q = self.queue();
                while let Some(part) = q.parts.pop_front() {
                    if !part.file.failed.load(Relaxed) {
                        return Some(q.start(part));
                    }
                }
                if let Some(item) = q.items.pop_front() {
                    q.preparing += 1;
                    return Some(Work::Item(Box::new(item)));
                }
                if let Some(part) = q.steal() {
                    return Some(q.start(part));
                }
                if q.is_finished() {
                    self.changed.notify_waiters();
                    return None;
                }
            }
            let _ = tokio::time::timeout(IDLE, changed).await;
        }
    }

    /// Creates the file, or finds what an earlier attempt left of it. Returns
    /// the first part, unless there is nothing to load.
    async fn prepare(self: &Arc<Self>, item: Item) -> Option<(u64, Arc<Loading>)> {
        let segment = segment_size(item.size);
        let (target, size, identity) = (item.target.clone(), item.size, item.identity);
        let blocks = item.known.as_ref().map(|known| known.blocks.clone());
        let unit = unit_size(size, segment);
        let keep = self.resume;
        let find = move || -> Result<(Temp, Vec<bool>)> {
            if let Some(dir) = target.parent().filter(|d| !d.as_os_str().is_empty()) {
                fs::create_dir_all(dir)?;
            }
            let count = size.div_ceil(segment) as usize;
            if count > 1 && !keep {
                Temp::forget(&target);
                return Ok((Temp::sized(&target, size)?, vec![false; count]));
            }
            if count > 1 {
                if let Some(rest) = Temp::resume(&target, size, segment, &identity, hash_part) {
                    return Ok(rest);
                }
                let temp = Temp::resumable(&target, size, segment, &identity)?;
                return Ok((temp, vec![false; count]));
            }
            Ok((Temp::new(&target)?, vec![false; count]))
        };
        let target = item.target.clone();
        let create = move || -> Result<(Temp, Vec<bool>, Vec<_>)> {
            let (temp, mut have) = find()?;
            let units = size.div_ceil(unit.max(1)) as usize;
            let mut hashes = vec![None; if unit == 0 { 1 } else { units }];
            if let Some(blocks) = blocks {
                // What cannot be used is loaded.
                if let Ok(new) = copy_from(&target, &blocks, &temp, size, segment, &have) {
                    for (i, new) in new.into_iter().enumerate() {
                        let Some(new) = new else { continue };
                        have[i] = true;
                        put_hashes(&mut hashes, i as u64 * segment, unit, &new);
                    }
                }
            }
            Ok((temp, have, hashes))
        };
        let created = match tasks::spawn_blocking(create).await {
            Ok(result) => result,
            Err(e) => Err(e.into()),
        };
        let (temp, have, hashes) = match created {
            Ok((temp, mut have, hashes)) => {
                if item.late && have.iter().all(|have| *have) {
                    // The metadata is still missing.
                    have.iter_mut().take(1).for_each(|have| *have = false);
                }
                (Some(Arc::new(temp)), have, hashes)
            }
            Err(e) => {
                self.report(&item.name, &e);
                self.queue().preparing -= 1;
                return None;
            }
        };
        let file = Arc::new(Loading {
            segment,
            unit,
            hashes: Mutex::new(hashes),
            temp: Mutex::new(temp),
            left: AtomicU64::new(have.iter().filter(|have| !**have).count() as u64),
            done: have.iter().map(|have| AtomicBool::new(*have)).collect(),
            failed: AtomicBool::new(false),
            known: Mutex::new(item.known.clone()),
            item,
        });
        let mut parts = VecDeque::new();
        for (i, have) in (0..).zip(&have) {
            if *have {
                Stats::add(&self.stats.matched_bytes, file.range(i).1);
                continue;
            }
            match parts.back_mut() {
                Some(Part { to, .. }) if *to == i => *to += 1,
                _ => parts.push_back(Part {
                    file: file.clone(),
                    from: i,
                    to: i + 1,
                }),
            }
        }
        if parts.is_empty() {
            self.finish(&file).await;
        }
        let mut q = self.queue();
        q.preparing -= 1;
        let first = parts.pop_front().map(|part| q.start(part));
        q.parts.append(&mut parts);
        drop(q);
        self.changed.notify_waiters();
        match first {
            Some(Work::Part(id, file)) => Some((id, file)),
            _ => None,
        }
    }

    /// Puts a complete file in its place.
    async fn finish(self: &Arc<Self>, file: &Arc<Loading>) {
        let (permissions, fsync) = (self.permissions, self.fsync);
        let result = {
            let file = file.clone();
            let pool = self.clone();
            let install = move || -> Result<()> {
                let loaded = &pool.loaded;
                let shared = file.temp.lock().expect("temp lock").take();
                let mut shared = shared.ok_or_else(|| err!("already finished"))?;
                // Someone who loaded a segment twice may still be writing it.
                let temp = loop {
                    match Arc::try_unwrap(shared) {
                        Ok(temp) => break temp,
                        Err(again) => shared = again,
                    }
                    std::thread::sleep(Duration::from_millis(1));
                };
                if let Some(digest) = &file.item.digest {
                    if let Err(e) = digest.check(File::open(temp.path())?) {
                        temp.discard();
                        return Err(e);
                    }
                }
                let mut meta = file.item.meta;
                if file.item.key.is_some() {
                    let told = file.known.lock().expect("known").take();
                    let is_new = told.is_some();
                    let known = told.unwrap_or_default();
                    if file.item.late {
                        meta = known.meta_or(meta.mtime);
                    }
                    let known = s3::verify(temp.path(), file.item.size, known, file.hashes());
                    let known = known.inspect_err(|_| temp.discard())?;
                    // Otherwise, nothing was loaded and nothing is new.
                    if is_new {
                        loaded.lock().expect("loaded").push(Loaded {
                            key: file.item.key.clone(),
                            etag: file.item.validator.clone().unwrap_or_default(),
                            known,
                        });
                    }
                }
                meta.apply(temp.path(), Some(temp.file()), permissions)?;
                if fsync {
                    temp.file().sync_all()?;
                }
                pool.removal().install(temp, &file.item.target)
            };
            tasks::spawn_blocking(install).await
        };
        match result {
            Ok(Ok(())) => {
                Stats::add(&self.stats.files_transferred, 1);
                self.events.emit(Event::File(&file.item.name));
            }
            Ok(Err(e)) => self.fail(file, &e),
            Err(e) => self.fail(file, &e.into()),
        }
    }

    fn fail(&self, file: &Loading, e: &Error) {
        if !file.failed.swap(true, Relaxed) {
            self.report(&file.item.name, e);
            // Keeps on the disk what is complete.
            *file.temp.lock().expect("temp lock") = None;
        }
    }

    fn report(&self, name: &str, e: &Error) {
        self.stats.fail(&self.events, name, e);
    }

    /// Whether the work at hand has become useless.
    fn is_useless(&self, id: u64, file: &Loading) -> bool {
        let done = |(segment, _)| file.is_done(segment);
        file.failed.load(Relaxed) || self.position(id).is_some_and(done)
    }

    /// Takes back what was counted for an incomplete segment.
    fn forget(&self, a: &mut Active) {
        let bytes = std::mem::take(&mut a.bytes);
        self.stats.literal_bytes.fetch_sub(bytes, Relaxed);
        self.stats.payload_bytes.fetch_sub(bytes, Relaxed);
    }

    /// The segments that a connection still has to load.
    fn position(&self, id: u64) -> Option<(u64, u64)> {
        let q = self.queue();
        q.active.get(&id).map(|a| (a.part.from, a.part.to))
    }

    fn received(&self, id: u64, bytes: u64) {
        Stats::add(&self.stats.literal_bytes, bytes);
        Stats::add(&self.stats.payload_bytes, bytes);
        let mut q = self.queue();
        if let Some(a) = q.active.get_mut(&id) {
            a.bytes += bytes;
        }
    }

    /// Goes on to the next segment and returns it. The last one is `useful`
    /// unless someone else was faster.
    fn advance(&self, id: u64, useful: bool) -> Option<u64> {
        let mut q = self.queue();
        let a = q.active.get_mut(&id)?;
        if !useful {
            self.forget(a);
        }
        let time = a.since.elapsed().as_secs_f64();
        a.part.from += 1;
        a.since = Instant::now();
        a.bytes = 0;
        a.doubled = false;
        let next = (a.part.from < a.part.to).then_some(a.part.from);
        q.typical = match q.typical {
            0.0 => time,
            typical => 0.8 * typical + 0.2 * time,
        };
        if next.is_none() {
            q.active.remove(&id);
            drop(q);
            self.changed.notify_waiters();
        }
        next
    }

    fn release(&self, id: u64) {
        self.queue().active.remove(&id);
        self.changed.notify_waiters();
    }

    /// Which segments to ask for next.
    fn request(&self, id: u64, segment: u64) -> Option<(u64, u64)> {
        let mut q = self.queue();
        let count = match q.typical {
            0.0 => FIRST_REQUEST.div_ceil(segment),
            time => (self.source.request_time() / time).ceil() as u64,
        };
        let a = q.active.get_mut(&id)?;
        a.asked = (a.part.from + count).min(a.part.to);
        Some((a.part.from, a.asked))
    }

    /// Leaves a part to the other connections, if there are any. The caller then
    /// has to stop.
    fn leave(&self, id: u64) -> bool {
        let mut q = self.queue();
        q.refuse();
        if q.workers < 2 {
            return false;
        }
        if let Some(mut a) = q.active.remove(&id) {
            self.forget(&mut a);
            q.parts.push_front(a.part);
        }
        drop(q);
        self.changed.notify_waiters();
        true
    }
}

/// Gives up on a future when it has become useless, even if nothing happens.
async fn unless<T>(useless: impl Fn() -> bool, future: impl Future<Output = T>) -> Option<T> {
    let mut future = std::pin::pin!(future);
    while !useless() {
        if let Ok(result) = tokio::time::timeout(IDLE, future.as_mut()).await {
            return Some(result);
        }
    }
    None
}

/// One connection.
struct Link {
    pool: Arc<Pool>,
    conn: Option<Connection>,
    /// Data from the beginning of the first file on.
    first: Option<Body>,
    /// Got data.
    delivers: bool,
    /// The last request used a connection that others had used before.
    reused: bool,
}

/// A segment that is being loaded.
struct Cursor {
    segment: u64,
    /// Offset of the next byte in the file.
    pos: u64,
    end: u64,
    /// Not written yet.
    buf: Vec<u8>,
    hasher: Option<Units>,
    writing: Option<Task<Written>>,
    spare: Vec<u8>,
}

type Written = (Vec<u8>, Units, Result<()>);

impl Cursor {
    /// The last one may leave its buffers.
    fn new(file: &Loading, segment: u64, (mut buf, spare): (Vec<u8>, Vec<u8>)) -> Self {
        let (pos, len) = file.range(segment);
        buf.clear();
        buf.reserve(BUFFER.min(len as usize));
        Self {
            segment,
            pos,
            end: pos + len,
            buf,
            hasher: Some(Units::new(file.unit, pos)),
            writing: None,
            spare,
        }
    }

    /// Starts to write what has arrived, once the last write is done.
    async fn flush(&mut self, file: &Loading) -> Result<()> {
        self.written().await?;
        if self.buf.is_empty() {
            return Ok(());
        }
        let temp = file.temp().ok_or_else(|| err!("already finished"))?;
        let buf = std::mem::replace(&mut self.buf, std::mem::take(&mut self.spare));
        let mut hasher = self.hasher.take().expect("nothing is being written");
        let offset = self.pos - buf.len() as u64;
        self.writing = Some(tasks::spawn_blocking(move || {
            hasher.update(&buf);
            let result = temp.write(&buf, offset).map_err(Error::from);
            drop(temp);
            (buf, hasher, result)
        }));
        Ok(())
    }

    async fn written(&mut self) -> Result<()> {
        if let Some(writing) = self.writing.take() {
            let (mut buf, hasher, result) = writing.await?;
            buf.clear();
            self.spare = buf;
            self.hasher = Some(hasher);
            result?;
        }
        Ok(())
    }
}

impl Link {
    fn connected(&mut self) {
        let now = self.pool.connections.fetch_add(1, Relaxed) + 1;
        self.pool.peak.fetch_max(now, Relaxed);
    }

    fn disconnect(&mut self) {
        if self.conn.take().is_some() {
            self.pool.connections.fetch_sub(1, Relaxed);
        }
    }

    /// Returns `false` if this connection is not needed.
    async fn connect_early(&mut self) -> bool {
        let pool = self.pool.clone();
        let connect = pool.source.connect_early();
        let done = || pool.queue().is_finished();
        match unless(done, connect).await {
            Some(Some(Ok(conn))) => {
                self.conn = Some(conn);
                self.connected();
            }
            Some(Some(Err(e))) => {
                let mut q = pool.queue();
                if q.delivering > 0 {
                    q.workers -= 1;
                    q.refuse();
                    drop(q);
                    pool.events
                        .info(format!("continuing with one connection less: {e}"));
                    return false;
                }
            }
            Some(None) | None => {}
        }
        true
    }

    async fn reuse(&mut self, body: Body) {
        // The end may take a while, and there is nothing left to do.
        let done = self.pool.queue().is_finished();
        if done || !body.finish(self.conn.as_mut()).await {
            self.disconnect();
        }
    }

    /// Loads a part. Returns `false` if this connection is not needed any more.
    async fn load(&mut self, id: u64, file: &Arc<Loading>) -> bool {
        let pool = self.pool.clone();
        let mut failures = 0;
        let mut cursor = None;
        let mut before = 0;
        loop {
            let range = self.range(id, file, &mut cursor);
            let useless = || pool.is_useless(id, file);
            let e = match unless(useless, range).await {
                // It may also have failed for that reason.
                Some(Err(_)) | None if useless() => {
                    self.disconnect();
                    if file.failed.load(Relaxed) {
                        pool.release(id);
                        return true;
                    }
                    match pool.advance(id, false) {
                        Some(_) => continue,
                        None => return true,
                    }
                }
                Some(Ok(())) if pool.position(id).is_none() => return true,
                Some(Ok(())) => continue,
                Some(Err(Failure::File(e))) => {
                    self.disconnect();
                    pool.fail(file, &e);
                    pool.release(id);
                    return true;
                }
                Some(Err(Failure::Connection(e))) => e,
                None => continue,
            };
            self.disconnect();
            if std::mem::take(&mut self.reused) {
                continue;
            }
            let pos = cursor.as_ref().map_or(0, |c: &Cursor| c.pos);
            let progress = pos != before;
            before = pos;
            if progress {
                failures = 0;
            } else if pool.leave(id) {
                pool.events
                    .info(format!("continuing with one connection less: {e}"));
                return false;
            }
            failures += 1;
            if failures > pool.retries {
                pool.fail(file, &e);
                pool.release(id);
                return true;
            }
            tokio::time::sleep(Duration::from_millis(250 << failures.min(5))).await;
        }
    }

    /// Loads the rest of a part with one request.
    async fn range(
        &mut self,
        id: u64,
        file: &Arc<Loading>,
        cursor: &mut Option<Cursor>,
    ) -> Result<(), Failure> {
        let pool = self.pool.clone();
        let Some((from, to)) = pool.request(id, file.segment) else {
            return Ok(());
        };
        // After an interruption, it goes on in the middle of a segment.
        let mut at = match cursor.take() {
            Some(c) if c.segment == from => c,
            _ => Cursor::new(file, from, Default::default()),
        };
        let result = self.read(id, file, &mut at, to).await;
        *cursor = Some(at);
        result
    }

    async fn read(
        &mut self,
        id: u64,
        file: &Arc<Loading>,
        at: &mut Cursor,
        to: u64,
    ) -> Result<(), Failure> {
        let pool = self.pool.clone();
        let size = file.item.size;
        let (mut body, end) = match self.first.take() {
            Some(body) if at.pos == 0 => (body, FIRST_REQUEST.min(size)),
            other => {
                if other.is_some() {
                    // Nobody wants what this connection is sending.
                    self.disconnect();
                }
                let end = (to * file.segment).min(size);
                let useless = |c: &Connection| c.is_closed() || !pool.source.wants(c);
                if self.conn.as_ref().is_some_and(useless) {
                    self.disconnect();
                }
                // It may have been closed just now, which says nothing.
                self.reused = self.conn.is_some();
                if self.conn.is_none() {
                    self.conn = Some(pool.source.connect(&file.item).await?);
                    self.connected();
                }
                let conn = self.conn.as_mut().expect("connected");
                let (body, known) = pool.source.open(conn, &file.item, at.pos, end).await?;
                if known.is_some() {
                    *file.known.lock().expect("known") = known;
                }
                (body, end)
            }
        };
        let mut received = at.pos;
        loop {
            let Some(mut data) = body.next().await.map_err(Failure::Connection)? else {
                if received == end {
                    // The request ended in the middle of a segment.
                    self.reuse(body).await;
                    return Ok(());
                }
                return Err(Failure::Connection(err!(
                    "the server closed the connection"
                )));
            };
            received += data.len() as u64;
            pool.stats.down.wait(data.len()).await;
            self.reused = false;
            if !self.delivers {
                self.delivers = true;
                pool.queue().delivering += 1;
                pool.grow.notify_one();
            }
            while !data.is_empty() {
                let n = (at.end - at.pos).min(data.len() as u64) as usize;
                at.buf.extend_from_slice(&data.split_to(n));
                at.pos += n as u64;
                pool.received(id, n as u64);
                if at.buf.len() >= BUFFER {
                    at.flush(file).await.map_err(Failure::File)?;
                }
                if at.pos < at.end {
                    continue;
                }
                at.flush(file).await.map_err(Failure::File)?;
                at.written().await.map_err(Failure::File)?;
                let hashes = at.hasher.take().expect("written").finish();
                // No one may see the segment as done, but still as active here.
                let useful = !file.done[at.segment as usize].swap(true, Relaxed);
                let next = pool.advance(id, useful);
                if useful {
                    file.put_hashes(at.segment, &hashes);
                    if let Some(temp) = file.temp() {
                        temp.complete(at.segment, &merge(&hashes));
                    }
                    if file.left.fetch_sub(1, Relaxed) == 1 {
                        pool.finish(file).await;
                    }
                }
                match next {
                    Some(next) => {
                        let buf = std::mem::take(&mut at.buf);
                        let spare = std::mem::take(&mut at.spare);
                        *at = Cursor::new(file, next, (buf, spare));
                        if !self.conn.as_ref().is_none_or(|c| pool.source.wants(c)) {
                            // It goes on with another protocol.
                            self.disconnect();
                            return Ok(());
                        }
                        if received == end && data.is_empty() {
                            self.reuse(body).await;
                            return Ok(());
                        }
                    }
                    None => {
                        // Someone took over the rest of what was asked for.
                        let early = received < end || !data.is_empty();
                        if early && !body.can_stop() {
                            self.disconnect();
                        } else {
                            self.reuse(body).await;
                        }
                        return Ok(());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connections_grow_while_all_deliver() {
        let mut q = Queue {
            most: 10,
            ..Queue::default()
        };
        let mut started = Vec::new();
        for _ in 0..4 {
            started.push(q.grow());
            // The new ones have not received anything yet.
            assert_eq!(q.grow(), 0);
            q.delivering = q.workers;
        }
        assert_eq!(started, [1, 3, 6, 0]);

        q.most = 20;
        q.refusals = 1;
        assert_eq!(q.grow(), 1);
        q.delivering = q.workers;
        q.hold = Some(Instant::now() + HOLD);
        assert_eq!(q.grow(), 0);
    }
}
