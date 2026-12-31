//! From a local directory to S3.

use super::super::hash::{Hasher, Hashes, hash_file};
use super::super::payload::{Contents, Range};
use super::backup::{Backup, directory_of};
use super::blocks::{self, Match};
use super::client::{Call, DELETE_AT_ONCE, S3};
use super::known::{Cache, Started};
use super::{BULK, COPIES, Known, Object, PARTS, Place};
use super::{REQUESTS, REQUESTS_FOR_SMALL, is_large, part_size};
use crate::chunk::read_at;
use crate::err;
use crate::error::{Error, Result};
use crate::event::Event;
use crate::filter::Filter;
use crate::meta::Meta;
use crate::partial::segment;
use crate::proto::{Entry, Kind};
use crate::removal;
use crate::scan::scan_source;
use crate::session::Config;
use crate::stats::Stats;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Larger files are read again while they are sent.
const IN_MEMORY: u64 = 256 << 10;
/// Large files to look through at the same time. Each of them keeps several
/// processors busy.
const LOOK_THROUGH: usize = 4;
const IDLE: Duration = Duration::from_millis(100);
/// Expected rest of a part, in seconds, that makes it worth sending it twice.
const SLOW: f64 = 1.0;

/// Where the cache for a single object is.
pub fn scope_of_one(s3: &S3, key: &str) -> String {
    format!("{} ={key}", s3.identity())
}

/// Returns the number of requests that ran at the same time.
pub async fn upload(src: &str, place: &Place, cfg: &Config, stats: &Arc<Stats>) -> Result<usize> {
    let s3 = Arc::new(S3::new(place.clone(), cfg)?);
    let filter = Filter::new(&cfg.options)?;
    // It takes about as long as looking at the files.
    s3.connect_early(1);
    let tree = {
        let (src, filter) = (src.to_string(), filter.clone());
        tokio::task::spawn_blocking(move || scan_source(&src, &filter)).await??
    };
    for warning in &tree.warnings {
        cfg.events.warn(warning);
    }
    Stats::add(&stats.errors, tree.read_errors);
    Stats::add(&stats.files_ignored, tree.ignored);
    if tree.single_file && tree.entries.is_empty() {
        return Ok(1);
    }

    let key = place.key.trim_end_matches('/');
    let below = |rel: &str| match key {
        "" => rel.to_string(),
        key => format!("{key}/{rel}"),
    };
    let needed: usize = tree.entries.iter().map(|e| requests(e, false)).sum();
    let connect = |s3: &Arc<S3>, cache: &Cache| {
        // Without a cache, everything is probably new.
        if cache.is_empty() && !cfg.options.dry_run {
            let most = cfg.requests(REQUESTS);
            s3.connect_early(needed.min(most));
        }
    };
    // The key of a file is `prefix` and its path.
    let mut remote: HashMap<String, Object> = HashMap::new();
    let mut single = None;
    let backup;
    let prefix;
    let scope;
    let cache;
    if tree.single_file {
        let name = &tree.entries[0].path;
        let is_dir =
            key.is_empty() || place.key.ends_with('/') || s3.has_any(&format!("{key}/")).await?;
        let target = if is_dir { below(name) } else { key.to_string() };
        prefix = String::new();
        backup = Backup::new(&s3, directory_of(&target), cfg, stats)?;
        scope = scope_of_one(&s3, &target);
        cache = Cache::load(&scope);
        connect(&s3, &cache);
        if let Some((object, _)) = s3.head(&target).await? {
            remote.insert(target.clone(), object);
        }
        single = Some(target);
    } else {
        prefix = below("");
        backup = Backup::new(&s3, &prefix, cfg, stats)?;
        // Only what is below the copied directory may be deleted.
        let listed = match &tree.top {
            Some(dir) => below(&format!("{dir}/")),
            None => prefix.clone(),
        };
        scope = format!("{} {listed}", s3.identity());
        cache = Cache::load(&scope);
        connect(&s3, &cache);
        let files = tree.entries.iter().filter(|e| e.kind == Kind::File);
        let keys = files.map(|e| format!("{prefix}{}", e.path)).collect();
        let mut pages = s3.list_all(&listed, keys, false);
        while let Some(objects) = pages.recv().await {
            remote.extend(objects?.into_iter().map(|o| (o.key.clone(), o)));
        }
    }

    let full = tree.entries.iter().filter_map(|e| parent(&e.path));
    let full: HashSet<&str> = full.collect();
    let mut keep = HashSet::new();
    let mut files = VecDeque::new();
    for entry in &tree.entries {
        let key = match &single {
            Some(key) => key.clone(),
            None => format!("{prefix}{}", entry.path),
        };
        match entry.kind {
            Kind::File => {
                Stats::add(&stats.files, 1);
                Stats::add(&stats.bytes, entry.size);
                keep.insert(key.clone());
                files.push_back((key, entry.clone()));
            }
            Kind::Dir => {
                Stats::add(&stats.dirs, 1);
                // There are no directories in S3. An empty one needs a sign.
                let key = format!("{key}/");
                keep.insert(key.clone());
                if !full.contains(entry.path.as_str()) && !remote.contains_key(&key) {
                    files.push_back((key, entry.clone()));
                }
            }
            Kind::Ignored => {
                keep.insert(key);
            }
            Kind::Symlink => cfg
                .events
                .warn(format!("skipping symlink {}: S3 has none", entry.path)),
        }
    }
    stats.list_done.store(true, Relaxed);

    // What takes the longest must not be left for the end.
    let by_size = |(_, e): &(String, Entry)| std::cmp::Reverse(e.size);
    files.make_contiguous().sort_by_key(by_size);
    let requests = |(key, e): &(String, Entry)| requests(e, remote.contains_key(key));
    let useful: usize = files.iter().map(requests).sum();
    let most = cfg.requests(REQUESTS_FOR_SMALL);
    let count = useful.clamp(1, most);
    let sender = Arc::new(Sender {
        cache: Mutex::new(cache),
        base: tree.base.clone(),
        remote,
        backup,
        queue: Mutex::new(Queue {
            files,
            most_sending: cfg.requests(REQUESTS),
            most_parts: cfg.requests(PARTS),
            most_copies: cfg.requests(COPIES),
            ..Queue::default()
        }),
        changed: Notify::new(),
        s3,
        cfg: cfg.clone(),
        stats: stats.clone(),
        running: AtomicUsize::new(0),
        peak: AtomicUsize::new(1),
        typical: Mutex::default(),
    });
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..count {
        workers.spawn(sender.clone().work());
    }
    while let Some(result) = workers.join_next().await {
        result?;
    }

    if cfg.options.delete && !tree.single_file {
        if tree.read_errors > 0 {
            cfg.events
                .warn("the source could not be read completely, nothing was deleted");
        } else {
            sender.delete(&keep, &prefix, &filter).await?;
        }
    }
    let mut cache = sender.cache.lock().expect("cache");
    cache.retain(|key| keep.contains(key) || sender.remote.contains_key(key));
    if let Err(e) = cache.save() {
        cfg.events.info(format!("cannot write the cache: {e}"));
    }
    Ok(sender.peak.load(Relaxed))
}

/// How many requests at the same time are useful for a file.
fn requests(entry: &Entry, has_older: bool) -> usize {
    let most = if has_older { COPIES } else { PARTS };
    match is_large(entry.size) {
        true => entry.size.div_ceil(part_size(entry.size)).min(most as u64) as usize,
        false => 1,
    }
}

fn parent(path: &str) -> Option<&str> {
    path.rsplit_once('/').map(|(dir, _)| dir)
}

struct Sender {
    s3: Arc<S3>,
    cfg: Config,
    stats: Arc<Stats>,
    base: PathBuf,
    remote: HashMap<String, Object>,
    backup: Option<Backup>,
    cache: Mutex<Cache>,
    queue: Mutex<Queue>,
    changed: Notify,
    running: AtomicUsize,
    peak: AtomicUsize,
    /// How long a part usually takes, in seconds. 0 if that is not known.
    typical: Mutex<f64>,
}

#[derive(Default)]
struct Queue {
    files: VecDeque<(String, Entry)>,
    /// Large files of which something has to be sent.
    large: VecDeque<(String, Entry, Known)>,
    /// Those that are not small, but are sent at once.
    bulk: VecDeque<(String, Entry)>,
    parts: VecDeque<(Arc<Large>, u64)>,
    /// Parts that the storage has already, and where.
    copies: VecDeque<(Arc<Large>, u64, u64)>,
    /// Workers that do something.
    busy: usize,
    /// Those that may still add something to the others.
    preparing: usize,
    looking_through: usize,
    sending: usize,
    copying: usize,
    /// How many parts and files from `bulk` may be sent at the same time. All of
    /// them start at once: connections that join later stay slow for long.
    most_sending: usize,
    /// Those of them that may be parts.
    most_parts: usize,
    most_copies: usize,
}

impl Queue {
    fn next(&mut self) -> Option<Work> {
        if self.sending < self.most_sending {
            if self.sending < self.most_parts {
                if let Some((large, index)) = self.parts.pop_front() {
                    self.sending += 1;
                    return Some(Work::Part(large, index, None));
                }
            }
            if let Some((key, entry)) = self.bulk.pop_front() {
                self.sending += 1;
                return Some(Work::Bulk(key, entry));
            }
        }
        if self.copying < self.most_copies {
            if let Some((large, index, from)) = self.copies.pop_front() {
                self.preparing += 1;
                self.copying += 1;
                return Some(Work::Part(large, index, Some(from)));
            }
        }
        let has_enough = self.parts.len() >= PARTS || self.copies.len() >= COPIES;
        if self.looking_through < LOOK_THROUGH && !has_enough {
            if let Some((key, entry, known)) = self.large.pop_front() {
                self.preparing += 1;
                self.looking_through += 1;
                return Some(Work::Large(key, entry, known));
            }
        }
        // Small files would only slow down the others.
        let is_line_full = !(self.parts.is_empty() && self.bulk.is_empty());
        if is_line_full && self.busy - self.copying >= self.most_sending {
            return None;
        }
        let (key, entry) = self.files.pop_front()?;
        self.preparing += 1;
        Some(Work::File(key, entry))
    }

    fn is_finished(&self) -> bool {
        self.files.is_empty()
            && self.large.is_empty()
            && self.bulk.is_empty()
            && self.parts.is_empty()
            && self.copies.is_empty()
            && self.preparing == 0
    }
}

enum Work {
    File(String, Entry),
    Large(String, Entry, Known),
    Bulk(String, Entry),
    /// With the offset in the current object, if the storage is to copy it.
    Part(Arc<Large>, u64, Option<u64>),
}

/// A file that is sent in parts.
struct Large {
    key: String,
    entry: Entry,
    file: Arc<File>,
    part: u64,
    hashes: Hashes,
    upload: String,
    blocks: String,
    old_etag: String,
    etags: Mutex<Vec<Option<String>>>,
    left: AtomicUsize,
    failed: AtomicBool,
    started: Mutex<Started>,
}

impl Sender {
    async fn work(self: Arc<Self>) {
        while let Some(work) = self.take().await {
            let now = self.running.fetch_add(1, Relaxed) + 1;
            self.peak.fetch_max(now, Relaxed);
            let is_large = matches!(work, Work::Large(..));
            let is_sending = matches!(work, Work::Bulk(..) | Work::Part(_, _, None));
            let is_copying = matches!(work, Work::Part(_, _, Some(_)));
            self.do_it(work).await;
            self.running.fetch_sub(1, Relaxed);
            let mut q = self.queue.lock().expect("queue");
            q.busy -= 1;
            q.preparing -= usize::from(!is_sending);
            q.sending -= usize::from(is_sending);
            q.copying -= usize::from(is_copying);
            q.looking_through -= usize::from(is_large);
            drop(q);
            self.changed.notify_waiters();
        }
    }

    async fn do_it(&self, work: Work) {
        let (name, result) = match work {
            Work::File(key, entry) => (entry.path.clone(), self.file(key, entry).await),
            Work::Large(key, entry, known) => {
                (entry.path.clone(), self.large(key, entry, known).await)
            }
            Work::Bulk(key, entry) => {
                let result = self.at_once(key, &entry).await;
                (entry.path, result)
            }
            Work::Part(large, ..) if large.failed.load(Relaxed) => return,
            Work::Part(large, index, from) => {
                let result = self.part(&large, index, from).await;
                if result.is_err() && large.failed.swap(true, Relaxed) {
                    return;
                }
                (large.entry.path.clone(), result)
            }
        };
        if let Err(e) = result {
            self.report(&name, &e);
        }
    }

    async fn take(&self) -> Option<Work> {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            {
                let mut q = self.queue.lock().expect("queue");
                if let Some(work) = q.next() {
                    q.busy += 1;
                    return Some(work);
                }
                if q.is_finished() {
                    return None;
                }
            }
            let _ = tokio::time::timeout(IDLE, changed).await;
        }
    }

    fn report(&self, name: &str, e: &Error) {
        Stats::add(&self.stats.errors, 1);
        self.cfg.events.warn(format!("{name}: {e}"));
    }

    fn sent(&self, name: &str) {
        Stats::add(&self.stats.files_transferred, 1);
        self.cfg.events.emit(Event::File(name));
    }

    /// Sends a file if the object is not the same.
    async fn file(&self, key: String, entry: Entry) -> Result<()> {
        let dry_run = self.cfg.options.dry_run;
        if entry.kind == Kind::Dir {
            if !dry_run {
                self.put(&key, &entry, Contents::default(), Known::default())
                    .await?;
            }
            return Ok(());
        }
        let path = self.base.join(&entry.path);
        let old = self.remote.get(&key);
        let mut known = Known::default();
        if let Some(old) = old {
            let cached = self
                .cache
                .lock()
                .expect("cache")
                .get(&key, &old.etag)
                .cloned();
            let ask = old.size == entry.size || is_large(old.size);
            known = match cached {
                Some(known) => known,
                None if ask => {
                    let known = match self.s3.head(&key).await? {
                        Some((_, known)) => known,
                        None => Known::default(),
                    };
                    let mut cache = self.cache.lock().expect("cache");
                    cache.put(&key, &old.etag, known.clone());
                    known
                }
                None => known,
            };
            if old.size == entry.size && self.is_same(&path, &entry, old, &known).await? {
                Stats::add(&self.stats.files_unchanged, 1);
                return Ok(());
            }
        }
        if dry_run {
            self.sent(&entry.path);
            return Ok(());
        }
        Stats::add(&self.stats.files_planned, 1);
        Stats::add(&self.stats.bytes_planned, entry.size);
        if is_large(entry.size) {
            let mut q = self.queue.lock().expect("queue");
            q.large.push_back((key, entry, known));
            return Ok(());
        }
        if entry.size > BULK {
            let mut q = self.queue.lock().expect("queue");
            q.bulk.push_back((key, entry));
            return Ok(());
        }
        self.at_once(key, &entry).await
    }

    /// Sends a whole file with one request.
    async fn at_once(&self, key: String, entry: &Entry) -> Result<()> {
        let path = self.base.join(&entry.path);
        let size = entry.size;
        let read = tokio::task::spawn_blocking(move || contents(File::open(path)?, size));
        let (data, hash) = read.await??;
        let known = Known {
            hash: Some(hash),
            ..Known::default()
        };
        let data = data.counted(&self.stats);
        self.keep_old(&key).await?;
        self.put(&key, entry, data, known).await?;
        self.sent(&entry.path);
        Ok(())
    }

    async fn is_same(
        &self,
        path: &Path,
        entry: &Entry,
        old: &Object,
        known: &Known,
    ) -> Result<bool> {
        if self.cfg.options.checksum {
            let Some(hash) = known.hash else {
                return Ok(false);
            };
            let hashes = hash_path(path.to_path_buf(), entry.size).await?;
            return Ok(hashes.whole == hash);
        }
        Ok(match &known.meta {
            Some(meta) => (meta.mtime - entry.meta.mtime).abs() < 1_000,
            // Stored by something else: it is current if it is newer.
            None => old.modified >= entry.meta.mtime,
        })
    }

    fn known(&self, entry: &Entry, known: Known) -> Known {
        let mut meta = entry.meta;
        if !self.cfg.options.preserve_perms {
            meta = Meta {
                mode: 0,
                attributes: None,
                ..meta
            };
        }
        Known {
            meta: Some(meta),
            ..known
        }
    }

    async fn put(&self, key: &str, entry: &Entry, body: Contents, known: Known) -> Result<()> {
        let known = self.known(entry, known);
        let mut call = Call::new("PUT", key);
        call.headers = known.to_headers();
        call.headers.push(content_type(key));
        call.body = body;
        let etag = self.s3.call(call).await?.etag()?;
        self.cache.lock().expect("cache").put(key, &etag, known);
        Ok(())
    }

    /// Starts to send a large file. Its parts are sent by everyone.
    async fn large(&self, key: String, entry: Entry, known: Known) -> Result<()> {
        let path = self.base.join(&entry.path);
        let file = Arc::new(tokio::task::spawn_blocking(move || File::open(path)).await??);
        let old = self.remote.get(&key);
        let part = part_size(entry.size);
        let (hashes, blocks) = {
            let (file, size) = (file.clone(), entry.size);
            let work = move || blocks::describe(&file, size, part);
            tokio::task::spawn_blocking(work).await??
        };
        let count = hashes.parts.len();
        let same = old.is_some_and(|o| o.size == entry.size) && known.hash == Some(hashes.whole);
        let comparable = old.is_some_and(|o| part_size(o.size) == part);
        let is_there = |i| same || comparable && known.parts.get(i) == Some(&hashes.parts[i]);
        let offset = |i| i as u64 * part;
        let mut old_parts: Vec<_> = (0..count)
            .map(|i| is_there(i).then_some(offset(i)))
            .collect();
        let search = old.filter(|_| old_parts.contains(&None) && !self.cfg.options.whole_file);
        let matches = match search.map(|old| old.size) {
            Some(old) => {
                let (file, size) = (file.clone(), entry.size);
                let work = move || blocks::search(&file, size, &known.blocks, old);
                tokio::task::spawn_blocking(work).await??
            }
            None => Vec::new(),
        };
        for (i, place) in old_parts.iter_mut().enumerate() {
            let (offset, len) = segment(entry.size, part, i as u64);
            let covers = |m: &&Match| m.file <= offset && offset + len <= m.file + m.len;
            let found = matches.iter().find(covers);
            *place = place.or(found.map(|m| m.object + (offset - m.file)));
        }

        let mut started = Started::load(&self.s3.identity(), &key);
        let mut etags = vec![None; count];
        let mut upload = None;
        if let Some((id, hash)) = started.upload.clone() {
            if hash == hashes.whole {
                if let Some(parts) = self.s3.uploaded(&key, &id, entry.size, part).await? {
                    for (index, etag) in parts {
                        etags[index] = Some(etag);
                    }
                    upload = Some(id);
                }
            } else {
                // The storage would keep, and charge for, its parts forever.
                self.s3.abort(&key, &id).await;
            }
        }
        let upload = match upload {
            Some(id) => id,
            None => {
                started.forget();
                let known = Known {
                    hash: Some(hashes.whole),
                    blocks: blocks.clone(),
                    ..Known::default()
                };
                let mut headers = self.known(&entry, known).to_headers();
                headers.push(content_type(&key));
                let id = self.s3.start_upload(&key, headers).await?;
                if let Err(e) = started.save(&id, hashes.whole) {
                    self.cfg.events.info(format!("cannot write the cache: {e}"));
                }
                id
            }
        };
        let missing: Vec<_> = (0..count).filter(|i| etags[*i].is_none()).collect();
        for i in (0..count).filter(|i| etags[*i].is_some()) {
            let (_, len) = segment(entry.size, part, i as u64);
            Stats::add(&self.stats.matched_bytes, len);
        }
        let large = Arc::new(Large {
            file,
            key,
            entry,
            part,
            hashes,
            upload,
            blocks,
            old_etag: old.map_or(String::new(), |o| o.etag.clone()),
            etags: Mutex::new(etags),
            left: AtomicUsize::new(missing.len()),
            failed: AtomicBool::new(false),
            started: Mutex::new(started),
        });
        if missing.is_empty() {
            return self.complete(&large).await;
        }
        let mut q = self.queue.lock().expect("queue");
        for i in missing {
            let (large, index) = (large.clone(), i as u64);
            match old_parts[i] {
                Some(from) => q.copies.push_back((large, index, from)),
                None => q.parts.push_back((large, index)),
            }
        }
        Ok(())
    }

    async fn part(&self, large: &Arc<Large>, index: u64, from: Option<u64>) -> Result<()> {
        let (_, len) = segment(large.entry.size, large.part, index);
        let etag = match from {
            Some(from) => {
                let Ok(etag) = self.copy(large, index, from, len).await else {
                    // Not every storage can do that.
                    let mut q = self.queue.lock().expect("queue");
                    q.parts.push_back((large.clone(), index));
                    return Ok(());
                };
                Stats::add(&self.stats.matched_bytes, len);
                etag
            }
            None => self.send(large, index, len).await?,
        };
        large.etags.lock().expect("etags")[index as usize] = Some(etag);
        if large.left.fetch_sub(1, Relaxed) == 1 {
            self.complete(large).await?;
        }
        Ok(())
    }

    async fn send(&self, large: &Arc<Large>, index: u64, len: u64) -> Result<String> {
        let start = Instant::now();
        let taken = [Arc::default(), Arc::default()];
        let mut first = Box::pin(self.send_once(large, index, &taken[0]));
        let done = loop {
            if let Ok(done) = tokio::time::timeout(IDLE, first.as_mut()).await {
                break done;
            }
            if self.is_stuck(start, taken[0].load(Relaxed), len) {
                // The connection of a part that is done already is faster.
                let second = Box::pin(self.send_once(large, index, &taken[1]));
                break self.race(large, index, first, second, &taken, len).await;
            }
        };
        let time = start.elapsed().as_secs_f64();
        let mut typical = self.typical.lock().expect("typical");
        *typical = match *typical {
            0.0 => time,
            typical => 0.8 * typical + 0.2 * time,
        };
        done
    }

    /// Whether everyone waits for a part that takes much longer than others.
    fn is_stuck(&self, start: Instant, taken: u64, len: u64) -> bool {
        let is_last = {
            let q = self.queue.lock().expect("queue");
            q.parts.is_empty() && q.copies.is_empty() && q.bulk.is_empty() && q.large.is_empty()
        };
        let typical = *self.typical.lock().expect("typical");
        let time = start.elapsed().as_secs_f64();
        let rest = (len - taken.min(len)) as f64 * time / taken.max(1) as f64;
        let is_limited = self.cfg.options.bwlimit.is_some();
        is_last && !is_limited && typical > 0.0 && time > typical && rest > SLOW.max(1.2 * typical)
    }

    /// Takes the answer of the faster one of two requests for the same part.
    async fn race(
        &self,
        large: &Large,
        index: u64,
        first: impl Future<Output = Result<String>>,
        second: impl Future<Output = Result<String>>,
        taken: &[Arc<AtomicU64>; 2],
        len: u64,
    ) -> Result<String> {
        let (mut first, mut second) = (std::pin::pin!(first), std::pin::pin!(second));
        let (which, done) = std::future::poll_fn(|cx| {
            if let Poll::Ready(done) = first.as_mut().poll(cx) {
                return Poll::Ready((0, done));
            }
            second.as_mut().poll(cx).map(|done| (1, done))
        })
        .await;
        let is_incomplete = taken[1 - which].load(Relaxed) < len;
        if done.is_ok() && is_incomplete {
            // The storage will never have all of the other one.
            return done;
        }
        let other = match which {
            0 => second.await,
            _ => first.await,
        };
        if done.is_ok() && other.is_ok() {
            // It was sent twice, but it is only once in the file.
            self.stats.literal_bytes.fetch_sub(len, Relaxed);
        }
        match (done, other) {
            (Ok(a), Ok(b)) if a != b => {
                // Which one was the last there? Only encrypted parts differ.
                let part = large.part;
                let there = self
                    .s3
                    .uploaded(&large.key, &large.upload, large.entry.size, part);
                let there = there.await?.unwrap_or_default();
                let found = there.into_iter().find(|(i, _)| *i as u64 == index);
                let found = found.map(|(_, etag)| etag);
                found.ok_or_else(|| err!("the storage has lost a part"))
            }
            (Ok(etag), _) | (Err(_), Ok(etag)) => Ok(etag),
            (Err(e), Err(_)) => Err(e),
        }
    }

    async fn send_once(
        &self,
        large: &Arc<Large>,
        index: u64,
        taken: &Arc<AtomicU64>,
    ) -> Result<String> {
        let (offset, len) = segment(large.entry.size, large.part, index);
        let number = (index + 1).to_string();
        let query = [("partNumber", &number[..]), ("uploadId", &large.upload)];
        let mut call = Call::new("PUT", &large.key);
        call.query = &query;
        call.body = Contents::file(Range {
            file: large.file.clone(),
            offset,
            len,
            hash: large.hashes.parts[index as usize],
            is_part: true,
        })
        .counted(&self.stats)
        .watched(taken);
        self.s3.call(call).await?.etag()
    }

    /// Has the storage copy a part from the current object, where it is at `offset`.
    async fn copy(&self, large: &Large, index: u64, offset: u64, len: u64) -> Result<String> {
        let number = (index + 1).to_string();
        let query = [("partNumber", &number[..]), ("uploadId", &large.upload)];
        let mut call = Call::new("PUT", &large.key);
        call.query = &query;
        let source = format!("{}/{}", self.s3.place.bucket, large.key);
        let mut add = |name: &str, value: String| call.headers.push((name.into(), value));
        add("x-amz-copy-source", super::auth::encode(&source, true));
        add(
            "x-amz-copy-source-range",
            format!("bytes={offset}-{}", offset + len - 1),
        );
        add(
            "x-amz-copy-source-if-match",
            format!("\"{}\"", large.old_etag),
        );
        self.s3.call(call).await?.etag_of_copy()
    }

    /// Whatever is at a place now is about to be replaced.
    async fn keep_old(&self, key: &str) -> Result<()> {
        match (&self.backup, self.remote.get(key)) {
            (Some(backup), Some(old)) => backup.keep(old).await,
            _ => Ok(()),
        }
    }

    async fn complete(&self, large: &Large) -> Result<()> {
        self.keep_old(&large.key).await?;
        let etags: Vec<_> = {
            let etags = large.etags.lock().expect("etags");
            etags.iter().flatten().cloned().collect()
        };
        let etag = self
            .s3
            .complete_upload(&large.key, &large.upload, &etags)
            .await?;
        large.started.lock().expect("started").forget();
        if let Some(etag) = etag {
            let known = Known {
                meta: None,
                hash: Some(large.hashes.whole),
                parts: large.hashes.parts.clone(),
                blocks: large.blocks.clone(),
            };
            let known = self.known(&large.entry, known);
            let mut cache = self.cache.lock().expect("cache");
            cache.put(&large.key, &etag, known);
        }
        self.sent(&large.entry.path);
        Ok(())
    }

    /// Deletes the objects that are not in the source.
    async fn delete(&self, keep: &HashSet<String>, prefix: &str, filter: &Filter) -> Result<()> {
        let rel = |key: &str| key.strip_prefix(prefix).unwrap_or(key).to_string();
        let unwanted = |key: &str| {
            let rel = rel(key);
            // The directory that everything is copied to.
            rel.trim_end_matches('/').is_empty() || filter.excludes_below(&rel)
        };
        let mut extra: Vec<_> = self
            .remote
            .keys()
            .filter(|key| !keep.contains(*key) && !unwanted(key))
            .cloned()
            .collect();
        extra.sort();
        if filter.has_times() {
            let objects = extra.iter().filter_map(|key| self.remote.get(key));
            let wanted = self
                .s3
                .with_time(objects.cloned().collect(), filter)
                .await?;
            extra.retain(|key| wanted.contains(key));
        }
        if let Some(most) = self.cfg.options.max_delete {
            let files = extra.iter().filter(|key| !key.ends_with('/')).count() as u64;
            if files > most {
                let e = removal::too_many(files, most);
                removal::skip(&e, &self.stats, &self.cfg.events);
                return Ok(());
            }
        }
        for batch in extra.chunks(DELETE_AT_ONCE) {
            let mut failed = HashMap::new();
            if !self.cfg.options.dry_run {
                if let Some(backup) = &self.backup {
                    let objects = batch.iter().filter_map(|key| self.remote.get(key));
                    failed = backup.keep_all(objects.cloned().collect()).await?;
                }
                let kept = batch.iter().filter(|key| !failed.contains_key(*key));
                let kept: Vec<_> = kept.cloned().collect();
                for (key, message) in self.s3.delete(&kept).await? {
                    failed.insert(key, err!("{message}"));
                }
            }
            for (key, e) in &failed {
                Stats::add(&self.stats.errors, 1);
                let events = &self.cfg.events;
                events.warn(format!("cannot delete {}: {e}", rel(key)));
            }
            for key in batch.iter().filter(|key| !failed.contains_key(*key)) {
                Stats::add(&self.stats.files_deleted, 1);
                self.cfg.events.emit(Event::Deleted(&rel(key)));
            }
        }
        Ok(())
    }
}

async fn hash_path(path: PathBuf, size: u64) -> Result<Hashes> {
    let work = move || hash_file(&File::open(path)?, size, part_size(size));
    tokio::task::spawn_blocking(work).await?
}

/// What to send of a small file, and its hash.
fn contents(file: File, size: u64) -> Result<(Contents, [u8; 32])> {
    let mut buf = vec![0; size.min(IN_MEMORY) as usize];
    let mut hasher = Hasher::new(None);
    let mut done = 0;
    while done < size {
        let n = (size - done).min(IN_MEMORY) as usize;
        read_at(&file, &mut buf[..n], done)?;
        hasher.update(&buf[..n]);
        done += n as u64;
    }
    let hash = hasher.finish();
    if size <= IN_MEMORY {
        return Ok((buf.into(), hash));
    }
    let range = Range {
        file: Arc::new(file),
        offset: 0,
        len: size,
        hash,
        is_part: false,
    };
    Ok((Contents::file(range), hash))
}

/// Browsers go by this when they get an object directly.
fn content_type(key: &str) -> (String, String) {
    let extension = key
        .rsplit('/')
        .next()
        .and_then(|name| name.rsplit_once('.'));
    let extension = extension.map(|(_, e)| e.to_ascii_lowercase());
    let value = match extension.as_deref().unwrap_or_default() {
        "html" | "htm" => "text/html",
        "css" => "text/css",
        "js" | "mjs" => "text/javascript",
        "json" => "application/json",
        "txt" | "log" => "text/plain",
        "csv" => "text/csv",
        "xml" => "application/xml",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "gz" | "tgz" => "application/gzip",
        "wasm" => "application/wasm",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "svg" => "image/svg+xml",
        "ico" => "image/x-icon",
        "mp3" => "audio/mpeg",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    };
    ("content-type".into(), value.into())
}
