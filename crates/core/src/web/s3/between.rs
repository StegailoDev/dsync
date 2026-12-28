//! From S3 to S3, in one direction or in both.
//!
//! Within one storage, the storage copies the objects itself. Otherwise, or if
//! the keys for one bucket do not open the other one, the contents go through
//! this computer.

use super::super::hash::{hash_of_part, whole_of};
use super::super::http::{both, parse_date};
use super::client::{Call, DELETE_AT_ONCE, Passed, S3};
use super::known::Started;
use super::pair::{Action, Pair, Rules, Tags};
use super::{BULK, HASH, Known, MTIME, Object, PARTS, Place, REQUESTS, REQUESTS_FOR_SMALL};
use super::{for_all, is_large, part_size, seconds};
use crate::error::{Error, Result};
use crate::event::Event;
use crate::filter::Filter;
use crate::partial::segment;
use crate::session::Config;
use crate::stats::Stats;
use crate::wire::unhex;
use crate::{ErrorKind, err, misuse};
use bytes::Bytes;
use hyper::HeaderMap;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use tokio::sync::{Semaphore, SemaphorePermit};

/// Memory for the contents of objects, in KiB.
const MEMORY: usize = 256 << 10;
/// Larger objects are copied in parts by the storage, too.
const COPY_AT_ONCE: u64 = 256 << 20;
/// Large objects at the same time.
const LARGE_AT_ONCE: usize = 4;
/// `ETag` of the object that this one is a copy of. That of a copy may differ.
const COPY_OF: &str = "x-amz-meta-dsync-etag";
/// What a copy has in common with the original, besides `x-amz-meta-*`.
const KEPT: [&str; 6] = [
    "content-type",
    "content-encoding",
    "content-language",
    "content-disposition",
    "cache-control",
    "expires",
];

struct Side {
    s3: Arc<S3>,
    /// In front of the path, which may be empty for a single object.
    prefix: String,
}

impl Side {
    fn key(&self, path: &str) -> String {
        format!("{}{path}", self.prefix)
    }

    fn place(&self) -> String {
        format!("{}/{}", self.s3.identity(), self.prefix)
    }
}

type Listing = BTreeMap<String, Object>;

struct Copier {
    sides: [Side; 2],
    cfg: Config,
    stats: Arc<Stats>,
    two_way: bool,
    /// The storage can copy from one side to the other.
    direct: AtomicBool,
    requests: Semaphore,
    memory: Semaphore,
    /// For objects that are not small and go through this computer.
    bulk: Semaphore,
    running: AtomicUsize,
    peak: AtomicUsize,
    /// The new `ETag`s of what was copied, by path.
    copied: Mutex<Vec<(String, Tags)>>,
}

/// Returns the number of requests that ran at the same time.
pub async fn between(src: &Place, dst: &Place, cfg: &Config, stats: &Arc<Stats>) -> Result<usize> {
    let rules = Rules {
        two_way: cfg.two_way,
        delete: cfg.options.delete,
        ignore_existing: cfg.ignore_existing,
        prefer: cfg.prefer,
    };
    if rules.two_way && rules.ignore_existing {
        misuse!("--ignore-existing does not go together with --two-way");
    }
    if rules.two_way {
        crate::watch::no_times(cfg)?;
    }
    if rules.prefer.is_some() && !rules.two_way {
        misuse!("--prefer is for --two-way");
    }
    let stores = [
        S3::new(src.clone(), &for_source(cfg))?,
        S3::new(dst.clone(), cfg)?,
    ];
    let (prefixes, single) = resolve(&stores, src, dst, rules.two_way).await?;
    let same_storage = stores[0].same_storage(&stores[1]);
    if same_storage && src.bucket == dst.bucket {
        let [a, b] = &prefixes;
        let nested = single.is_none() && (a.starts_with(b.as_str()) || b.starts_with(a.as_str()));
        if a == b || nested {
            misuse!("one of the places is inside the other one");
        }
    }
    let [a, b] = stores;
    let [prefix_a, prefix_b] = prefixes;
    let copier = Arc::new(Copier {
        sides: [
            Side {
                s3: Arc::new(a),
                prefix: prefix_a,
            },
            Side {
                s3: Arc::new(b),
                prefix: prefix_b,
            },
        ],
        cfg: cfg.clone(),
        stats: stats.clone(),
        two_way: rules.two_way,
        direct: AtomicBool::new(same_storage),
        requests: Semaphore::new(cfg.web_connections.unwrap_or(REQUESTS_FOR_SMALL)),
        memory: Semaphore::new(MEMORY),
        bulk: Semaphore::new(REQUESTS),
        running: AtomicUsize::new(0),
        peak: AtomicUsize::new(1),
        copied: Mutex::default(),
    });
    let is_single = single.is_some();
    let listings = match single {
        Some(objects) => objects.map(|o| o.into_iter().map(|o| (String::new(), o)).collect()),
        None => {
            let (a, b) = both(copier.list(0), copier.list(1)).await;
            [a?, b?]
        }
    };
    if !is_single && listings[0].is_empty() && !rules.two_way && !copier.sides[0].prefix.is_empty()
    {
        let prefix = &copier.sides[0].prefix;
        return Err(
            err!("there is nothing at s3://{}/{prefix}", src.bucket).of(ErrorKind::NotFound)
        );
    }
    copier.run(listings, rules).await?;
    Ok(copier.peak.load(Relaxed))
}

/// The settings for the first place, if it has its own.
fn for_source(cfg: &Config) -> Config {
    let mut out = cfg.clone();
    if let Some(profile) = &cfg.s3_source_profile {
        out.s3_profile = Some(profile.clone());
        (out.s3_endpoint, out.s3_region) = (None, None);
        out.s3_keys = Default::default();
    }
    if let Some(endpoint) = &cfg.s3_source_endpoint {
        out.s3_endpoint = Some(endpoint.clone());
        out.s3_region = None;
    }
    if !cfg.s3_source_keys.is_empty() {
        out.s3_keys = cfg.s3_source_keys.clone();
    }
    if let Some(region) = &cfg.s3_source_region {
        out.s3_region = Some(region.clone());
    }
    out
}

/// What is in front of the paths on both sides, and the objects if it is about a
/// single one.
async fn resolve(
    stores: &[S3; 2],
    src: &Place,
    dst: &Place,
    two_way: bool,
) -> Result<([String; 2], Option<[Option<Object>; 2]>)> {
    let directory = |key: &str| match key.trim_end_matches('/') {
        "" => String::new(),
        key => format!("{key}/"),
    };
    let whole = src.key.is_empty() || src.key.ends_with('/');
    if whole || two_way {
        return Ok(([directory(&src.key), directory(&dst.key)], None));
    }
    // As with rsync, the directory itself is copied, too.
    let name = src.key.rsplit('/').next().unwrap_or_default();
    let inside = format!("{}{name}", directory(&dst.key));
    let Some((object, _)) = stores[0].head(&src.key).await? else {
        return Ok(([directory(&src.key), directory(&inside)], None));
    };
    let is_dir = dst.key.is_empty()
        || dst.key.ends_with('/')
        || stores[1].has_any(&directory(&dst.key)).await?;
    let target = if is_dir { inside } else { dst.key.clone() };
    let old = stores[1].head(&target).await?.map(|(object, _)| object);
    Ok(([src.key.clone(), target], Some([Some(object), old])))
}

/// Something to copy from side `from` to the other one.
struct Task {
    from: usize,
    path: String,
    object: Object,
}

/// A large object that is being copied in parts.
struct Large {
    task: Task,
    key: String,
    source: Object,
    part: u64,
    upload: String,
    direct: bool,
    etags: Mutex<Vec<Option<String>>>,
    hashes: Mutex<Vec<Option<[u8; 32]>>>,
}

impl Copier {
    async fn list(&self, side: usize) -> Result<Listing> {
        let Side { s3, prefix } = &self.sides[side];
        let mut out = Listing::new();
        // What is missing may be deleted from the other side, or not be copied.
        let mut pages = s3.list_all(prefix, Vec::new(), true);
        while let Some(objects) = pages.recv().await {
            for object in objects? {
                let path = object.key.strip_prefix(prefix.as_str());
                // The directory itself may have an object, too.
                if let Some(path) = path.filter(|p| !p.is_empty()) {
                    out.insert(path.to_string(), object);
                }
            }
        }
        Ok(out)
    }

    /// For the user.
    fn name(&self, from: usize, path: &str) -> String {
        let path = match path {
            "" => self.sides[1].prefix.rsplit('/').next().unwrap_or_default(),
            path => path,
        };
        match (self.two_way, from) {
            (false, _) => path.to_string(),
            (true, 0) => format!("-> {path}"),
            (true, _) => format!("<- {path}"),
        }
    }

    fn report(&self, name: &str, e: &Error) {
        Stats::add(&self.stats.errors, 1);
        self.cfg.events.warn(format!("{name}: {e}"));
    }

    async fn run(self: &Arc<Self>, listings: [Listing; 2], rules: Rules) -> Result<()> {
        let filter = Filter::new(&self.cfg.options)?;
        let mut pair = Pair::load([&self.sides[0].place(), &self.sides[1].place()]);
        for side in 0..2 {
            // More likely a mistake than what everyone wants to have deleted.
            let emptied = listings[side].is_empty() && !pair.synced.is_empty();
            if rules.two_way && emptied && !rules.delete && !listings[1 - side].is_empty() {
                let e = err!(
                    "s3://{}/{} is empty, but was not after the last sync; stopped so that nothing \
                     is deleted from the other side",
                    self.sides[side].s3.place.bucket,
                    self.sides[side].prefix
                );
                return Err(e
                    .of(ErrorKind::Conflict)
                    .hint("add --delete to delete everything there, too"));
            }
        }

        let paths: BTreeSet<&String> = listings.iter().flat_map(|l| l.keys()).collect();
        let mut tasks = Vec::new();
        let mut deletes: [Vec<String>; 2] = Default::default();
        let mut compare = Vec::new();
        for path in paths {
            if !path.is_empty() && filter.excludes_below(path) {
                Stats::add(&self.stats.files_ignored, 1);
                continue;
            }
            let now = [0, 1].map(|side| listings[side].get(path));
            let size = now[0].or(now[1]).map_or(0, |o| o.size);
            Stats::add(&self.stats.files, 1);
            Stats::add(&self.stats.bytes, size);
            let tags = now.map(|o| o.map(|o| o.etag.as_str()));
            match rules.action(tags, pair.synced.get(path)) {
                Action::Copy(from) => tasks.extend(now[from].map(|object| Task {
                    from,
                    path: path.clone(),
                    object: object.clone(),
                })),
                Action::Delete(side) => deletes[side].push(path.clone()),
                Action::Compare => {
                    if let [Some(a), Some(b)] = now {
                        compare.push((path.clone(), [a.clone(), b.clone()]));
                    }
                }
                Action::Nothing | Action::Conflict => {
                    Stats::add(&self.stats.files_unchanged, 1);
                }
            }
        }

        if filter.has_times() {
            let mut objects: Vec<Object> = tasks.iter().map(|t| t.object.clone()).collect();
            objects.extend(compare.iter().map(|(_, [a, _])| a.clone()));
            let all = objects.len();
            let bytes: u64 = objects.iter().map(|o| o.size).sum();
            let wanted = self.sides[0].s3.with_time(objects, &filter).await?;
            tasks.retain(|t| wanted.contains(&t.object.key));
            compare.retain(|(_, [a, _])| wanted.contains(&a.key));
            let left = tasks.iter().map(|t| &t.object);
            let left = left.chain(compare.iter().map(|(_, [a, _])| a));
            let ignored = (all - tasks.len() - compare.len()) as u64;
            Stats::add(&self.stats.files_ignored, ignored);
            self.stats.files.fetch_sub(ignored, Relaxed);
            let bytes = bytes - left.map(|o| o.size).sum::<u64>();
            self.stats.bytes.fetch_sub(bytes, Relaxed);

            // What only the destination has is older or newer, too.
            let object = |path: &String| listings[1].get(path).cloned();
            let extra = deletes[1].iter().filter_map(object).collect();
            let wanted = self.sides[1].s3.with_time(extra, &filter).await?;
            deletes[1].retain(|path| object(path).is_some_and(|o| wanted.contains(&o.key)));
        }

        let copier = self.clone();
        let compared = for_all(compare, REQUESTS_FOR_SMALL, move |(path, objects)| {
            let copier = copier.clone();
            async move {
                let same = copier.is_same(&objects).await;
                (path, objects, same)
            }
        });
        let mut agreed = Vec::new();
        for (path, objects, same) in compared.await? {
            let tags = [0, 1].map(|side| objects[side].etag.clone());
            if same? {
                Stats::add(&self.stats.files_unchanged, 1);
                agreed.push((path, tags));
                continue;
            }
            let now = [tags[0].as_str(), tags[1].as_str()];
            let modified = [objects[0].modified, objects[1].modified];
            match rules.different(now, pair.synced.get(&path), modified) {
                Action::Copy(from) => {
                    let [a, b] = objects;
                    let object = if from == 0 { a } else { b };
                    tasks.push(Task { from, path, object });
                }
                _ => {
                    Stats::add(&self.stats.errors, 1);
                    self.cfg.events.warn(format!(
                        "{path}: changed on both sides, nothing was copied (see --prefer)"
                    ));
                }
            }
        }
        for task in &tasks {
            Stats::add(&self.stats.files_planned, 1);
            Stats::add(&self.stats.bytes_planned, task.object.size);
        }
        self.stats.list_done.store(true, Relaxed);
        if self.cfg.options.dry_run {
            for task in &tasks {
                let name = self.name(task.from, &task.path);
                Stats::add(&self.stats.files_transferred, 1);
                Stats::add(&self.stats.files_to_src, task.from as u64);
                self.cfg.events.emit(Event::File(&name));
            }
            for (side, paths) in deletes.iter().enumerate() {
                for path in paths {
                    let name = self.name(1 - side, path);
                    Stats::add(&self.stats.files_deleted, 1);
                    self.cfg.events.emit(Event::Deleted(&name));
                }
            }
            return Ok(());
        }

        // What takes the longest must not be left for the end.
        tasks.sort_by_key(|t| std::cmp::Reverse(t.object.size));
        let (large, small): (Vec<_>, Vec<_>) =
            tasks.into_iter().partition(|t| is_large(t.object.size));
        let work = |task: Task| {
            let copier = self.clone();
            async move {
                let name = copier.name(task.from, &task.path);
                let to_src = task.from as u64;
                match Box::pin(copier.copy(task)).await {
                    Ok(()) => {
                        Stats::add(&copier.stats.files_transferred, 1);
                        Stats::add(&copier.stats.files_to_src, to_src);
                        copier.cfg.events.emit(Event::File(&name));
                    }
                    Err(e) => copier.report(&name, &e),
                }
            }
        };
        let (a, b) = both(
            for_all(small, REQUESTS_FOR_SMALL, work),
            for_all(large, LARGE_AT_ONCE, work),
        )
        .await;
        a?;
        b?;

        let mut deleted = HashSet::new();
        for (side, paths) in deletes.iter().enumerate() {
            self.delete(side, paths, &mut deleted).await?;
        }

        // What failed or is in conflict stays as it was after the last sync.
        pair.synced.extend(agreed);
        let copied: HashMap<_, _> = {
            let mut copied = self.copied.lock().expect("copied");
            copied.drain(..).collect()
        };
        pair.synced.retain(|path, _| {
            match listings.iter().filter(|l| l.contains_key(path)).count() {
                0 => false,
                // Nobody has decided yet that it is to be deleted.
                1 if !rules.two_way => false,
                _ => !deleted.contains(path),
            }
        });
        pair.synced.extend(copied);
        if let Err(e) = pair.save() {
            self.cfg.events.warn(format!(
                "cannot remember what was synchronized, so deletions will not be noticed: {e}"
            ));
        }
        Ok(())
    }

    async fn is_same(&self, objects: &[Object; 2]) -> Result<bool> {
        let [a, b] = objects;
        if a.size != b.size {
            return Ok(false);
        }
        if a.etag == b.etag && !a.etag.is_empty() {
            return Ok(true);
        }
        let (x, y) = both(self.headers(0, &a.key), self.headers(1, &b.key)).await;
        let (Some((_, x)), Some((_, y))) = (x?, y?) else {
            // Gone in the meantime. Copying will tell.
            return Ok(false);
        };
        let copy_of = |headers: &HeaderMap, etag: &str| {
            let from = headers.get(COPY_OF).and_then(|v| v.to_str().ok());
            from == Some(etag) && !etag.is_empty()
        };
        if copy_of(&x, &b.etag) || copy_of(&y, &a.etag) {
            return Ok(true);
        }
        let (x, y) = (Known::from_headers(&x), Known::from_headers(&y));
        Ok(match (x.hash, y.hash, x.meta, y.meta) {
            (Some(x), Some(y), _, _) => x == y,
            (_, _, Some(x), Some(y)) if !self.cfg.options.checksum => {
                (x.mtime - y.mtime).abs() < 1_000
            }
            _ => false,
        })
    }

    async fn request(&self) -> Result<Running<'_>> {
        let permit = self.requests.acquire().await?;
        let now = self.running.fetch_add(1, Relaxed) + 1;
        self.peak.fetch_max(now, Relaxed);
        Ok(Running {
            count: &self.running,
            _permit: permit,
        })
    }

    async fn headers(&self, side: usize, key: &str) -> Result<Option<(Object, HeaderMap)>> {
        let _running = self.request().await?;
        self.sides[side].s3.head_with_headers(key).await
    }

    async fn copy(self: &Arc<Self>, task: Task) -> Result<()> {
        let key = self.sides[task.from].key(&task.path);
        let found = self.headers(task.from, &key).await?;
        let (source, headers) = found.ok_or_else(|| err!("it was deleted in the meantime"))?;
        let kept = self.kept(&headers, &source);
        let (from, path) = (task.from, task.path.clone());
        let etag = match is_large(source.size) {
            true => self.copy_large(task, &source, kept).await?,
            false => self.copy_small(&task, &source, kept).await?,
        };
        let mut tags = [source.etag, etag];
        if from == 1 {
            tags.reverse();
        }
        self.copied.lock().expect("copied").push((path, tags));
        Ok(())
    }

    /// The headers for a copy.
    fn kept(&self, headers: &HeaderMap, source: &Object) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (name, value) in headers {
            let name = name.as_str();
            let meta = name.starts_with("x-amz-meta-") && name != COPY_OF;
            if !meta && !KEPT.contains(&name) {
                continue;
            }
            match value.to_str() {
                Ok(value) => out.push((name.to_string(), value.to_string())),
                Err(_) => {
                    let text = format!("{}: cannot copy its {name}", source.key);
                    self.cfg.events.info(text);
                }
            }
        }
        if !headers.contains_key(MTIME) {
            // Otherwise, only the time of the copy would be left.
            let modified = headers.get("last-modified").and_then(|v| v.to_str().ok());
            if let Some(modified) = modified.and_then(parse_date) {
                out.push((MTIME.into(), seconds(modified)));
            }
        }
        out.push((COPY_OF.into(), source.etag.clone()));
        out
    }

    fn copy_source(&self, from: usize, source: &Object) -> Vec<(String, String)> {
        let bucket = &self.sides[from].s3.place.bucket;
        let place = super::auth::encode(&format!("{bucket}/{}", source.key), true);
        vec![
            ("x-amz-copy-source".into(), place),
            (
                "x-amz-copy-source-if-match".into(),
                format!("\"{}\"", source.etag),
            ),
        ]
    }

    /// Has the storage copy a whole object.
    async fn copy_at_once(
        &self,
        from: usize,
        key: &str,
        source: &Object,
        headers: &[(String, String)],
    ) -> Result<String> {
        let mut call = Call::new("PUT", key);
        call.headers = self.copy_source(from, source);
        call.headers
            .push(("x-amz-metadata-directive".into(), "REPLACE".into()));
        call.headers.extend_from_slice(headers);
        let _running = self.request().await?;
        let answer = self.sides[1 - from].s3.call(call).await?;
        Stats::add(&self.stats.matched_bytes, source.size);
        answer.etag_of_copy()
    }

    /// Asks for some bytes of an object.
    fn get<'a>(source: &'a Object, offset: u64, len: u64) -> Call<'a> {
        let mut call = Call::new("GET", &source.key);
        call.headers
            .push(("if-match".into(), format!("\"{}\"", source.etag)));
        if len < source.size {
            let range = format!("bytes={offset}-{}", offset + len - 1);
            call.headers.push(("range".into(), range));
        }
        call
    }

    /// Loads some bytes of an object. They stay in memory with the permit.
    async fn load(&self, from: usize, source: &Object, offset: u64, len: u64) -> Result<Bytes> {
        let call = Self::get(source, offset, len);
        Ok(self.sides[from].s3.load(call, len).await?)
    }

    async fn memory(&self, size: u64) -> Result<SemaphorePermit<'_>> {
        let permits = (size >> 10).clamp(1, MEMORY as u64) as u32;
        Ok(self.memory.acquire_many(permits).await?)
    }

    async fn copy_small(
        &self,
        task: &Task,
        source: &Object,
        mut headers: Vec<(String, String)>,
    ) -> Result<String> {
        let key = self.sides[1 - task.from].key(&task.path);
        let direct = self.direct.load(Relaxed);
        if direct {
            let copied = self.copy_at_once(task.from, &key, source, &headers).await;
            if let Ok(etag) = copied {
                return Ok(etag);
            }
        }
        let to = &self.sides[1 - task.from].s3;
        let _bulk = match source.size > BULK {
            true => Some(self.bulk.acquire().await?),
            false => None,
        };
        let known = headers.iter().find(|(name, _)| name == HASH);
        let known = known.and_then(|(_, hash)| unhex(hash).ok()?.try_into().ok());
        if known.is_some() && source.size > 0 && !to.wants_hash_first() {
            let get = Self::get(source, 0, source.size);
            let mut put = Call::new("PUT", &key);
            put.headers = headers;
            let _running = self.request().await?;
            let from = &self.sides[task.from].s3;
            let what = Passed {
                len: source.size,
                part: None,
                expected: known,
            };
            let stored = to.pass_on(from, &get, &put, what, &self.stats);
            // These futures are too large for the stack.
            let etag = Box::pin(stored).await?.0.etag()?;
            self.no_longer_direct(direct);
            return Ok(etag);
        }
        let _memory = self.memory(source.size).await?;
        let _running = self.request().await?;
        let data = self.load(task.from, source, 0, source.size).await?;
        let hash = crate::wire::hex(blake3::hash(&data).as_bytes());
        match headers.iter().find(|(name, _)| name == HASH) {
            Some((_, known)) if *known != hash => {
                return Err(err!("the contents do not match the checksum of the object")
                    .of(ErrorKind::Corrupt));
            }
            Some(_) => {}
            None => headers.push((HASH.into(), hash)),
        }
        let mut call = Call::new("PUT", &key);
        call.headers = headers;
        call.body = data.into();
        let etag = to.call(call).await?.etag()?;
        self.moved(source.size);
        self.no_longer_direct(direct);
        Ok(etag)
    }

    /// Counts what went through this computer.
    fn moved(&self, bytes: u64) {
        Stats::add(&self.stats.literal_bytes, bytes);
        Stats::add(&self.stats.payload_bytes, bytes);
    }

    /// The storage could not copy something that could be copied through here.
    fn no_longer_direct(&self, tried: bool) {
        if tried && self.direct.swap(false, Relaxed) {
            self.cfg
                .events
                .info("the storage cannot copy between these buckets itself");
        }
    }

    async fn copy_large(
        self: &Arc<Self>,
        task: Task,
        source: &Object,
        headers: Vec<(String, String)>,
    ) -> Result<String> {
        let key = self.sides[1 - task.from].key(&task.path);
        let direct = self.direct.load(Relaxed);
        if direct && source.size <= COPY_AT_ONCE {
            let copied = self.copy_at_once(task.from, &key, source, &headers).await;
            if let Ok(etag) = copied {
                return Ok(etag);
            }
        } else if direct {
            let part = part_size(source.size).max(COPY_AT_ONCE / 2);
            let copied = self.in_parts(&task, &key, source, &headers, part, true);
            if let Ok(etag) = copied.await {
                return Ok(etag);
            }
        }
        let part = part_size(source.size);
        let copied = self.in_parts(&task, &key, source, &headers, part, false);
        let etag = copied.await?;
        self.no_longer_direct(direct);
        Ok(etag)
    }

    async fn in_parts(
        self: &Arc<Self>,
        task: &Task,
        key: &str,
        source: &Object,
        headers: &[(String, String)],
        part: u64,
        direct: bool,
    ) -> Result<String> {
        let to = &self.sides[1 - task.from].s3;
        let count = source.size.div_ceil(part) as usize;
        let place = self.sides[task.from].s3.identity();
        let what = format!("{place}\n{}\n{}\n{part}", source.key, source.etag);
        let what = *blake3::hash(what.as_bytes()).as_bytes();
        let mut started = Started::load(&to.identity(), key);
        let mut etags = vec![None; count];
        let mut upload = None;
        if let Some((id, hash)) = started.upload.clone() {
            if hash == what {
                if let Some(parts) = to.uploaded(key, &id, source.size, part).await? {
                    for (index, etag) in parts {
                        etags[index] = Some(etag);
                    }
                    upload = Some(id);
                }
            } else {
                to.abort(key, &id).await;
            }
        }
        let upload = match upload {
            Some(id) => id,
            None => {
                started.forget();
                let id = to.start_upload(key, headers.to_vec()).await?;
                if let Err(e) = started.save(&id, what) {
                    self.cfg.events.info(format!("cannot write the cache: {e}"));
                }
                id
            }
        };
        let missing: Vec<_> = (0..count).filter(|i| etags[*i].is_none()).collect();
        for i in (0..count).filter(|i| etags[*i].is_some()) {
            let (_, len) = segment(source.size, part, i as u64);
            Stats::add(&self.stats.matched_bytes, len);
        }
        let large = Arc::new(Large {
            task: Task {
                from: task.from,
                path: task.path.clone(),
                object: task.object.clone(),
            },
            key: key.to_string(),
            source: source.clone(),
            part,
            upload,
            direct,
            etags: Mutex::new(etags),
            hashes: Mutex::new(vec![None; count]),
        });
        let failed = Arc::new(AtomicBool::new(false));
        let most = if direct { REQUESTS } else { PARTS };
        let at_once = self.cfg.web_connections.unwrap_or(most);
        let results = for_all(missing, at_once, |index| {
            let (copier, large, failed) = (self.clone(), large.clone(), failed.clone());
            async move {
                if failed.load(Relaxed) {
                    return Ok(());
                }
                let result = copier.part(&large, index).await;
                if result.is_err() {
                    failed.store(true, Relaxed);
                }
                result
            }
        });
        let result = results.await?.into_iter().collect::<Result<Vec<()>>>();
        let result = result.and_then(|_| large.check(headers));
        if let Err(e) = result {
            if direct {
                // The other way needs parts of another size.
                to.abort(key, &large.upload).await;
                started.forget();
            }
            return Err(e);
        }
        let etags: Vec<_> = {
            let etags = large.etags.lock().expect("etags");
            etags.iter().flatten().cloned().collect()
        };
        let etag = to.complete_upload(key, &large.upload, &etags).await?;
        started.forget();
        match etag {
            Some(etag) => Ok(etag),
            None => match to.head(key).await? {
                Some((object, _)) => Ok(object.etag),
                None => Err(err!("the storage has lost the copy")),
            },
        }
    }

    async fn part(&self, large: &Large, index: usize) -> Result<()> {
        let number = (index + 1).to_string();
        let query = [("partNumber", &number[..]), ("uploadId", &large.upload)];
        let mut call = Call::new("PUT", &large.key);
        call.query = &query;
        let (offset, len) = segment(large.source.size, large.part, index as u64);
        let from = large.task.from;
        let to = &self.sides[1 - from].s3;
        let etag = if large.direct {
            call.headers = self.copy_source(from, &large.source);
            let range = format!("bytes={offset}-{}", offset + len - 1);
            call.headers.push(("x-amz-copy-source-range".into(), range));
            let _running = self.request().await?;
            let etag = to.call(call).await?.etag_of_copy()?;
            Stats::add(&self.stats.matched_bytes, len);
            etag
        } else if !to.wants_hash_first() {
            let _running = self.request().await?;
            let source = &self.sides[from].s3;
            let get = Self::get(&large.source, offset, len);
            let what = Passed {
                len,
                part: Some(offset),
                expected: None,
            };
            let stored = to.pass_on(source, &get, &call, what, &self.stats);
            let (answer, hash) = Box::pin(stored).await?;
            large.hashes.lock().expect("hashes")[index] = Some(hash);
            answer.etag()?
        } else {
            let _memory = self.memory(len).await?;
            let _running = self.request().await?;
            let data = self.load(from, &large.source, offset, len).await?;
            let hash = hash_of_part(&data, offset);
            large.hashes.lock().expect("hashes")[index] = Some(hash);
            call.body = data.into();
            let etag = to.call(call).await?.etag()?;
            self.moved(len);
            etag
        };
        large.etags.lock().expect("etags")[index] = Some(etag);
        Ok(())
    }

    async fn delete(
        &self,
        side: usize,
        paths: &[String],
        deleted: &mut HashSet<String>,
    ) -> Result<()> {
        let s3 = &self.sides[side].s3;
        for batch in paths.chunks(DELETE_AT_ONCE) {
            let keys: Vec<_> = batch.iter().map(|p| self.sides[side].key(p)).collect();
            let failed: HashMap<_, _> = s3.delete(&keys).await?.into_iter().collect();
            for (path, key) in batch.iter().zip(&keys) {
                let name = self.name(1 - side, path);
                match failed.get(key) {
                    Some(message) => self.report(&name, &err!("cannot delete it: {message}")),
                    None => {
                        Stats::add(&self.stats.files_deleted, 1);
                        self.cfg.events.emit(Event::Deleted(&name));
                        deleted.insert(path.clone());
                    }
                }
            }
        }
        Ok(())
    }
}

impl Large {
    /// Compares what was loaded with the checksum that the object came with.
    fn check(&self, headers: &[(String, String)]) -> Result<()> {
        let hashes = self.hashes.lock().expect("hashes");
        let hashes: Option<Vec<_>> = hashes.iter().copied().collect();
        let known = headers.iter().find(|(name, _)| name == HASH);
        // Without all parts, there is nothing to compare.
        let (Some(hashes), Some((_, known))) = (hashes, known) else {
            return Ok(());
        };
        if crate::wire::hex(&whole_of(&hashes)) != *known {
            return Err(
                err!("the contents do not match the checksum of the object").of(ErrorKind::Corrupt)
            );
        }
        Ok(())
    }
}

struct Running<'a> {
    count: &'a AtomicUsize,
    _permit: SemaphorePermit<'a>,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Relaxed);
    }
}
