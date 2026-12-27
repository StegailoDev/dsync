//! From a local directory to S3.

use super::super::hash::{Hashes, hash_file, hash_of_part};
use super::client::{Call, DELETE_BATCH, S3, plain_etag};
use super::known::{Cache, Started};
use super::{
    Known, Object, Place, REQUESTS, REQUESTS_FOR_SMALL, is_large, missing, part_size, xml,
};
use crate::chunk::read_at;
use crate::err;
use crate::error::{Error, Result};
use crate::event::Event;
use crate::meta::Meta;
use crate::partial::segment;
use crate::proto::{Entry, Kind};
use crate::scan::{Excludes, scan_source};
use crate::session::Config;
use crate::stats::Stats;
use bytes::Bytes;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};

/// Memory for the contents of requests, in KiB.
const MEMORY: usize = 128 << 10;
const IDLE: Duration = Duration::from_millis(100);

/// Where the cache for a single object is.
pub fn scope_of_one(s3: &S3, key: &str) -> String {
    format!("{} ={key}", s3.identity())
}

/// Returns the number of requests that ran at the same time.
pub async fn upload(src: &str, place: &Place, cfg: &Config, stats: &Arc<Stats>) -> Result<usize> {
    let s3 = Arc::new(S3::new(place.clone(), cfg)?);
    let excludes = Excludes::new(&cfg.options.excludes);
    let tree = {
        let (src, excludes) = (src.to_string(), excludes.clone());
        tokio::task::spawn_blocking(move || scan_source(&src, &excludes)).await??
    };
    for warning in &tree.warnings {
        cfg.events.warn(warning);
    }
    Stats::add(&stats.errors, tree.read_errors);

    let key = place.key.trim_end_matches('/');
    let below = |rel: &str| match key {
        "" => rel.to_string(),
        key => format!("{key}/{rel}"),
    };
    // The key of a file is `prefix` and its path.
    let mut remote = HashMap::new();
    let mut single = None;
    let prefix;
    let scope;
    if tree.single_file {
        let name = &tree.entries[0].path;
        let is_dir = key.is_empty()
            || place.key.ends_with('/')
            || !s3.list(&format!("{key}/"), None).await?.0.is_empty();
        let target = if is_dir { below(name) } else { key.to_string() };
        prefix = String::new();
        scope = scope_of_one(&s3, &target);
        if let Some((object, _)) = s3.head(&target).await? {
            remote.insert(target.clone(), object);
        }
        single = Some(target);
    } else {
        prefix = below("");
        // Only what is below the copied directory may be deleted.
        let listed = match &tree.top {
            Some(dir) => below(&format!("{dir}/")),
            None => prefix.clone(),
        };
        scope = format!("{} {listed}", s3.identity());
        let mut token: Option<String> = None;
        loop {
            let (objects, next) = s3.list(&listed, token.as_deref()).await?;
            remote.extend(objects.into_iter().map(|o| (o.key.clone(), o)));
            token = next;
            if token.is_none() {
                break;
            }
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
            Kind::Symlink => cfg
                .events
                .warn(format!("skipping symlink {}: S3 has none", entry.path)),
        }
    }
    stats.list_done.store(true, Relaxed);

    let small = files.iter().filter(|(_, e)| !is_large(e.size)).count();
    let count = small.clamp(REQUESTS, REQUESTS_FOR_SMALL);
    let count = cfg.web_connections.unwrap_or(count);
    let sender = Arc::new(Sender {
        cache: Mutex::new(Cache::load(&scope)),
        base: tree.base.clone(),
        remote,
        queue: Mutex::new(Queue {
            files,
            ..Queue::default()
        }),
        changed: Notify::new(),
        memory: Semaphore::new(MEMORY),
        s3,
        cfg: cfg.clone(),
        stats: stats.clone(),
        running: AtomicUsize::new(0),
        peak: AtomicUsize::new(1),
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
            sender.delete(&keep, &prefix, &excludes).await?;
        }
    }
    let mut cache = sender.cache.lock().expect("cache");
    cache.retain(|key| keep.contains(key) || sender.remote.contains_key(key));
    if let Err(e) = cache.save() {
        cfg.events.info(format!("cannot write the cache: {e}"));
    }
    Ok(sender.peak.load(Relaxed))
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
    cache: Mutex<Cache>,
    queue: Mutex<Queue>,
    changed: Notify,
    memory: Semaphore,
    running: AtomicUsize,
    peak: AtomicUsize,
}

#[derive(Default)]
struct Queue {
    files: VecDeque<(String, Entry)>,
    parts: VecDeque<(Arc<Large>, u64)>,
    /// Workers that may still add parts.
    preparing: usize,
}

enum Work {
    File(String, Entry),
    Part(Arc<Large>, u64),
}

/// A file that is sent in parts.
struct Large {
    key: String,
    entry: Entry,
    file: File,
    part: u64,
    hashes: Hashes,
    upload: String,
    /// Parts that the object has already.
    old: Vec<bool>,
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
            match work {
                Work::File(key, entry) => {
                    let name = entry.path.clone();
                    if let Err(e) = self.file(key, entry).await {
                        self.report(&name, &e);
                    }
                    self.queue.lock().expect("queue").preparing -= 1;
                    self.changed.notify_waiters();
                }
                Work::Part(large, index) => {
                    if large.failed.load(Relaxed) {
                    } else if let Err(e) = self.part(&large, index).await {
                        if !large.failed.swap(true, Relaxed) {
                            self.report(&large.entry.path, &e);
                        }
                    }
                }
            }
            self.running.fetch_sub(1, Relaxed);
        }
    }

    async fn take(&self) -> Option<Work> {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            {
                let mut q = self.queue.lock().expect("queue");
                if let Some((large, index)) = q.parts.pop_front() {
                    return Some(Work::Part(large, index));
                }
                if let Some((key, entry)) = q.files.pop_front() {
                    q.preparing += 1;
                    return Some(Work::File(key, entry));
                }
                if q.preparing == 0 {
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
                self.put(&key, &entry, Bytes::new(), Known::default())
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
            self.cfg.events.emit(Event::File(&entry.path));
            return Ok(());
        }
        Stats::add(&self.stats.files_planned, 1);
        Stats::add(&self.stats.bytes_planned, entry.size);
        if is_large(entry.size) {
            return self.large(key, entry, &path, old, known).await;
        }
        let size = entry.size;
        let _memory = self.memory(size).await?;
        let data = tokio::task::spawn_blocking(move || read_part(&File::open(path)?, 0, size));
        let data = data.await??;
        let known = Known {
            hash: Some(*blake3::hash(&data).as_bytes()),
            ..Known::default()
        };
        self.put(&key, &entry, data, known).await?;
        Stats::add(&self.stats.literal_bytes, size);
        Stats::add(&self.stats.payload_bytes, size);
        self.sent(&entry.path);
        Ok(())
    }

    async fn memory(&self, size: u64) -> Result<tokio::sync::SemaphorePermit<'_>> {
        let permits = (size >> 10).clamp(1, MEMORY as u64) as u32;
        Ok(self.memory.acquire_many(permits).await?)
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

    async fn put(&self, key: &str, entry: &Entry, body: Bytes, known: Known) -> Result<()> {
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
    async fn large(
        &self,
        key: String,
        entry: Entry,
        path: &Path,
        old: Option<&Object>,
        known: Known,
    ) -> Result<()> {
        let hashes = hash_path(path.to_path_buf(), entry.size).await?;
        let part = part_size(entry.size);
        let count = hashes.parts.len();
        let same = old.is_some_and(|o| o.size == entry.size) && known.hash == Some(hashes.whole);
        let comparable = old.is_some_and(|o| part_size(o.size) == part);
        let old_parts: Vec<_> = (0..count)
            .map(|i| same || comparable && known.parts.get(i) == Some(&hashes.parts[i]))
            .collect();

        let mut started = Started::load(&self.s3.identity(), &key);
        let mut etags = vec![None; count];
        let mut upload = None;
        if let Some((id, hash)) = started.upload.clone() {
            if hash == hashes.whole {
                if let Some(parts) = self.parts(&key, &id, entry.size, part).await? {
                    for (index, etag) in parts {
                        etags[index] = Some(etag);
                    }
                    upload = Some(id);
                }
            } else {
                // The storage would keep, and charge for, its parts forever.
                let mut call = Call::new("DELETE", &key);
                let query = [("uploadId", id.as_str())];
                call.query = &query;
                let _ = self.s3.call(call).await;
            }
        }
        let upload = match upload {
            Some(id) => id,
            None => {
                started.forget();
                let hash = Some(hashes.whole);
                let known = Known {
                    hash,
                    ..Known::default()
                };
                let mut call = Call::new("POST", &key);
                call.query = &[("uploads", "")];
                call.headers = self.known(&entry, known).to_headers();
                call.headers.push(content_type(&key));
                let answer = self.s3.call(call).await?;
                let id = xml::text(&answer.body, "UploadId");
                let id = id.ok_or_else(|| err!("the answer has no upload ID"))?;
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
            file: File::open(path)?,
            key,
            entry,
            part,
            hashes,
            upload,
            old: old_parts,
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
        let parts = missing.into_iter().map(|i| (large.clone(), i as u64));
        q.parts.extend(parts);
        Ok(())
    }

    /// The parts that the storage has of an upload, `None` if it knows nothing
    /// of the upload.
    async fn parts(
        &self,
        key: &str,
        upload: &str,
        size: u64,
        part: u64,
    ) -> Result<Option<Vec<(usize, String)>>> {
        let mut out = Vec::new();
        let mut marker = "0".to_string();
        loop {
            let mut call = Call::new("GET", key);
            let query = [("uploadId", upload), ("part-number-marker", &marker[..])];
            call.query = &query;
            let xml = match self.s3.call(call).await {
                Ok(answer) => answer.body,
                Err(e) if missing(&e) => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            for p in xml::all(&xml, "Part") {
                let number = |name: &str| xml::text(p, name)?.parse::<u64>().ok();
                let index = number("PartNumber").unwrap_or(0).wrapping_sub(1);
                if index >= size.div_ceil(part) {
                    return Ok(None);
                }
                if number("Size") == Some(segment(size, part, index).1) {
                    let etag = xml::text(p, "ETag").unwrap_or_default();
                    out.push((index as usize, plain_etag(&etag)));
                }
            }
            let more = xml::text(&xml, "IsTruncated").as_deref() == Some("true");
            match xml::text(&xml, "NextPartNumberMarker").filter(|next| more && *next != marker) {
                Some(next) => marker = next,
                None => return Ok(Some(out)),
            }
        }
    }

    async fn part(&self, large: &Arc<Large>, index: u64) -> Result<()> {
        let (offset, len) = segment(large.entry.size, large.part, index);
        let copied = match large.old[index as usize] {
            // Not every storage can do that.
            true => self.copy(large, index, offset, len).await.ok(),
            false => None,
        };
        let etag = match copied {
            Some(etag) => {
                Stats::add(&self.stats.matched_bytes, len);
                etag
            }
            None => {
                let etag = self.send(large, index, offset, len).await?;
                Stats::add(&self.stats.literal_bytes, len);
                Stats::add(&self.stats.payload_bytes, len);
                etag
            }
        };
        large.etags.lock().expect("etags")[index as usize] = Some(etag);
        if large.left.fetch_sub(1, Relaxed) == 1 {
            self.complete(large).await?;
        }
        Ok(())
    }

    async fn send(&self, large: &Arc<Large>, index: u64, offset: u64, len: u64) -> Result<String> {
        let _memory = self.memory(len).await?;
        let file = large.clone();
        let data = tokio::task::spawn_blocking(move || {
            let data = read_part(&file.file, offset, len)?;
            if hash_of_part(&data, offset) != file.hashes.parts[index as usize] {
                return Err(err!("file changed while being sent"));
            }
            Ok(data)
        });
        let number = (index + 1).to_string();
        let query = [("partNumber", &number[..]), ("uploadId", &large.upload)];
        let mut call = Call::new("PUT", &large.key);
        call.query = &query;
        call.body = data.await??;
        self.s3.call(call).await?.etag()
    }

    /// Has the storage copy a part from the current object.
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
        let body = self.s3.call(call).await?.body;
        let etag = xml::text(&body, "ETag");
        etag.map(|e| plain_etag(&e))
            .ok_or_else(|| err!("the answer has no ETag"))
    }

    async fn complete(&self, large: &Large) -> Result<()> {
        let parts: String = {
            let etags = large.etags.lock().expect("etags");
            let etags = etags.iter().flatten().enumerate();
            etags
                .map(|(i, etag)| {
                    let number = i + 1;
                    let etag = xml::escape(etag);
                    format!("<Part><PartNumber>{number}</PartNumber><ETag>&quot;{etag}&quot;</ETag></Part>")
                })
                .collect()
        };
        let ns = "http://s3.amazonaws.com/doc/2006-03-01/";
        let query = [("uploadId", large.upload.as_str())];
        let mut call = Call::new("POST", &large.key);
        call.query = &query;
        call.body =
            format!("<CompleteMultipartUpload xmlns=\"{ns}\">{parts}</CompleteMultipartUpload>")
                .into();
        let answer = self.s3.call(call).await?;
        large.started.lock().expect("started").forget();
        let etag = xml::text(&answer.body, "ETag").map(|e| plain_etag(&e));
        if let Some(etag) = etag {
            let known = Known {
                meta: None,
                hash: Some(large.hashes.whole),
                parts: large.hashes.parts.clone(),
            };
            let known = self.known(&large.entry, known);
            let mut cache = self.cache.lock().expect("cache");
            cache.put(&large.key, &etag, known);
        }
        self.sent(&large.entry.path);
        Ok(())
    }

    /// Deletes the objects that are not in the source.
    async fn delete(
        &self,
        keep: &HashSet<String>,
        prefix: &str,
        excludes: &Excludes,
    ) -> Result<()> {
        let rel = |key: &str| key.strip_prefix(prefix).unwrap_or(key).to_string();
        let unwanted = |key: &str| {
            let rel = rel(key);
            let path = rel.trim_end_matches('/');
            let name = |p: &str| p.rsplit('/').next().unwrap_or(p).to_string();
            let mut dirs = path.match_indices('/').map(|(at, _)| &path[..at]);
            // The directory that everything is copied to.
            path.is_empty()
                || dirs.any(|d| excludes.matches(d, &name(d), true))
                || excludes.matches(path, &name(path), rel.ends_with('/'))
        };
        let mut extra: Vec<_> = self
            .remote
            .keys()
            .filter(|key| !keep.contains(*key) && !unwanted(key))
            .cloned()
            .collect();
        extra.sort();
        for batch in extra.chunks(DELETE_BATCH) {
            let failed = match self.cfg.options.dry_run {
                true => Vec::new(),
                false => self.s3.delete(batch).await?,
            };
            for (key, message) in &failed {
                Stats::add(&self.stats.errors, 1);
                let events = &self.cfg.events;
                events.warn(format!("cannot delete {}: {message}", rel(key)));
            }
            let failed: HashSet<_> = failed.iter().map(|(key, _)| key).collect();
            for key in batch.iter().filter(|key| !failed.contains(key)) {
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

fn read_part(file: &File, offset: u64, len: u64) -> Result<Bytes> {
    let mut data = vec![0; len as usize];
    read_at(file, &mut data, offset)?;
    Ok(data.into())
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
