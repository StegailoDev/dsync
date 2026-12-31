//! From S3 to a local directory.

use super::super::digest::Digest;
use super::super::fetch::{Loaded, Pool};
use super::super::hash::{Hashes, hash_file};
use super::super::source::Source;
use super::super::tree::{Remote, Tree};
use super::client::S3;
use super::known::Cache;
use super::{Known, Object, Place, REQUESTS, REQUESTS_FOR_SMALL, for_all, is_large, part_size};
use crate::error::{Context, Result};
use crate::scan::{has_trailing_separator, join_safe};
use crate::select::{self, Selection};
use crate::session::Config;
use crate::stats::Stats;
use crate::tasks;
use crate::tasks::Set;
use crate::{ErrorKind, err};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use tokio::sync::mpsc;

/// Times of files that something else has stored are only known to the second.
const INEXACT: i64 = 1_000_000_000;
const EXACT: i64 = 1_000;

/// Returns the number of connections used.
pub async fn download(place: &Place, dst: &str, cfg: &Config, stats: &Arc<Stats>) -> Result<usize> {
    let s3 = Arc::new(S3::new(place.clone(), cfg)?);
    let root = PathBuf::from(if dst.is_empty() { "." } else { dst });
    let count = cfg.requests(REQUESTS);
    let key = place.key.trim_end_matches('/');
    let selection = Selection::new(&cfg.options)?;
    let whole = key.is_empty() || place.key.ends_with('/') || selection.is_some();
    if is_new(&root) {
        s3.connect_early(count);
    }
    if !whole {
        if let Some((object, known)) = s3.head(key).await? {
            return one(s3, object, known, dst, root, cfg, stats).await;
        }
    }
    let prefix = match key {
        "" => String::new(),
        key => format!("{key}/"),
    };
    // Without a slash at the end, the directory itself is copied, too.
    let base = match whole {
        true => String::new(),
        false => format!("{}/", key.rsplit('/').next().unwrap_or(key)),
    };
    let scope = format!("{} {prefix}", s3.identity());
    let cache = Cache::load(&scope);
    // What is missing will be missing here, too.
    let is_complete = selection.is_none();
    let mut pages = match selection {
        Some(selection) => find_all(&s3, &prefix, &selection, cfg, stats),
        None => s3.list_all(&prefix, cache.keys().cloned().collect(), true),
    };
    let first = pages.recv().await.unwrap_or(Ok(Vec::new()))?;
    if first.is_empty() && !prefix.is_empty() && is_complete {
        return Err(
            err!("there is nothing at s3://{}/{prefix}", place.bucket).of(ErrorKind::NotFound)
        );
    }

    let pool = Pool::new(
        Source::S3(s3.clone()),
        stats.clone(),
        cfg,
        cfg.options.preserve_perms,
    );
    pool.start_with(REQUESTS);
    if cfg.web_connections.is_none() {
        pool.allow_for_small(cfg.requests(REQUESTS_FOR_SMALL));
    }
    let tree = Tree::new(&root, cfg, stats.clone(), pool.clone())?;
    let loading = {
        let pool = pool.clone();
        tasks::spawn(async move { pool.run(count, None).await })
    };
    let mut planner = Planner {
        s3: s3.clone(),
        cache,
        tree,
        root,
        prefix,
        base,
        exists: HashSet::new(),
        checksum: cfg.options.checksum,
        questions: cfg.requests(REQUESTS_FOR_SMALL),
    };
    let mut page = first;
    let listed = loop {
        let result = planner.plan(page).await;
        if let Err(e) = result {
            pool.close();
            loading.abort();
            return Err(e);
        }
        page = match pages.recv().await {
            None => break true,
            Some(Ok(page)) => page,
            Some(Err(e)) => {
                let text = format!("cannot list all objects: {e}");
                stats.fail_as(&cfg.events, "", &e, &text);
                break false;
            }
        };
    };
    stats.list_done.store(true, Relaxed);
    pool.close();
    loading.await??;
    for loaded in pool.take_loaded() {
        planner.remember(loaded);
    }
    planner.tree.finish(listed);
    if listed && is_complete {
        let exists = planner.exists;
        planner.cache.retain(|key| exists.contains(key));
    }
    if let Err(e) = planner.cache.save() {
        cfg.events.info(format!("cannot write the cache: {e}"));
    }
    Ok(pool.peak())
}

/// Finds what the user has named, without a listing of everything.
fn find_all(
    s3: &Arc<S3>,
    prefix: &str,
    selection: &Selection,
    cfg: &Config,
    stats: &Arc<Stats>,
) -> mpsc::Receiver<Result<Vec<Object>>> {
    let (pages, out) = mpsc::channel(1);
    let paths: Vec<String> = selection.paths().cloned().collect();
    let (s3, prefix) = (s3.clone(), prefix.to_string());
    let (events, stats) = (cfg.events.clone(), stats.clone());
    let count = cfg.requests(REQUESTS_FOR_SMALL);
    tasks::spawn(async move {
        for paths in paths.chunks(4 * count) {
            let find = |path: String| {
                let (s3, pages, prefix) = (s3.clone(), pages.clone(), prefix.clone());
                async move {
                    let found = find(&s3, &prefix, &path, &pages).await;
                    (path, found)
                }
            };
            let found = match for_all(paths.to_vec(), count, find).await {
                Ok(found) => found,
                Err(e) => {
                    let _ = pages.send(Err(e)).await;
                    return;
                }
            };
            let mut objects = Vec::new();
            for (path, found) in found {
                match found {
                    Ok(object) => objects.extend(object),
                    Err(e) => stats.fail(&events, &path, &e),
                }
            }
            if pages.send(Ok(objects)).await.is_err() {
                return;
            }
        }
    });
    out
}

/// Finds an object, or passes on all of those in a directory.
async fn find(
    s3: &Arc<S3>,
    prefix: &str,
    path: &str,
    pages: &mpsc::Sender<Result<Vec<Object>>>,
) -> Result<Option<Object>> {
    let key = format!("{prefix}{path}");
    let dir = match path {
        "" => key,
        _ => match s3.head(&key).await? {
            Some((object, _)) => return Ok(Some(object)),
            None => format!("{key}/"),
        },
    };
    let mut listing = s3.list_all(&dir, Vec::new(), true);
    let mut is_empty = true;
    while let Some(page) = listing.recv().await {
        let page = page?;
        is_empty &= page.is_empty();
        let _ = pages.send(Ok(page)).await;
    }
    match is_empty {
        true => Err(select::nothing_there()),
        false => Ok(None),
    }
}

/// Whether there is nothing yet, so that everything has to be loaded.
fn is_new(path: &Path) -> bool {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_dir() => path.read_dir().is_ok_and(|mut d| d.next().is_none()),
        Ok(_) => false,
        Err(_) => true,
    }
}

struct Planner<'a> {
    s3: Arc<S3>,
    cache: Cache,
    tree: Tree<'a>,
    root: PathBuf,
    prefix: String,
    base: String,
    exists: HashSet<String>,
    checksum: bool,
    /// How many to ask at the same time.
    questions: usize,
}

impl Planner<'_> {
    /// Decides about the objects of a page.
    async fn plan(&mut self, mut objects: Vec<Object>) -> Result<()> {
        // What takes the longest must not be left for the end.
        objects.sort_by_key(|o| std::cmp::Reverse(o.size));
        let mut unknown = Vec::new();
        tokio::task::block_in_place(|| {
            for object in objects {
                self.exists.insert(object.key.clone());
                let rel = object.key.strip_prefix(&self.prefix).unwrap_or_default();
                if rel.is_empty() {
                    continue;
                }
                let rel = format!("{}{rel}", self.base);
                if !self.parents(&rel) {
                    continue;
                }
                if let Some(dir) = rel.strip_suffix('/') {
                    // Made to have an empty directory.
                    if !self.tree.is_excluded(dir, true) {
                        self.tree.dir(dir, None);
                    }
                    continue;
                }
                if self.tree.is_excluded(&rel, false) {
                    continue;
                }
                if self.tree.is_too_old(&rel, object.modified) {
                    continue;
                }
                match self.cache.get(&object.key, &object.etag).cloned() {
                    Some(known) => self.file(rel, object, Some(known)),
                    None if self.needs_to_know(&rel, &object) => unknown.push((rel, object)),
                    // The answer with the contents will tell.
                    None => self.file(rel, object, None),
                }
            }
        });
        let mut questions = Set::new();
        let mut unknown = unknown.into_iter();
        loop {
            while questions.len() < self.questions {
                let Some((rel, object)) = unknown.next() else {
                    break;
                };
                let s3 = self.s3.clone();
                questions.spawn(async move {
                    let known = s3.head(&object.key).await;
                    (rel, object, known)
                });
            }
            let Some(answer) = questions.join_next().await else {
                return Ok(());
            };
            let (rel, object, known) = answer?;
            // If it has been replaced since, the next run will see that.
            let known = known?
                .filter(|(now, _)| now.etag == object.etag)
                .map(|(_, known)| known);
            if let Some(known) = &known {
                self.cache.put(&object.key, &object.etag, known.clone());
            }
            tokio::task::block_in_place(|| self.file(rel, object, known));
        }
    }

    /// Announces the directories that a file is in. Returns `false` if one of
    /// them is excluded.
    fn parents(&mut self, rel: &str) -> bool {
        let path = rel.trim_end_matches('/');
        for (at, _) in path.match_indices('/') {
            if self.tree.is_excluded(&path[..at], true) {
                return false;
            }
            self.tree.dir(&path[..at], None);
        }
        true
    }

    /// Whether the metadata is needed first: the local file could be the same or
    /// have something in common.
    fn needs_to_know(&self, rel: &str, object: &Object) -> bool {
        // There is nothing to load of an empty one.
        let local = || join_safe(&self.root, rel).ok()?.symlink_metadata().ok();
        // Of a large one, it may have parts.
        let is_similar = |len: u64| len == object.size || is_large(len) && is_large(object.size);
        object.size == 0
            || self.tree.has_times()
            || local().is_some_and(|l| l.is_file() && is_similar(l.len()))
    }

    fn file(&mut self, rel: String, object: Object, known: Option<Known>) {
        self.tree
            .file(remote(&self.s3, rel, &object, known, self.checksum));
    }

    fn remember(&mut self, loaded: Loaded) {
        let Some(key) = loaded.key else { return };
        self.cache.put(&key, &loaded.etag, loaded.known);
    }
}

fn remote(s3: &S3, rel: String, object: &Object, known: Option<Known>, checksum: bool) -> Remote {
    let late = known.is_none();
    let known = known.unwrap_or_default();
    // Without a hash of ours, the ETag of a simple upload is an MD5 sum.
    let md5 = || Digest::parse(&format!("md5:{}", object.etag)).ok();
    let digest = match known.hash {
        _ if !checksum => None,
        Some(hash) => Some(Digest::blake3(hash)),
        None => md5(),
    };
    Remote {
        rel,
        size: object.size,
        meta: known.meta_or(object.modified),
        precision: if known.meta.is_some() { EXACT } else { INEXACT },
        url: s3.url(&object.key),
        validator: Some(object.etag.clone()),
        digest,
        key: Some(object.key.clone()),
        late,
        known: Some(known).filter(|known| !known.blocks.is_empty()),
    }
}

async fn one(
    s3: Arc<S3>,
    object: Object,
    known: Known,
    dst: &str,
    root: PathBuf,
    cfg: &Config,
    stats: &Arc<Stats>,
) -> Result<usize> {
    let (dir, name) = split_target(dst, root, &object.key)?;
    let pool = Pool::new(
        Source::S3(s3.clone()),
        stats.clone(),
        cfg,
        cfg.options.preserve_perms,
    );
    pool.start_with(REQUESTS);
    // Other files in the directory have nothing to do with this one.
    let mut only = cfg.clone();
    only.options.delete = false;
    let mut tree = Tree::new(&dir, &only, stats.clone(), pool.clone())?;
    let mut file = remote(&s3, name, &object, Some(known), cfg.options.checksum);
    file.digest = cfg.digest.clone().or(file.digest);
    tree.file(file);
    stats.list_done.store(true, Relaxed);
    pool.close();
    let count = cfg.requests(REQUESTS);
    pool.run(count.min(Pool::useful(object.size)), None).await?;
    tree.finish(true);
    // Its parts make later uploads of the file faster.
    if is_large(object.size) {
        let mut cache = Cache::load(&super::upload::scope_of_one(&s3, &object.key));
        for loaded in pool.take_loaded() {
            cache.put(&object.key, &loaded.etag, loaded.known);
        }
        if let Err(e) = cache.save() {
            cfg.events.info(format!("cannot write the cache: {e}"));
        }
    }
    Ok(pool.peak())
}

/// Directory and name for a single file, as with rsync.
pub fn split_target(dst: &str, target: PathBuf, from: &str) -> Result<(PathBuf, String)> {
    let name = from.rsplit('/').next().unwrap_or(from).to_string();
    if has_trailing_separator(dst) || target.is_dir() {
        return Ok((target, name));
    }
    let name = target.file_name().and_then(|n| n.to_str());
    let name = name.ok_or_else(|| err!("unusable name {dst}"))?.to_string();
    let dir = match target.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir.to_path_buf(),
        _ => PathBuf::from("."),
    };
    Ok((dir, name))
}

/// Checks a file that was loaded and finds out what later runs can use. Without
/// its `hashes`, it is read once more.
pub fn verify(path: &Path, size: u64, known: Known, hashes: Option<Hashes>) -> Result<Known> {
    if known.hash.is_none() && !is_large(size) {
        return Ok(known);
    }
    let hashes = match hashes {
        Some(hashes) => hashes,
        None => {
            let file = std::fs::File::open(path)?;
            hash_file(&file, size, part_size(size)).with_ctx(|| "cannot read what was loaded")?
        }
    };
    if known.hash.is_some_and(|hash| hash != hashes.whole) {
        return Err(
            err!("the contents do not match the checksum of the object").of(ErrorKind::Corrupt)
        );
    }
    Ok(Known {
        meta: known.meta,
        hash: Some(hashes.whole),
        parts: hashes.parts,
        blocks: known.blocks,
    })
}
