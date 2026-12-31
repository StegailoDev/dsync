//! Lists and removes files without copying any.

use super::client::S3;
use super::known::Cache;
use super::{Known, Object, Place, REQUESTS_FOR_SMALL, for_all};
use crate::error::Result;
use crate::files::{Entry, Outcome, filter};
use crate::session::Config;
use crate::stats::Failed;
use crate::{ErrorKind, err};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Prefix of the keys of all files at a place.
pub fn prefix(place: &Place) -> String {
    match place.key.trim_end_matches('/') {
        "" => String::new(),
        key => format!("{key}/"),
    }
}

pub async fn list(place: &Place, cfg: &Config) -> Result<Vec<Entry>> {
    let s3 = Arc::new(S3::new(place.clone(), cfg)?);
    let prefix = prefix(place);
    let filter = filter(&cfg.options)?;
    let mut cache = Cache::load(&format!("{} {prefix}", s3.identity()));
    let mut pages = s3.list_all(&prefix, cache.keys().cloned().collect(), true);
    let mut exists = HashSet::new();
    let mut objects = Vec::new();
    while let Some(page) = pages.recv().await {
        for object in page? {
            let rel = object.key.strip_prefix(&prefix).unwrap_or_default();
            // Those with a slash at the end stand for empty directories. Some
            // objects may come twice.
            let is_file = !rel.is_empty() && !rel.ends_with('/');
            if exists.insert(object.key.clone()) && is_file && !filter.excludes_below(rel) {
                objects.push(object);
            }
        }
    }
    // Listings only tell when the objects were stored.
    let is_known = |o: &Object| cache.get(&o.key, &o.etag).is_some();
    let (known, unknown): (Vec<_>, Vec<_>) = objects.into_iter().partition(is_known);
    let mut files: Vec<(Object, Known)> = Vec::with_capacity(known.len() + unknown.len());
    for object in known {
        let known = cache.get(&object.key, &object.etag).cloned();
        files.push((object, known.unwrap_or_default()));
    }
    let requests = cfg.web_connections.unwrap_or(REQUESTS_FOR_SMALL);
    let ask = |object: Object| {
        let s3 = s3.clone();
        async move { s3.head(&object.key).await }
    };
    for answer in for_all(unknown, requests, ask).await? {
        // Unless it was deleted in the meantime.
        if let Some((object, known)) = answer? {
            cache.put(&object.key, &object.etag, known.clone());
            files.push((object, known));
        }
    }
    cache.retain(|key| exists.contains(key));
    if let Err(e) = cache.save() {
        cfg.events.info(format!("cannot write the cache: {e}"));
    }
    let entry = |(object, known): (Object, Known)| {
        let meta = known.meta_or(object.modified);
        let rel = object.key[prefix.len()..].to_string();
        let wanted = filter.wants(&meta);
        wanted.then(|| Entry::new(rel, object.size, meta.mtime))
    };
    Ok(files.into_iter().filter_map(entry).collect())
}

/// The storage does not tell whether an object was there.
pub async fn remove(place: &Place, paths: &[String], cfg: &Config) -> Result<Vec<Outcome>> {
    let s3 = Arc::new(S3::new(place.clone(), cfg)?);
    let prefix = prefix(place);
    // Some servers would resolve the dots, and find something else.
    let has_dots = |path: &str| path.split('/').any(|p| p == "." || p == "..");
    let is_usable = |path: &str| !path.is_empty() && !path.ends_with('/') && !has_dots(path);
    let usable = paths.iter().filter(|path| is_usable(path));
    let keys: Vec<_> = usable.map(|path| format!("{prefix}{path}")).collect();
    let failed = match cfg.options.dry_run {
        true => Vec::new(),
        false => s3.delete(&keys).await?,
    };
    let failed: HashMap<_, _> = failed.into_iter().collect();
    let outcome = |path: &String| {
        if !is_usable(path) {
            let e = err!("not a path below the directory").of(ErrorKind::Usage);
            return Outcome::Failed(Failed::new(path, &e));
        }
        match failed.get(&format!("{prefix}{path}")) {
            Some(e) => Outcome::Failed(Failed::new(path, e)),
            None => Outcome::Removed,
        }
    };
    Ok(paths.iter().map(outcome).collect())
}
