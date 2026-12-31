//! Keeps the old versions of objects that are replaced or deleted.

use super::between::Copier;
use super::client::S3;
use super::{Object, REQUESTS_FOR_SMALL, for_all};
use crate::error::{Error, Result};
use crate::removal::is_absolute;
use crate::session::Config;
use crate::stats::Stats;
use crate::{ErrorKind, err};
use std::collections::HashMap;
use std::sync::Arc;

/// The backup directory in a bucket.
#[derive(Clone)]
pub struct Backup {
    copier: Arc<Copier>,
    /// What backups have in their names after that of the directory starts here.
    base: String,
}

/// Where the user wants to have it, for a destination whose names start with
/// `base`.
fn place(base: &str, dir: &str) -> Result<String> {
    let refuse = |why: &str, hint: &str| {
        let e = err!("the backup directory {dir} {why}");
        Err(e.of(ErrorKind::Usage).hint(hint))
    };
    let plain: Vec<_> = dir.split('/').filter(|p| !matches!(*p, "" | ".")).collect();
    let is_foreign = is_absolute(dir) && !dir.starts_with('/');
    if is_foreign || plain.contains(&"..") {
        let hint = "give a name like .old, or a path from the bucket on, like /old";
        return refuse("cannot be in a bucket", hint);
    }
    let plain = plain.join("/") + "/";
    if !is_absolute(dir) {
        return Ok(format!("{base}{plain}"));
    }
    if plain.starts_with(base) || base.starts_with(&plain) {
        let hint = "to have it in the destination, give a name like .old";
        return refuse("and the destination overlap", hint);
    }
    Ok(plain)
}

impl Backup {
    /// `base` is empty or ends with a slash. `None` if the user wants no backup.
    pub fn new(s3: &Arc<S3>, base: &str, cfg: &Config, stats: &Stats) -> Result<Option<Self>> {
        let Some(dir) = &cfg.options.backup_dir else {
            return Ok(None);
        };
        let place = place(base, dir)?;
        let copier = Copier::within(s3, [base.to_string(), place], cfg, stats);
        Ok(Some(Self {
            copier: Arc::new(copier),
            base: base.to_string(),
        }))
    }

    /// Copies the current version of an object.
    pub async fn keep(&self, object: &Object) -> Result<()> {
        let path = object.key.strip_prefix(&self.base);
        let path = path.ok_or_else(|| err!("{} is somewhere else", object.key))?;
        let kept = self.copier.keep(path, object).await;
        kept.map_err(|e| e.context("cannot keep the old file"))
    }

    /// The same for many. Returns those that could not be copied, by key.
    pub async fn keep_all(&self, objects: Vec<Object>) -> Result<HashMap<String, Error>> {
        let results = for_all(objects, REQUESTS_FOR_SMALL, |object| {
            let backup = self.clone();
            async move {
                let result = backup.keep(&object).await;
                (object.key, result)
            }
        });
        let failed = results.await?.into_iter();
        Ok(failed
            .filter_map(|(key, result)| Some((key, result.err()?)))
            .collect())
    }
}

/// The directory that something is in, with a slash at the end.
pub fn directory_of(key: &str) -> &str {
    &key[..key.rfind('/').map_or(0, |i| i + 1)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_of_backups() {
        assert_eq!(place("a/b/", ".old").unwrap(), "a/b/.old/");
        assert_eq!(place("", "x/y").unwrap(), "x/y/");
        assert_eq!(place("a/b/", "/old/1").unwrap(), "old/1/");
        assert_eq!(place("a/b/", "/a/bc").unwrap(), "a/bc/");
        for bad in ["/a", "/a/b", "/a/b/c", "../x", "C:/x"] {
            assert!(place("a/b/", bad).is_err(), "{bad}");
        }
        assert!(place("", "/old").is_err());
        assert_eq!(directory_of("a/b/c"), "a/b/");
        assert_eq!(directory_of("a/b/"), "a/b/");
        assert_eq!(directory_of("c"), "");
    }
}
