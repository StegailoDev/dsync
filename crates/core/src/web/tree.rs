//! Compares a list of remote files with a local directory.

use super::digest::Digest;
use super::fetch::{Item, Pool};
use super::http::Url;
use super::s3::Known;
use crate::error::{Context, Result};
use crate::event::Event;
use crate::filter::Filter;
use crate::meta::{self, Meta};
use crate::receiver::{delete_extraneous, ensure_no_symlink_parents, make_dir};
use crate::removal::Removal;
use crate::scan::join_safe;
use crate::session::Config;
use crate::stats::Stats;
use crate::{ErrorKind, err};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A file on a server.
pub struct Remote {
    /// Path below the destination.
    pub rel: String,
    pub size: u64,
    pub meta: Meta,
    /// How exact the time is, in nanoseconds, or 0 if it is not known.
    pub precision: i64,
    pub url: Url,
    pub validator: Option<String>,
    pub digest: Option<Digest>,
    /// Name in S3.
    pub key: Option<String>,
    /// `meta` is only known when the file is loaded.
    pub late: bool,
    /// If it tells which parts of the file may be there already.
    pub known: Option<Known>,
}

pub struct Tree<'a> {
    root: PathBuf,
    cfg: &'a Config,
    stats: Arc<Stats>,
    pool: Arc<Pool>,
    filter: Filter,
    keep: HashSet<String>,
    safe: HashSet<PathBuf>,
    dirs: Vec<(PathBuf, Meta)>,
}

impl<'a> Tree<'a> {
    pub fn new(root: &Path, cfg: &'a Config, stats: Arc<Stats>, pool: Arc<Pool>) -> Result<Self> {
        pool.replace_with(Removal::new(root, &cfg.options)?);
        if !cfg.options.dry_run {
            fs::create_dir_all(root).with_ctx(|| format!("cannot create {}", root.display()))?;
        }
        Ok(Self {
            root: root.to_path_buf(),
            cfg,
            stats,
            pool,
            filter: Filter::new(&cfg.options)?,
            keep: HashSet::new(),
            safe: HashSet::new(),
            dirs: Vec::new(),
        })
    }

    /// Whether the user does not want a path. Whoever lists the files asks
    /// before going into a directory.
    pub fn is_excluded(&self, rel: &str, is_dir: bool) -> bool {
        let excluded = self.filter.excludes(rel, is_dir);
        if excluded && !is_dir {
            Stats::add(&self.stats.files_ignored, 1);
        }
        excluded
    }

    /// Whether the time of files matters.
    pub fn has_times(&self) -> bool {
        self.filter.has_times()
    }

    /// Leaves a file alone that was stored before the time asked for. It cannot
    /// have changed later.
    pub fn is_too_old(&mut self, rel: &str, stored: i64) -> bool {
        let too_old = self.filter.is_too_old(stored);
        if too_old {
            self.ignore(rel);
        }
        too_old
    }

    fn ignore(&mut self, rel: &str) {
        self.keep.insert(rel.to_string());
        Stats::add(&self.stats.files_ignored, 1);
    }

    fn target(&mut self, rel: &str) -> Result<PathBuf> {
        let target = join_safe(&self.root, rel)?;
        if !self.cfg.options.dry_run {
            ensure_no_symlink_parents(&self.root, &target, &mut self.safe)?;
        }
        Ok(target)
    }

    fn report(&self, rel: &str, result: Result<()>) {
        if let Err(e) = result {
            Stats::add(&self.stats.errors, 1);
            self.cfg.events.warn(format!("{rel}: {}", e.full()));
        }
    }

    /// Directories come before what is in them.
    pub fn dir(&mut self, rel: &str, meta: Option<Meta>) {
        if !self.keep.insert(rel.to_string()) {
            return;
        }
        Stats::add(&self.stats.dirs, 1);
        if self.cfg.options.dry_run {
            return;
        }
        let made = self.target(rel).and_then(|target| {
            make_dir(&target, self.cfg.options.delete, self.pool.removal())?;
            self.dirs.extend(meta.map(|meta| (target, meta)));
            Ok(())
        });
        self.report(rel, made);
    }

    pub fn file(&mut self, remote: Remote) {
        if remote.precision != 0 && !self.filter.wants(&remote.meta) {
            return self.ignore(&remote.rel);
        }
        self.keep.insert(remote.rel.clone());
        Stats::add(&self.stats.files, 1);
        Stats::add(&self.stats.bytes, remote.size);
        let rel = remote.rel.clone();
        let planned = self.plan(remote);
        self.report(&rel, planned);
    }

    fn plan(&mut self, remote: Remote) -> Result<()> {
        let options = &self.cfg.options;
        let (dry_run, delete) = (options.dry_run, options.delete);
        let whole_file = options.whole_file;
        let perms = self.pool.permissions();
        let target = self.target(&remote.rel)?;
        if let Ok(local) = fs::symlink_metadata(&target) {
            if local.is_file() {
                if self.is_same(&target, &local, &remote) {
                    if !dry_run {
                        remote.meta.correct(&target, &local, perms);
                    }
                    Stats::add(&self.stats.files_unchanged, 1);
                    return Ok(());
                }
            } else if local.is_dir() {
                if !delete {
                    return Err(err!("a directory is in the way")
                        .of(ErrorKind::Conflict)
                        .hint("--delete allows it"));
                }
                let removal = self.pool.removal();
                match dry_run {
                    true => removal.allow(removal.files_in(&target, true))?,
                    false => removal.clear(&target, true)?,
                }
            } else if !dry_run {
                self.pool.removal().remove_file(&target)?;
            }
        }
        if dry_run {
            Stats::add(&self.stats.files_transferred, 1);
            self.cfg.events.emit(Event::File(&remote.rel));
            return Ok(());
        }
        let version = format!(
            "{} {} {:?} {}",
            remote.url.path, remote.size, remote.validator, remote.meta.mtime
        );
        self.pool.add(Item {
            name: remote.rel,
            target,
            size: remote.size,
            meta: remote.meta,
            url: remote.url,
            validator: remote.validator,
            identity: *blake3::hash(version.as_bytes()).as_bytes(),
            digest: remote.digest,
            key: remote.key,
            late: remote.late,
            known: remote.known.filter(|_| !whole_file),
        });
        Ok(())
    }

    fn is_same(&self, target: &Path, local: &fs::Metadata, remote: &Remote) -> bool {
        if local.len() != remote.size {
            return false;
        }
        if self.cfg.options.checksum {
            // Without a checksum there is no way to know.
            let digest = remote.digest.as_ref();
            let file = || fs::File::open(target).map_err(Into::into);
            return digest.is_some_and(|d| file().and_then(|f| d.check(f)).is_ok());
        }
        let time = local.modified().map(meta::system_time_ns);
        time.is_ok_and(|t| (t - remote.meta.mtime).abs() < remote.precision)
    }

    /// Everything was listed and loaded, or some of it was not `listed`.
    pub fn finish(self, listed: bool) {
        let options = &self.cfg.options;
        if !options.dry_run {
            for (dir, meta) in self.dirs.iter().rev() {
                let _ = meta.apply(dir, None, self.pool.permissions());
            }
        }
        if options.delete && listed {
            let (stats, events) = (&self.stats, &self.cfg.events);
            let (keep, filter) = (&self.keep, &self.filter);
            let removal = self.pool.removal();
            delete_extraneous(removal, keep, filter, options.dry_run, stats, events);
        } else if options.delete {
            self.cfg
                .events
                .warn("the source could not be read completely, nothing was deleted");
        }
    }
}
