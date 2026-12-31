//! What is in a watched directory, kept current.

use crate::error::Result;
use crate::event::Events;
use crate::filter::Filter;
use crate::partial::is_temporary;
use crate::proto::{Entry, Kind, Options};
use crate::scan::{entry_from_meta, join_safe, walk};
use crate::tasks;
use notify::Watcher;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::ErrorKind::{NotADirectory, NotFound};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::mpsc;

/// Changes that belong together often come in quick succession.
const SETTLE: Duration = Duration::from_millis(5);
const SETTLE_AT_MOST: Duration = Duration::from_millis(100);
/// How often everything is looked at, in case a change was missed: at least
/// this much apart, and for at most a fiftieth of the time.
const LOOK_AGAIN: Duration = Duration::from_secs(10);
/// The same if the system does not tell about changes.
const LOOK: Duration = Duration::from_secs(1);
/// A file from this size on that is being written is left alone for a moment.
const LARGE: u64 = 1 << 20;
const WRITTEN_JUST_NOW: Duration = Duration::from_millis(300);
/// But not forever: this long, and as long as writing it would take at the
/// speed (in bytes per second) of a slow disk.
const WRITTEN_AT_MOST: Duration = Duration::from_secs(3);
const WRITTEN_AT_LEAST: f64 = 50e6;

/// Tells versions of an entry apart, on the same side.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sig {
    pub kind: Kind,
    /// Only of files, like the time.
    pub size: u64,
    pub mtime: i64,
    /// Permissions and Windows attributes, if they are copied.
    pub mode: u32,
    pub link: String,
}

impl Sig {
    pub fn of(e: &Entry, permissions: bool) -> Self {
        let file = e.kind == Kind::File;
        let mode = match e.kind {
            Kind::Symlink => 0,
            _ if !permissions => 0,
            _ => e.meta.mode | e.meta.attributes.map_or(0, |a| (a & 0xff) + 1) << 16,
        };
        Self {
            kind: e.kind,
            size: if file { e.size } else { 0 },
            mtime: if file { e.meta.mtime } else { 0 },
            mode,
            link: e.link.clone(),
        }
    }

    /// Whether entries on both sides are taken for the same, as when files are
    /// copied once.
    pub fn same_as(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.size == other.size
            && self.link == other.link
            && (self.mtime - other.mtime).abs() < 1_000
    }

    /// Whether this is what there is at `path`, or nothing for `None`.
    pub fn is_at(expected: Option<&Self>, path: &Path) -> bool {
        let meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(e) => return expected.is_none() && matches!(e.kind(), NotFound | NotADirectory),
        };
        let Some(expected) = expected else {
            return false;
        };
        match expected.kind {
            Kind::Dir => meta.is_dir(),
            Kind::Symlink => fs::read_link(path).is_ok_and(|l| l == Path::new(&expected.link)),
            Kind::File => {
                let mtime = meta.modified().map(crate::meta::system_time_ns);
                meta.is_file()
                    && meta.len() == expected.size
                    && mtime.is_ok_and(|mtime| mtime == expected.mtime)
            }
            // Never here, as times do not go together with this.
            Kind::Ignored => false,
        }
    }
}

/// Everything below a path, in an ordered map.
pub fn below(path: &str) -> Range<String> {
    // The character after `/`.
    format!("{path}/")..format!("{path}0")
}

pub fn parent(path: &str) -> Option<&str> {
    path.rsplit_once('/').map(|(parent, _)| parent)
}

#[derive(Default)]
pub struct Changes {
    /// Counts up.
    pub seq: u64,
    pub removed: Vec<String>,
    pub changed: Vec<Entry>,
}

#[derive(Default)]
struct Current {
    entries: BTreeMap<String, Entry>,
    seq: u64,
    changes: Vec<(String, Option<Entry>)>,
}

pub struct Index {
    pub root: PathBuf,
    filter: Filter,
    permissions: bool,
    current: Mutex<Current>,
    tx: mpsc::UnboundedSender<Changes>,
    events: Events,
    /// What the user was told about already.
    warned: Mutex<HashSet<String>>,
}

impl Index {
    /// Also returns where the changes arrive, the first of which are all entries.
    pub fn new(
        root: &Path,
        options: &Options,
        events: Events,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<Changes>)> {
        let (tx, rx) = mpsc::unbounded_channel();
        let index = Self {
            root: root.to_path_buf(),
            filter: Filter::new(options)?,
            permissions: options.preserve_perms,
            current: Mutex::default(),
            tx,
            events,
            warned: Mutex::default(),
        };
        Ok((Arc::new(index), rx))
    }

    pub fn sig(&self, e: &Entry) -> Sig {
        Sig::of(e, self.permissions)
    }

    pub fn sig_at(&self, path: &str) -> Option<Sig> {
        let current = self.current.lock().expect("index lock");
        current.entries.get(path).map(|e| self.sig(e))
    }

    /// The entries that there are at these paths.
    pub fn entries<'a>(&self, paths: impl Iterator<Item = &'a String>) -> Vec<Entry> {
        let current = self.current.lock().expect("index lock");
        paths
            .filter_map(|p| current.entries.get(p).cloned())
            .collect()
    }

    fn ignored(&self, path: &str, is_dir: bool) -> bool {
        let mut end = 0;
        path.split('/').any(|name| {
            end += name.len();
            let rel = &path[..end];
            let last = end == path.len();
            end += 1;
            is_temporary(name) || self.filter.excludes(rel, is_dir || !last)
        })
    }

    /// Reads the whole directory, which need not exist, for the first time.
    pub fn scan(&self) {
        let entries = self.walk(&self.root, "");
        let mut current = self.current.lock().expect("index lock");
        current.entries = entries
            .iter()
            .map(|e| (e.path.clone(), e.clone()))
            .collect();
        current.seq += 1;
        let _ = self.tx.send(Changes {
            seq: current.seq,
            removed: Vec::new(),
            changed: entries,
        });
    }

    fn walk(&self, dir: &Path, prefix: &str) -> Vec<Entry> {
        let (mut entries, mut warnings, mut failed) = (Vec::new(), Vec::new(), Vec::new());
        if !fs::symlink_metadata(dir).is_err_and(|e| e.kind() == NotFound) {
            walk(
                dir,
                prefix,
                &self.filter,
                &mut entries,
                &mut warnings,
                &mut failed,
            );
        }
        for warning in warnings {
            let mut warned = self.warned.lock().expect("warnings lock");
            if warned.insert(warning.clone()) {
                self.events.warn(&warning);
            }
        }
        entries
    }

    /// Looks at everything again.
    pub fn rescan(&self) {
        let found = self.walk(&self.root, "");
        let differs: BTreeSet<String> = {
            let current = self.current.lock().expect("index lock");
            let old = &current.entries;
            let changed = |e: &&Entry| {
                let old = old.get(&e.path);
                old.is_none_or(|old| self.sig(old) != self.sig(e))
            };
            let changed = found.iter().filter(changed).map(|e| e.path.clone());
            let paths: HashSet<&str> = found.iter().map(|e| &e.path[..]).collect();
            let gone = old.keys().filter(|p| !paths.contains(&p[..])).cloned();
            changed.chain(gone).collect()
        };
        // Things may have changed since they were read above.
        self.refresh(differs.iter());
    }

    /// Looks at these paths. Returns the number of the last changes, after which
    /// all that was found has been reported.
    pub fn refresh<'a>(&self, paths: impl Iterator<Item = &'a String>) -> u64 {
        let mut current = self.current.lock().expect("index lock");
        for path in paths {
            self.look_at(path, &mut current);
        }
        let changes = std::mem::take(&mut current.changes);
        if !changes.is_empty() {
            current.seq += 1;
            let mut removed = Vec::new();
            let mut changed = Vec::new();
            for (path, entry) in changes {
                match entry {
                    Some(entry) => changed.push(entry),
                    None => removed.push(path),
                }
            }
            // Something can be gone and there again.
            let there: HashSet<&str> = changed.iter().map(|e| &e.path[..]).collect();
            removed.retain(|p| !there.contains(&p[..]));
            let _ = self.tx.send(Changes {
                seq: current.seq,
                removed,
                changed,
            });
        }
        current.seq
    }

    fn look_at(&self, path: &str, current: &mut Current) {
        // If its directory is new, all of that is.
        let mut path = path;
        for (i, _) in path.match_indices('/') {
            match current.entries.get(&path[..i]) {
                Some(e) if e.kind == Kind::Dir => {}
                Some(_) => return,
                None => {
                    path = &path[..i];
                    break;
                }
            }
        }
        let Ok(abs) = join_safe(&self.root, path) else {
            return;
        };
        let meta = match fs::symlink_metadata(&abs) {
            Ok(meta) => meta,
            Err(e) if matches!(e.kind(), NotFound | NotADirectory) => {
                return self.remove(path, true, current);
            }
            Err(_) => return,
        };
        let ft = meta.file_type();
        if self.ignored(path, ft.is_dir()) {
            return;
        }
        let mut link = String::new();
        let kind = if ft.is_symlink() {
            let target = fs::read_link(&abs).ok();
            match target.as_ref().and_then(|t| t.to_str()) {
                Some(target) if cfg!(unix) => link = target.to_string(),
                _ => return,
            }
            Kind::Symlink
        } else if ft.is_dir() {
            Kind::Dir
        } else if ft.is_file() {
            Kind::File
        } else {
            return;
        };
        let entry = entry_from_meta(kind, path.to_string(), &abs, &meta, link);
        let old = current.entries.get(path);
        if old.is_some_and(|old| self.sig(old) == self.sig(&entry)) {
            return;
        }
        let was_dir = old.is_some_and(|old| old.kind == Kind::Dir);
        if was_dir && kind != Kind::Dir {
            self.remove(path, false, current);
        }
        let mut new = vec![entry];
        if kind == Kind::Dir && !was_dir {
            new.extend(self.walk(&abs, path));
        }
        for entry in new {
            current
                .changes
                .push((entry.path.clone(), Some(entry.clone())));
            current.entries.insert(entry.path.clone(), entry);
        }
    }

    /// Removes what is below `path`, and `path` itself if `all`.
    fn remove(&self, path: &str, all: bool, current: &mut Current) {
        let range = current.entries.range(below(path));
        let mut gone: Vec<String> = range.map(|(path, _)| path.clone()).collect();
        if all && current.entries.contains_key(path) {
            gone.push(path.to_string());
        }
        for path in gone {
            current.entries.remove(&path);
            current.changes.push((path, None));
        }
    }
}

enum Told {
    Changed(PathBuf),
    /// Some changes were missed.
    Missed,
}

/// Notices changes. Starts before the first [`Index::scan`], so that none is
/// lost in between.
pub struct Watch {
    rx: mpsc::UnboundedReceiver<Told>,
    /// Stops when dropped.
    watcher: Option<notify::RecommendedWatcher>,
    root: PathBuf,
}

impl Watch {
    pub fn start(root: &Path, events: &Events) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        // The paths of the changes start with this one.
        let root = std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf());
        let start = || -> Result<notify::RecommendedWatcher> {
            let handler = move |event: notify::Result<notify::Event>| match event {
                Ok(e) if e.need_rescan() => {
                    let _ = tx.send(Told::Missed);
                }
                // Reading changes nothing.
                Ok(e) if e.kind.is_access() => {}
                Ok(e) => {
                    for path in e.paths {
                        let _ = tx.send(Told::Changed(path));
                    }
                }
                Err(_) => {
                    let _ = tx.send(Told::Missed);
                }
            };
            let mut watcher = notify::recommended_watcher(handler)?;
            watcher.watch(&root, notify::RecursiveMode::Recursive)?;
            Ok(watcher)
        };
        let watcher = start()
            .map_err(|e| {
                events.warn(format!(
                    "the system does not tell about changes in {} ({e}); looking for them instead",
                    root.display()
                ));
            })
            .ok();
        Self { rx, watcher, root }
    }

    /// Keeps the index current until dropped.
    pub async fn run(mut self, index: Arc<Index>) {
        // Large files that are being written, and since when.
        let mut busy = HashMap::<String, Instant>::new();
        let mut pause = LOOK_AGAIN;
        let mut next = Instant::now() + pause;
        loop {
            let until = match busy.is_empty() {
                true => next,
                false => next.min(Instant::now() + SETTLE_AT_MOST),
            };
            let mut paths: BTreeSet<String> = busy.keys().cloned().collect();
            let mut missed = false;
            let told = self.next(until).await;
            if let Some(told) = told {
                missed |= self.note(told, &mut paths);
                let end = Instant::now() + SETTLE_AT_MOST;
                while let Some(told) = self.next(end.min(Instant::now() + SETTLE)).await {
                    missed |= self.note(told, &mut paths);
                    if Instant::now() >= end {
                        break;
                    }
                }
            }
            if missed || Instant::now() >= next {
                let index = index.clone();
                let started = Instant::now();
                let _ = tasks::spawn_blocking(move || index.rescan()).await;
                let least = match self.watcher {
                    Some(_) => LOOK_AGAIN,
                    None => LOOK,
                };
                pause = least.max(started.elapsed() * 50);
                next = Instant::now() + pause;
            }
            if paths.is_empty() {
                continue;
            }
            let looked = {
                let index = index.clone();
                let busy = std::mem::take(&mut busy);
                tasks::spawn_blocking(move || {
                    let busy: HashMap<_, _> = paths
                        .iter()
                        .filter(|path| being_written(&index.root, path, busy.get(*path)))
                        .map(|path| {
                            let since = busy.get(path).copied();
                            (path.clone(), since.unwrap_or_else(Instant::now))
                        })
                        .collect();
                    index.refresh(paths.iter().filter(|p| !busy.contains_key(*p)));
                    busy
                })
            };
            busy = looked.await.unwrap_or_default();
        }
    }

    async fn next(&mut self, until: Instant) -> Option<Told> {
        // Without a watcher, nothing arrives.
        if self.watcher.is_none() {
            tokio::time::sleep_until(until.into()).await;
            return None;
        }
        tokio::time::timeout_at(until.into(), self.rx.recv())
            .await
            .ok()
            .flatten()
    }

    /// Returns whether everything has to be looked at.
    fn note(&self, told: Told, paths: &mut BTreeSet<String>) -> bool {
        let Told::Changed(path) = told else {
            return true;
        };
        let Ok(rel) = path.strip_prefix(&self.root) else {
            return true;
        };
        let parts: Option<Vec<&str>> = rel.iter().map(|part| part.to_str()).collect();
        // Other names cannot be copied. The directory itself is not an entry.
        if let Some(parts) = parts.filter(|p| !p.is_empty()) {
            if !parts.iter().any(|name| is_temporary(name)) {
                paths.insert(parts.join("/"));
            }
        }
        false
    }
}

fn being_written(root: &Path, path: &str, since: Option<&Instant>) -> bool {
    let Ok(meta) = fs::symlink_metadata(root.join(path)) else {
        return false;
    };
    let most = WRITTEN_AT_MOST + Duration::from_secs_f64(meta.len() as f64 / WRITTEN_AT_LEAST);
    let written = meta
        .modified()
        .ok()
        .and_then(|t| SystemTime::now().duration_since(t).ok());
    meta.is_file()
        && meta.len() >= LARGE
        && written.is_some_and(|ago| ago < WRITTEN_JUST_NOW)
        && since.is_none_or(|since| since.elapsed() < most)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_changes() {
        let dir = std::env::temp_dir().join(format!("dsync-index-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("a/b")).unwrap();
        fs::write(dir.join("a/b/1"), "1").unwrap();
        fs::write(dir.join("a-b"), "1").unwrap();
        let options = Options {
            excludes: vec!["skip/".into()],
            ..Options::default()
        };
        let (index, mut rx) = Index::new(&dir, &options, Events::default()).unwrap();
        let mut next = || {
            let c = rx.try_recv().ok()?;
            let mut changed: Vec<_> = c.changed.into_iter().map(|e| e.path).collect();
            changed.sort();
            let mut removed = c.removed;
            removed.sort();
            Some((c.seq, changed.join(" "), removed.join(" ")))
        };
        let text = |seq, a: &str, b: &str| Some((seq, a.to_string(), b.to_string()));
        index.scan();
        assert_eq!(next(), text(1, "a a-b a/b a/b/1", ""));
        let look = |paths: &[&str]| {
            let paths: Vec<_> = paths.iter().map(|p| p.to_string()).collect();
            index.refresh(paths.iter())
        };
        assert_eq!(look(&["a/b/1", "a/none"]), 1);
        assert_eq!(next(), None);
        // A file in a new directory, and one that is ignored.
        fs::create_dir_all(dir.join("n/skip")).unwrap();
        fs::write(dir.join("n/skip/2"), "2").unwrap();
        fs::write(dir.join("n/3"), "3").unwrap();
        assert_eq!(look(&["n/skip/2", "n/3"]), 2);
        assert_eq!(next(), text(2, "n n/3", ""));
        // A directory that becomes a file. Its neighbour stays.
        fs::remove_dir_all(dir.join("a")).unwrap();
        fs::write(dir.join("a"), "file").unwrap();
        index.rescan();
        assert_eq!(next(), text(3, "a", "a/b a/b/1"));
        fs::remove_dir_all(&dir).unwrap();
        index.rescan();
        assert_eq!(next(), text(4, "", "a a-b n n/3"));
    }
}
