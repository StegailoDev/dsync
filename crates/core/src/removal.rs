//! What becomes of files that are replaced or deleted at a destination: whether
//! they are kept in a backup directory, and how many may be deleted.

use crate::error::{Context, Error, Result};
use crate::event::Events;
use crate::meta::Meta;
use crate::partial::{self, Temp};
use crate::proto::Options;
use crate::receiver::{self, ensure_no_symlink_parents};
use crate::session::Config;
use crate::stats::Stats;
use crate::tasks;
use crate::{ErrorKind, bail, err, misuse};
use std::collections::HashSet;
use std::fs::{self, File, Metadata};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;

const ANOTHER: &str = "from an earlier backup; use another --backup-dir";

/// Whether a backup directory is named by itself, not from the destination on.
/// Both sides must see that alike, whatever system they run on.
pub fn is_absolute(dir: &str) -> bool {
    let b = dir.as_bytes();
    dir.starts_with(['/', '\\']) || b.len() > 1 && b[0].is_ascii_alphabetic() && b[1] == b':'
}

/// Whether it is certainly below the destination.
pub fn is_inside(dir: &str) -> bool {
    !is_absolute(dir) && dir.split(['/', '\\']).all(|part| part != "..")
}

/// Checks the settings before anything is done, and makes sure that a backup
/// directory in the destination is not taken for a part of what is copied.
pub fn prepare(cfg: &Config) -> Result<Config> {
    let mut cfg = cfg.clone();
    let Some(dir) = cfg.options.backup_dir.take() else {
        return Ok(cfg);
    };
    let slashes = match cfg!(windows) {
        true => dir.replace('\\', "/"),
        false => dir.clone(),
    };
    let parts = slashes.split('/').filter(|part| !matches!(*part, "" | "."));
    let plain = parts.collect::<Vec<_>>().join("/");
    if plain.is_empty() {
        misuse!("--backup-dir needs the name of a directory, got {dir:?}");
    }
    if is_inside(&slashes) {
        if plain.contains(['*', '?']) {
            misuse!("--backup-dir cannot have * or ? in its name");
        }
        // In .old/monday, there may be a .old/sunday that has to stay, too.
        let whole = match plain.split_once('/') {
            Some((first, _)) if first.starts_with('.') => first,
            _ => &plain,
        };
        cfg.options.excludes.push(format!("/{whole}/"));
        cfg.options.backup_dir = Some(plain);
    } else if cfg.two_way {
        let e = err!("in both directions, --backup-dir has to be inside of the directories");
        let hint = "each side keeps its own old files; give a name like .old";
        return Err(e.of(ErrorKind::Usage).hint(hint));
    } else {
        cfg.options.backup_dir = Some(slashes);
    }
    Ok(cfg)
}

/// Bytes to copy at a time. Nothing can stop that.
const COPY: u64 = 64 << 20;

/// Says that more would be deleted than allowed.
pub fn too_many(files: u64, most: u64) -> Error {
    err!("{files} files would be deleted, but --max-delete allows only {most}")
        .of(ErrorKind::Conflict)
        .hint("dsync -n without --max-delete lists them")
}

/// The same for the user, if everything else is done nevertheless.
pub fn skip(why: &Error, stats: &Stats, events: &Events) {
    let text = format!("nothing was deleted: {}", why.full());
    stats.fail_as(events, "", why, &text);
}

/// Everything that is replaced or deleted below `root` goes through this.
pub struct Removal {
    root: PathBuf,
    backup: Option<PathBuf>,
    /// Links from here on are not followed.
    safe_from: PathBuf,
    most: Option<u64>,
    deleted: Mutex<u64>,
}

impl Removal {
    pub fn new(root: &Path, options: &Options) -> Result<Self> {
        let mut backup = None;
        let mut safe_from = root.to_path_buf();
        if let Some(dir) = &options.backup_dir {
            let path = match is_absolute(dir) {
                true => PathBuf::from(dir),
                false => root.join(dir),
            };
            if is_absolute(dir) && !path.has_root() {
                misuse!("there is no {dir} on this system");
            }
            if !is_inside(dir) {
                let (a, b) = (real(root), real(&path));
                if a.starts_with(&b) || b.starts_with(&a) {
                    let e = err!("the backup directory {dir} and the destination overlap");
                    let hint = "to have it in the destination, give a name like .old";
                    return Err(e.of(ErrorKind::Usage).hint(hint));
                }
                safe_from.clone_from(&path);
            }
            backup = Some(path);
        }
        Ok(Self {
            root: root.to_path_buf(),
            backup,
            safe_from,
            most: options.max_delete,
            deleted: Mutex::new(0),
        })
    }

    /// The destination.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Counts files that are about to be deleted, unless they are too many.
    pub fn allow(&self, files: u64) -> Result<()> {
        let Some(most) = self.most else {
            return Ok(());
        };
        let mut deleted = self.deleted.lock().expect("counter lock");
        if *deleted + files > most {
            return Err(too_many(*deleted + files, most));
        }
        *deleted += files;
        Ok(())
    }

    /// Whether the backup directory is in this one, which must stay then.
    pub fn is_around_backup(&self, dir: &Path) -> bool {
        let backup = self.backup.as_ref();
        backup.is_some_and(|backup| real(backup).starts_with(real(dir)))
    }

    /// How many files deleting something means, if that matters.
    pub fn files_in(&self, path: &Path, is_dir: bool) -> u64 {
        match self.most {
            Some(_) => count_files(path, is_dir),
            None => 0,
        }
    }

    /// Where to keep something. What was kept there before is gone then.
    fn place(&self, backup: &Path, target: &Path) -> Result<PathBuf> {
        let rel = target.strip_prefix(&self.root);
        let rel = rel.map_err(|_| err!("{} is somewhere else", target.display()))?;
        let place = backup.join(rel);
        ensure_no_symlink_parents(&self.safe_from, &place, &mut HashSet::new())?;
        if let Some(dir) = place.parent() {
            fs::create_dir_all(dir).with_ctx(|| format!("cannot create {}", dir.display()))?;
        }
        Ok(place)
    }

    /// Puts a finished file in its place. There is an old or a new version at
    /// every moment.
    pub fn install(&self, tmp: Temp, target: &Path) -> Result<()> {
        let kept = self.keep(target).with_ctx(|| "cannot keep the old file")?;
        let result = tmp.install(target);
        if let (Err(_), Some(kept)) = (&result, kept) {
            // It is still in use.
            let _ = receiver::remove_file(&kept);
        }
        result
    }

    /// Makes the current version of a file appear in the backup directory, too.
    fn keep(&self, target: &Path) -> Result<Option<PathBuf>> {
        let Some(backup) = &self.backup else {
            return Ok(None);
        };
        let meta = match fs::symlink_metadata(target) {
            Ok(meta) if !meta.is_dir() => meta,
            Ok(_) => return Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let place = self.place(backup, target)?;
        make_room(&place)?;
        if fs::hard_link(target, &place).is_err() {
            copy(target, &place, &meta)?;
        }
        Ok(Some(place))
    }

    /// Deletes a file or a link, or moves it to the backup directory.
    pub fn remove_file(&self, target: &Path) -> Result<()> {
        let name = target.file_name().unwrap_or_default().to_string_lossy();
        match &self.backup {
            // Only a part of a file is of no use.
            Some(backup) if partial::unfinished(&name).is_none() => {
                let keep = || move_file(target, &self.place(backup, target)?);
                keep().with_ctx(|| "cannot keep the old file")
            }
            _ => Ok(receiver::remove_file(target)?),
        }
    }

    /// The same for a directory with everything in it.
    pub fn remove_dir(&self, target: &Path) -> Result<()> {
        match &self.backup {
            Some(_) if self.is_around_backup(target) => bail!("the backup directory is in it"),
            Some(backup) => {
                let keep = || move_dir(target, &self.place(backup, target)?);
                keep().with_ctx(|| "cannot keep the old files")
            }
            None => Ok(fs::remove_dir_all(target)?),
        }
    }

    /// Deletes a directory where a file has to be, or the other way round.
    pub fn clear(&self, target: &Path, is_dir: bool) -> Result<()> {
        self.allow(self.files_in(target, is_dir))?;
        match is_dir {
            true => self.remove_dir(target),
            false => self.remove_file(target),
        }
    }
}

fn count_files(path: &Path, is_dir: bool) -> u64 {
    if !is_dir {
        return 1;
    }
    let items = fs::read_dir(path).into_iter().flatten().flatten();
    let count = |item: fs::DirEntry| {
        let is_dir = item.file_type().is_ok_and(|t| t.is_dir());
        count_files(&item.path(), is_dir)
    };
    items.map(count).sum()
}

/// A path without links and `..`, as far as it exists.
fn real(path: &Path) -> PathBuf {
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut rest = Vec::new();
    let mut at = path.as_path();
    loop {
        if let Ok(mut real) = at.canonicalize() {
            for part in rest.into_iter().rev() {
                match part {
                    Component::ParentDir => drop(real.pop()),
                    part => real.push(part),
                }
            }
            return real;
        }
        match (at.parent(), at.components().next_back()) {
            (Some(parent), Some(part)) => {
                rest.push(part);
                at = parent;
            }
            _ => return path,
        }
    }
}

/// Removes an older backup of the same file.
fn make_room(place: &Path) -> Result<()> {
    match fs::symlink_metadata(place) {
        // There may be a lot in it that nobody has anywhere else.
        Ok(meta) if meta.is_dir() => bail!("{} is a directory {ANOTHER}", place.display()),
        Ok(_) => Ok(receiver::remove_file(place)?),
        Err(_) => Ok(()),
    }
}

fn move_file(from: &Path, to: &Path) -> Result<()> {
    make_room(to)?;
    if fs::rename(from, to).is_ok() {
        return Ok(());
    }
    // It may be on another disk.
    copy(from, to, &fs::symlink_metadata(from)?)?;
    Ok(receiver::remove_file(from)?)
}

fn move_dir(from: &Path, to: &Path) -> Result<()> {
    match fs::symlink_metadata(to) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) if fs::read_dir(from)?.next().is_none() => return Ok(fs::remove_dir(from)?),
        Ok(_) => bail!("{} is a file {ANOTHER}", to.display()),
        Err(_) if fs::rename(from, to).is_ok() => return Ok(()),
        Err(_) => fs::create_dir(to).with_ctx(|| format!("cannot create {}", to.display()))?,
    }
    for item in fs::read_dir(from)? {
        let item = item?;
        let to = to.join(item.file_name());
        match item.file_type()?.is_dir() {
            true => move_dir(&item.path(), &to)?,
            false => move_file(&item.path(), &to)?,
        }
    }
    Ok(fs::remove_dir(from)?)
}

fn copy(from: &Path, to: &Path, meta: &Metadata) -> Result<()> {
    if meta.file_type().is_symlink() {
        #[cfg(unix)]
        return Ok(std::os::unix::fs::symlink(fs::read_link(from)?, to)?);
        #[cfg(not(unix))]
        bail!("links cannot be copied");
    }
    let tmp = Temp::new(to)?;
    let from_file = File::open(from)?;
    while std::io::copy(&mut (&from_file).take(COPY), &mut tmp.file())? > 0 {
        tasks::check()?;
    }
    Meta::read(from, meta).apply(tmp.path(), Some(tmp.file()), true)?;
    tmp.install(to)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("dsync-removal-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("dst/a/b")).unwrap();
        dir
    }

    fn options(backup: &str, most: Option<u64>) -> Options {
        Options {
            backup_dir: Some(backup.into()),
            max_delete: most,
            ..Options::default()
        }
    }

    #[test]
    fn names_of_backup_directories() {
        let prepared = |dir: &str, two_way: bool| {
            let mut cfg = Config::default();
            cfg.options.backup_dir = Some(dir.into());
            cfg.two_way = two_way;
            let options = prepare(&cfg)?.options;
            Ok::<_, Error>((options.backup_dir.unwrap(), options.excludes))
        };
        let inside = (".old/1".to_string(), vec!["/.old/".to_string()]);
        assert_eq!(prepared("./.old//1/", false).unwrap(), inside);
        assert_eq!(prepared(".old/1", true).unwrap(), inside);
        let expected = ("a/.old".to_string(), vec!["/a/.old/".to_string()]);
        assert_eq!(prepared("a/.old", true).unwrap(), expected);
        for outside in ["/x", "../x", "a/../../x", "C:/x"] {
            let expected = (outside.to_string(), Vec::new());
            assert_eq!(prepared(outside, false).unwrap(), expected);
            assert!(prepared(outside, true).is_err());
        }
        for bad in ["", ".", "./", "/", "a*"] {
            assert!(prepared(bad, false).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn nothing_leads_out() {
        assert!(is_inside(".old/1") && is_inside("..old"));
        for outside in ["..", "a/..", "a\\..\\..\\x", "..\\x", "\\x", "/x", "c:x"] {
            assert!(!is_inside(outside), "{outside}");
        }
    }

    #[test]
    fn overlapping_directories() {
        let dir = temp_dir("overlap");
        let root = dir.join("dst");
        let at = |path: PathBuf| Removal::new(&root, &options(path.to_str().unwrap(), None));
        assert!(at(dir.join("old/new")).is_ok());
        assert!(at(dir.join("dst-old")).is_ok());
        for bad in ["dst", "dst/old/new", "", "x/../dst/y"] {
            assert!(at(dir.join(bad)).is_err(), "{bad}");
        }
        assert!(Removal::new(&root, &options("../old", None)).is_ok());
        assert!(Removal::new(&root, &options("a/../../dst/x", None)).is_err());
        assert!(Removal::new(&root, &options(".old", None)).is_ok());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn keeps_and_counts() {
        let dir = temp_dir("keep");
        let root = dir.join("dst");
        let write = |path: &str, text: &str| fs::write(root.join(path), text).unwrap();
        let read = |path: &str| fs::read_to_string(root.join(path)).unwrap();
        let removal = Removal::new(&root, &options(".old", Some(3))).unwrap();
        for text in ["1", "2", "3"] {
            let tmp = Temp::new(&root.join("a/f")).unwrap();
            fs::write(tmp.path(), text).unwrap();
            removal.install(tmp, &root.join("a/f")).unwrap();
        }
        assert_eq!((read("a/f"), read(".old/a/f")), ("3".into(), "2".into()));

        // Into a directory that is there by now.
        write("a/b/g", "g");
        write("a/b/.g.dsync-part", "");
        assert_eq!(removal.files_in(&root.join("a"), true), 3);
        removal.clear(&root.join("a"), true).unwrap();
        assert_eq!(
            (read(".old/a/f"), read(".old/a/b/g")),
            ("3".into(), "g".into())
        );
        assert!(!root.join("a").exists());

        // Three were deleted already.
        write("h", "h");
        let e = removal.clear(&root.join("h"), false).unwrap_err();
        assert!(e.message().starts_with("4 files"), "{}", e.message());
        assert_eq!(read("h"), "h");

        // What cannot be kept is not touched.
        write("b", "new");
        fs::create_dir_all(root.join(".old/b/c")).unwrap();
        assert!(removal.remove_file(&root.join("b")).is_err());
        let tmp = Temp::new(&root.join("b")).unwrap();
        assert!(removal.install(tmp, &root.join("b")).is_err());
        assert_eq!(read("b"), "new");
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn does_not_follow_links_in_the_backup() {
        let dir = temp_dir("links");
        let root = dir.join("dst");
        fs::create_dir_all(dir.join("other")).unwrap();
        let removal = Removal::new(&root, &options(".old", None)).unwrap();
        std::os::unix::fs::symlink(dir.join("other"), root.join("x")).unwrap();
        removal.remove_file(&root.join("x")).unwrap();
        assert!(
            fs::symlink_metadata(root.join(".old/x"))
                .unwrap()
                .is_symlink()
        );
        fs::create_dir(root.join("x")).unwrap();
        fs::write(root.join("x/f"), "f").unwrap();
        assert!(removal.remove_file(&root.join("x/f")).is_err());
        assert!(removal.remove_dir(&root.join("x")).is_err());
        assert!(!dir.join("other/f").exists() && root.join("x/f").exists());
        fs::remove_dir_all(dir).unwrap();
    }
}
