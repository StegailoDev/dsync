//! Finds and removes what interrupted transfers have left at a place.
//!
//! In a session with a server, the client sends `CLEAN` with the least age. The
//! server answers with `CLEAN`*, which has a [`Found`] for everything it knows of,
//! or with an `ERROR`.

use crate::error::{Error, Result};
use crate::event::{Event, Events};
use crate::files::{self, Control, control, directory, receive_all, send_all, start};
use crate::filter::Filter;
use crate::meta::{ns_to_system_time, system_time_ns};
use crate::probe::json_string;
use crate::proto::*;
use crate::session::{Config, Location, at, check_login};
use crate::stats::{Failed, failed_as_json};
use crate::tasks;
use crate::wire::{self, Dec, Frame, read_frame};
use crate::{ErrorKind, bail, misuse, partial, web};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Something that an interrupted transfer has left, see [`clean`](crate::clean).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Leftover {
    /// Below the place. In a directory, this is the hidden file that is there, in S3
    /// the object that the upload was to become.
    pub path: String,
    /// The space it takes.
    pub size: u64,
    /// When something was last written to it.
    pub mtime: SystemTime,
}

/// What [`clean`](crate::clean) has found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Cleaned {
    /// With [`Options::dry_run`](crate::Options::dry_run), what would be removed.
    pub removed: Vec<Leftover>,
    /// How many others belong to a transfer that is, or may be, still running.
    pub in_use: u64,
    /// How many others are not old enough.
    pub newer: u64,
    /// What could not be removed, and why.
    pub failed: Vec<Failed>,
}

/// One leftover.
pub enum Found {
    Removed(Leftover),
    InUse,
    Newer,
    Failed(Failed),
}

impl Leftover {
    pub fn new(path: String, size: u64, mtime: i64) -> Self {
        Self {
            path,
            size,
            mtime: ns_to_system_time(mtime),
        }
    }
}

impl Cleaned {
    /// The space that is free now.
    pub fn bytes(&self) -> u64 {
        self.removed.iter().map(|l| l.size).sum()
    }

    /// All of it as one line of JSON. Times are seconds since the Unix epoch.
    pub fn to_json(&self) -> String {
        let one = |l: &Leftover| {
            let mtime = system_time_ns(l.mtime) as f64 / 1e9;
            let path = json_string(&l.path);
            format!(
                "{{\"path\":{path},\"size\":{},\"mtime\":{mtime:.3}}}",
                l.size
            )
        };
        let removed: Vec<_> = self.removed.iter().map(one).collect();
        format!(
            "{{\"removed\":[{}],\"bytes\":{},\"in_use\":{},\"newer\":{},\"failed\":{}}}",
            removed.join(","),
            self.bytes(),
            self.in_use,
            self.newer,
            failed_as_json(&self.failed)
        )
    }

    fn new(all: Vec<Found>, events: &Events) -> Self {
        let mut out = Self::default();
        for found in all {
            match found {
                Found::Removed(leftover) => {
                    events.emit(Event::Deleted(&leftover.path));
                    out.removed.push(leftover);
                }
                Found::InUse => out.in_use += 1,
                Found::Newer => out.newer += 1,
                Found::Failed(e) => {
                    match e.path.is_empty() {
                        true => events.warn(&e.message),
                        false => events.warn(format!("cannot delete {}: {}", e.path, e.message)),
                    }
                    out.failed.push(e);
                }
            }
        }
        out.removed.sort_by(|a, b| a.path.cmp(&b.path));
        out
    }
}

pub async fn clean(place: &str, older_than: Duration, cfg: &Config) -> Result<Cleaned> {
    let place = Location::parse_inner(place)?;
    check_login(&place, None, cfg)?;
    let found = match &place {
        Location::Web(_) => misuse!("dsync leaves nothing on web and FTP servers"),
        Location::S3(place) => web::s3_clean(place, older_than, cfg).await?,
        Location::Local(path) => {
            let root = directory(path, path)?;
            let options = cfg.options.clone();
            let work = move || clean_local(&root, older_than, &options);
            tasks::spawn_blocking(work).await??
        }
        remote => {
            let mut session = start(remote, Role::Clean, cfg).await?;
            let result = async { request(control(&mut session)?, older_than).await };
            let result = result.await;
            session.end().await;
            result.map_err(|e| at(remote, e))?
        }
    };
    Ok(Cleaned::new(found, &cfg.events))
}

fn clean_local(root: &Path, older_than: Duration, options: &Options) -> Result<Vec<Found>> {
    // Below, this is only one of several things that may go wrong.
    fs::read_dir(root)?;
    let filter = Filter::new(options)?;
    let mut out = Vec::new();
    let mut stack = vec![(root.to_path_buf(), String::new())];
    while let Some((dir, prefix)) = stack.pop() {
        tasks::check()?;
        let names = match names(&dir, &prefix, &filter, &mut stack) {
            Ok(names) => names,
            Err(e) => {
                let e = Error::from(e).context("cannot read the directory");
                out.push(Found::Failed(Failed::new(&prefix, &e)));
                continue;
            }
        };
        for rest in partial::rests(&names) {
            tasks::check()?;
            if filter.excludes(&format!("{prefix}{}", rest.target), false) {
                continue;
            }
            let rel = format!("{prefix}{}", rest.names[0]);
            let one = clean_one(&dir, &rest, &rel, older_than, options.dry_run);
            match one {
                Ok(found) => out.extend(found),
                Err(e) => out.push(Found::Failed(Failed::new(&rel, &e.into()))),
            }
        }
    }
    Ok(out)
}

/// The files in a directory whose names say that they are temporary. Adds the
/// directories in it to `stack`.
fn names(
    dir: &Path,
    prefix: &str,
    filter: &Filter,
    stack: &mut Vec<(PathBuf, String)>,
) -> std::io::Result<Vec<String>> {
    let mut names = Vec::new();
    for item in fs::read_dir(dir)? {
        let item = item?;
        let Ok(name) = item.file_name().into_string() else {
            continue;
        };
        let kind = item.file_type()?;
        if kind.is_file() && partial::is_temporary(&name) {
            names.push(name);
        } else if kind.is_dir() {
            let rel = format!("{prefix}{name}");
            if !filter.excludes(&rel, true) {
                stack.push((item.path(), format!("{rel}/")));
            }
        }
    }
    Ok(names)
}

/// Returns `None` if it is gone.
fn clean_one(
    dir: &Path,
    rest: &partial::Rest,
    rel: &str,
    older_than: Duration,
    dry_run: bool,
) -> std::io::Result<Option<Found>> {
    let (mut size, mut changed) = (0, None);
    for name in &rest.names {
        match fs::symlink_metadata(dir.join(name)) {
            Ok(meta) => {
                size += space(&meta);
                changed = changed.max(Some(last_change(&meta)));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    let Some(changed) = changed else {
        return Ok(None);
    };
    let age = SystemTime::now().duration_since(changed);
    let age = age.unwrap_or_default();
    Ok(Some(if age < older_than {
        Found::Newer
    } else if partial::remove(dir, rest, age, dry_run)? {
        let changed = system_time_ns(changed);
        Found::Removed(Leftover::new(rel.into(), size, changed))
    } else {
        Found::InUse
    }))
}

/// Files get their size before their contents.
#[cfg(unix)]
fn space(meta: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    meta.len().min(meta.blocks() * 512)
}

#[cfg(not(unix))]
fn space(meta: &fs::Metadata) -> u64 {
    meta.len()
}

/// A finished file gets its old time before it gets its name.
fn last_change(meta: &fs::Metadata) -> SystemTime {
    let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    #[cfg(unix)]
    let other = {
        use std::os::unix::fs::MetadataExt;
        Some(ns_to_system_time(
            meta.ctime() * 1_000_000_000 + meta.ctime_nsec(),
        ))
    };
    #[cfg(not(unix))]
    let other = meta.created().ok();
    other.map_or(modified, |other| modified.max(other))
}

async fn request((cs, cr): Control<'_>, older_than: Duration) -> Result<Vec<Found>> {
    let mut f = Frame::new(T_CLEAN);
    f.var(older_than.as_millis().try_into().unwrap_or(u64::MAX));
    wire::write(cs, f.finish()).await?;
    receive_all(cr, T_CLEAN, |d| {
        Ok(match d.u8()? {
            0 => Found::Removed(Leftover::new(d.str()?.to_string(), d.var()?, d.i64()?)),
            1 => Found::InUse,
            2 => Found::Newer,
            _ => Found::Failed(Failed {
                path: d.str()?.to_string(),
                kind: ErrorKind::from_name(d.str()?),
                message: d.str()?.to_string(),
            }),
        })
    })
    .await
}

/// The server's part.
pub async fn serve(
    (cs, cr): files::Control<'_>,
    root: PathBuf,
    options: Options,
    events: &Events,
) -> Result<()> {
    let mut buf = Vec::new();
    let Some(T_CLEAN) = read_frame(cr, &mut buf).await? else {
        bail!("unexpected request");
    };
    let older_than = Duration::from_millis(Dec::new(&buf).var()?);
    let work = move || clean_local(&root, older_than, &options);
    let found = tasks::spawn_blocking(work).await??;
    for found in &found {
        if let Found::Removed(leftover) = found {
            events.emit(Event::Deleted(&leftover.path));
        }
    }
    send_all(cs, T_CLEAN, &found, |found, f| {
        match found {
            Found::Removed(l) => f
                .u8(0)
                .str(&l.path)
                .var(l.size)
                .i64(system_time_ns(l.mtime)),
            Found::InUse => f.u8(1),
            Found::Newer => f.u8(2),
            Found::Failed(e) => f.u8(3).str(&e.path).str(e.kind.as_str()).str(&e.message),
        };
    })
    .await
}

pub fn failed(path: &str, e: &Error) -> Found {
    Found::Failed(Failed::new(path, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partial::{SEGMENT, Temp};

    #[test]
    fn removes_only_what_is_left() {
        let dir = std::env::temp_dir().join(format!("dsync-clean-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("a/skipped")).unwrap();
        for name in [
            ".x.dsync-part",
            ".x.dsync-log",
            "a/.y.12-3.dsync-tmp",
            // Without the other one.
            "a/.z.dsync-log",
            "a/.w.dsync-part",
            "a/skipped/.y.12-3.dsync-tmp",
            // Something else.
            "a/.y.dsync-tmp",
            "a/.y.old-3.dsync-tmp",
            "a/y",
        ] {
            fs::write(dir.join(name), b"12345").unwrap();
        }
        let id = [1; 32];
        let resumable = Temp::resumable(&dir.join("big"), 3 * SEGMENT, SEGMENT, &id).unwrap();
        let temp = Temp::new(&dir.join("a/small")).unwrap();

        let clean = |older_than: u64, dry_run: bool| {
            let options = Options {
                dry_run,
                excludes: vec!["skipped/".into()],
                ..Options::default()
            };
            let found = clean_local(&dir, Duration::from_secs(older_than), &options);
            let cleaned = Cleaned::new(found.unwrap(), &Events::default());
            assert_eq!(cleaned.failed, []);
            let paths: Vec<_> = cleaned.removed.into_iter().map(|l| l.path).collect();
            (paths, cleaned.in_use, cleaned.newer)
        };
        let all = [
            ".x.dsync-part",
            "a/.w.dsync-part",
            "a/.y.12-3.dsync-tmp",
            "a/.z.dsync-log",
        ];
        assert_eq!(clean(3600, false), (vec![], 0, 6));
        let (paths, in_use, newer) = clean(0, true);
        assert_eq!(
            (&paths[..], in_use, newer),
            (&all.map(String::from)[..], 2, 0)
        );
        assert_eq!(clean(0, false), (paths, 2, 0));
        assert_eq!(clean(0, false), (vec![], 2, 0));
        assert!(resumable.path().exists() && temp.path().exists());
        drop((resumable, temp));

        let left = |dir: &Path| fs::read_dir(dir).unwrap().count();
        assert_eq!((left(&dir), left(&dir.join("a"))), (1, 4));
        fs::remove_dir_all(&dir).unwrap();
        assert!(clean_local(&dir, Duration::ZERO, &Options::default()).is_err());
    }
}
