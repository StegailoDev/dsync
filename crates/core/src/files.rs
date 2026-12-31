//! Lists the files at a place, and removes some of them.
//!
//! Sessions with a server have a role each. After the handshake, on the control
//! stream:
//! * `Role::List`: the server sends `WARN`*, `ENTRIES`* and `LIST_END`;
//! * `Role::Remove`: the client sends `REMOVE`*, and then the server `REMOVED`*.
//!
//! Instead of all that, the server may send an `ERROR`.

use crate::error::{Context, Error, Result};
use crate::event::{Event, Events};
use crate::filter::Filter;
use crate::meta::ns_to_system_time;
use crate::proto::{self, *};
use crate::receiver::{ensure_no_symlink_parents, remove_file};
use crate::scan::{join_safe, walk};
use crate::session::{Config, Location, Report, Session, at, check_login, error_from};
use crate::stats::{Failed, Stats};
use crate::tasks;
use crate::wire::{self, Dec, Frame, read_frame};
use crate::{ErrorKind, bail, clean, err, misuse, web};
use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind::{NotADirectory, NotFound};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

const FRAME_BYTES: usize = 256 * 1024;

/// A file at a place, see [`list`](crate::list).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Entry {
    /// Below the place, with `/` between names.
    pub path: String,
    pub size: u64,
    /// When the contents were modified, which a copy keeps. For an object in S3
    /// that dsync has not stored, when that was done.
    pub mtime: SystemTime,
}

impl Entry {
    pub(crate) fn new(path: String, size: u64, mtime: i64) -> Self {
        Self {
            path,
            size,
            mtime: ns_to_system_time(mtime),
        }
    }
}

/// What became of a file that is to be removed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Removed,
    /// There is no such file.
    Missing,
    Failed(Failed),
}

pub async fn list(place: &str, cfg: &Config) -> Result<Vec<Entry>> {
    let place = Location::parse_inner(place)?;
    check_login(&place, None, cfg)?;
    let mut entries = match &place {
        Location::Web(_) => misuse!("files on web and FTP servers cannot be listed"),
        Location::S3(place) => web::s3_list(place, cfg).await?,
        Location::Local(path) => {
            let root = directory(path, path)?;
            let (options, shown) = (cfg.options.clone(), path.clone());
            let read = move || list_local(&root, &shown, &options);
            let (entries, warnings) = tasks::spawn_blocking(read).await??;
            warnings.iter().for_each(|w| cfg.events.warn(w));
            entries
                .into_iter()
                .map(|e| Entry::new(e.path, e.size, e.meta.mtime))
                .collect()
        }
        remote => {
            let mut session = start(remote, Role::List, cfg).await?;
            let result = receive_list(&mut session, &cfg.events).await;
            session.end().await;
            result.map_err(|e| at(remote, e))?
        }
    };
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

pub async fn remove(place: &str, paths: Vec<String>, cfg: &Config) -> Result<Report> {
    let started = Instant::now();
    let place = Location::parse_inner(place)?;
    check_login(&place, None, cfg)?;
    let mut seen = HashSet::new();
    let paths: Vec<_> = paths
        .into_iter()
        .filter(|p| seen.insert(p.clone()))
        .collect();
    let paths = Arc::new(paths);
    let dry_run = cfg.options.dry_run;
    let mut report = Report {
        push: true,
        ..Report::default()
    };
    let outcomes = match &place {
        Location::Web(_) => misuse!("files on web and FTP servers cannot be removed"),
        Location::S3(place) => web::s3_remove(place, &paths, cfg).await?,
        Location::Local(path) => {
            let (root, paths) = (directory(path, path)?, paths.clone());
            let work = move || remove_local(&root, &paths, dry_run);
            tasks::spawn_blocking(work).await?
        }
        remote => {
            let mut session = start(remote, Role::Remove, cfg).await?;
            let result = request_removal(&mut session, &paths).await;
            let net = session.end().await;
            report.udp_tx = net.udp_tx;
            report.udp_rx = net.udp_rx;
            report.rtt = net.rtt;
            report.lost_packets = net.lost;
            report.connections = net.connections;
            result.map_err(|e| at(remote, e))?
        }
    };
    let stats = Stats::default();
    tell(&paths, &outcomes, &cfg.events, &stats);
    report.receiver = stats.totals();
    report.failed = stats.all_failed();
    report.elapsed = started.elapsed();
    Ok(report)
}

/// Reports and counts what was done.
fn tell(paths: &[String], outcomes: &[Outcome], events: &Events, stats: &Stats) {
    for (path, outcome) in paths.iter().zip(outcomes) {
        match outcome {
            Outcome::Removed => {
                Stats::add(&stats.files_deleted, 1);
                events.emit(Event::Deleted(path));
            }
            Outcome::Missing => {}
            Outcome::Failed(e) => {
                events.warn(format!("cannot delete {path}: {}", e.message));
                stats.failed(std::slice::from_ref(e));
            }
        }
    }
}

/// The directory at `path`. Errors call it `shown`: clients of a daemon need not
/// know where its root is.
pub fn directory(path: &str, shown: &str) -> Result<PathBuf> {
    let root = PathBuf::from(if path.is_empty() { "." } else { path });
    match fs::metadata(&root) {
        Ok(meta) if meta.is_dir() => Ok(root),
        Ok(_) => Err(err!("{shown} is not a directory").of(ErrorKind::Conflict)),
        Err(e) if e.kind() == NotFound => {
            Err(err!("there is no directory {shown}").of(ErrorKind::NotFound))
        }
        Err(e) => Err(Error::from(e).context(format!("cannot read {shown}"))),
    }
}

/// Copies were created when they were made, so only the time in the list counts.
pub fn filter(options: &Options) -> Result<Filter> {
    Filter::new(&Options {
        time: FileTime::Modified,
        ..options.clone()
    })
}

/// All files, and warnings about what could not be read.
fn list_local(
    root: &Path,
    shown: &str,
    options: &Options,
) -> Result<(Vec<proto::Entry>, Vec<String>)> {
    // Below, this would only be a warning.
    fs::read_dir(root).with_ctx(|| format!("cannot read {shown}"))?;
    let filter = filter(options)?;
    let (mut entries, mut warnings) = (Vec::new(), Vec::new());
    walk(
        root,
        "",
        &filter,
        &mut entries,
        &mut warnings,
        &mut Vec::new(),
    );
    tasks::check()?;
    entries.retain(|e| e.kind == Kind::File);
    Ok((entries, warnings))
}

/// Removes files, but no directories. It does not matter if one is not there.
fn remove_local(root: &Path, paths: &[String], dry_run: bool) -> Vec<Outcome> {
    let mut safe = HashSet::new();
    let mut remove = |path: &String| -> Result<Outcome> {
        let abs = join_safe(root, path)
            .map_err(|_| err!("not a path below the directory").of(ErrorKind::Usage))?;
        ensure_no_symlink_parents(root, &abs, &mut safe)?;
        let result = match fs::symlink_metadata(&abs) {
            Ok(meta) if meta.is_dir() => {
                return Err(err!("it is a directory").of(ErrorKind::Conflict));
            }
            Ok(_) if dry_run => Ok(()),
            Ok(_) => remove_file(&abs),
            Err(e) => Err(e),
        };
        match result {
            Ok(()) => Ok(Outcome::Removed),
            Err(e) if matches!(e.kind(), NotFound | NotADirectory) => Ok(Outcome::Missing),
            Err(e) => Err(e.into()),
        }
    };
    let mut or_failed = |path: &String| {
        let result = tasks::check().and_then(|()| remove(path));
        result.unwrap_or_else(|e| Outcome::Failed(Failed::new(path, &e)))
    };
    paths.iter().map(&mut or_failed).collect()
}

pub async fn start(remote: &Location, role: Role, cfg: &Config) -> Result<Session> {
    let mut cfg = cfg.clone();
    // More would only help with file contents.
    cfg.connections = 1;
    Session::start(remote, role, 0, &cfg, Arc::default()).await
}

pub type Control<'a> = (&'a mut quinn::SendStream, &'a mut quinn::RecvStream);

pub fn control(session: &mut Session) -> Result<Control<'_>> {
    let control = session.control.as_mut();
    let (cs, cr) = control.ok_or_else(|| err!("no session"))?;
    Ok((cs, cr))
}

async fn receive_list(session: &mut Session, events: &Events) -> Result<Vec<Entry>> {
    let features = session.features;
    let (_, cr) = control(session)?;
    let (mut entries, mut buf) = (Vec::new(), Vec::new());
    loop {
        match read_frame(cr, &mut buf).await? {
            Some(T_WARN) => events.warn(Dec::new(&buf).str()?),
            Some(T_ENTRIES) => {
                let mut d = Dec::new(&buf);
                for _ in 0..d.var()? {
                    let e = proto::Entry::decode(&mut d, features)?;
                    entries.push(Entry::new(e.path, e.size, e.meta.mtime));
                }
            }
            Some(T_LIST_END) => return Ok(entries),
            Some(T_ERROR) => return Err(error_from(&buf)),
            _ => bail!("the list ended early"),
        }
    }
}

async fn request_removal(session: &mut Session, paths: &[String]) -> Result<Vec<Outcome>> {
    let features = session.features;
    let (cs, cr) = control(session)?;
    let put = |path: &String, f: &mut Frame| {
        f.str(path);
    };
    send_all(cs, T_REMOVE, paths, put).await?;
    let get = |d: &mut Dec<'_>| {
        Ok(match d.u8()? {
            0 => Outcome::Removed,
            1 => Outcome::Missing,
            _ => {
                let e = Error::new(d.str()?);
                let kind = match features & F_DETAILS {
                    0 => ErrorKind::Other,
                    _ => ErrorKind::from_name(d.str()?),
                };
                Outcome::Failed(Failed::new("", &e.of(kind)))
            }
        })
    };
    let mut outcomes = receive_all(cr, T_REMOVED, get).await?;
    if outcomes.len() != paths.len() {
        bail!("unexpected answer");
    }
    for (path, outcome) in paths.iter().zip(&mut outcomes) {
        if let Outcome::Failed(e) = outcome {
            e.path.clone_from(path);
        }
    }
    Ok(outcomes)
}

/// The server's part, after the handshake. Returns once the client has it all.
pub async fn serve(
    conn: &quinn::Connection,
    (mut cs, mut cr): (quinn::SendStream, quinn::RecvStream),
    role: Role,
    (root, shown): (PathBuf, String),
    options: Options,
    features: u64,
    events: &Events,
) -> Result<()> {
    let work = async {
        if role == Role::List {
            let read = move || list_local(&root, &shown, &options);
            let (entries, warnings) = tasks::spawn_blocking(read).await??;
            return send_list(&mut cs, &entries, &warnings, features).await;
        }
        if role == Role::Clean {
            return clean::serve((&mut cs, &mut cr), root, options, events).await;
        }
        let paths = receive_all(&mut cr, T_REMOVE, |d| Ok(d.str()?.to_string())).await?;
        let work = move || {
            let outcomes = remove_local(&root, &paths, options.dry_run);
            (paths, outcomes)
        };
        let (paths, outcomes) = tasks::spawn_blocking(work).await?;
        tell(&paths, &outcomes, events, &Stats::default());
        let put = |outcome: &Outcome, f: &mut Frame| {
            match outcome {
                Outcome::Removed => f.u8(0),
                Outcome::Missing => f.u8(1),
                Outcome::Failed(e) => f.u8(2).str(&e.message),
            };
            if let (Outcome::Failed(e), true) = (outcome, features & F_DETAILS != 0) {
                f.str(e.kind.as_str());
            }
        };
        send_all(&mut cs, T_REMOVED, &outcomes, put).await
    };
    let result = work.await;
    if let Err(e) = &result {
        // If the client is gone, that is what went wrong.
        let _ = wire::write(&mut cs, error_frame(e).finish()).await;
    }
    let _ = cs.finish();
    let _ = cs.stopped().await;
    let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
    result
}

async fn send_list(
    cs: &mut quinn::SendStream,
    entries: &[proto::Entry],
    warnings: &[String],
    features: u64,
) -> Result<()> {
    for warning in warnings {
        let mut f = Frame::new(T_WARN);
        f.str(warning);
        wire::write(cs, f.finish()).await?;
    }
    let mut entries = entries.iter().peekable();
    while entries.peek().is_some() {
        let mut body = Frame::new(0);
        let mut count = 0;
        while let Some(entry) = entries.next_if(|_| body.len() < FRAME_BYTES) {
            entry.encode(&mut body, features);
            count += 1;
        }
        let mut f = Frame::with_capacity(T_ENTRIES, body.len() + 10);
        f.var(count).raw(&body.finish()[5..]);
        wire::write(cs, f.finish()).await?;
    }
    wire::write(cs, Frame::new(T_LIST_END).finish()).await
}

/// Sends items in frames that begin with whether they are the last one.
pub async fn send_all<T>(
    cs: &mut quinn::SendStream,
    ty: u8,
    items: &[T],
    put: impl Fn(&T, &mut Frame),
) -> Result<()> {
    let mut items = items.iter().peekable();
    loop {
        let mut body = Frame::new(0);
        while let Some(item) = items.next_if(|_| body.len() < FRAME_BYTES) {
            put(item, &mut body);
        }
        let last = items.peek().is_none();
        let mut f = Frame::with_capacity(ty, body.len() + 1);
        f.u8(u8::from(last)).raw(&body.finish()[5..]);
        wire::write(cs, f.finish()).await?;
        if last {
            return Ok(());
        }
    }
}

pub async fn receive_all<T>(
    cr: &mut quinn::RecvStream,
    ty: u8,
    get: impl Fn(&mut Dec<'_>) -> Result<T>,
) -> Result<Vec<T>> {
    let (mut items, mut buf) = (Vec::new(), Vec::new());
    loop {
        match read_frame(cr, &mut buf).await? {
            Some(t) if t == ty => {}
            Some(T_ERROR) => return Err(error_from(&buf)),
            _ => bail!("the connection ended early"),
        }
        let mut d = Dec::new(&buf);
        let last = d.u8()? != 0;
        while !d.is_empty() {
            items.push(get(&mut d)?);
        }
        if last {
            return Ok(items);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// So that they can be used in tasks.
    #[test]
    fn futures_are_send() {
        fn check(_: impl Send) {}
        let cfg = Config::default();
        check(crate::list_async("x", &cfg));
        check(crate::remove_async("x", &["y"], &cfg));
        check(crate::clean_async("x", Duration::ZERO, &cfg));
        check(crate::remove_async("x", &["y".to_string()], &cfg));
    }
}
