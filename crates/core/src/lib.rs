//! dsync: fast, verified, delta-capable file synchronization over QUIC.
//!
//! This is the library behind the `dsync` command. It copies a file or a
//! directory tree between this computer and another one, S3, or a web or FTP
//! server, and transfers only what changed. [`watch`] keeps two directories the
//! same, [`list`] and [`remove`] look after the files at a place, and [`probe`]
//! tells which way to it is the fastest.
//!
//! ```no_run
//! use dsync::{Config, Event, Events};
//!
//! let mut cfg = Config::default();
//! cfg.options.delete = true;
//! cfg.events = Events::new(|event| {
//!     if let Event::Warning(message) = event {
//!         eprintln!("{message}");
//!     }
//! });
//! let report = dsync::sync("data/", "backup@host:/srv/data", &cfg)?;
//! println!("{} files updated", report.receiver.files_transferred);
//! # Ok::<(), dsync::Error>(())
//! ```
//!
//! For `[user@]host:path` locations the `dsync` command must be installed on
//! the remote host, and an `ssh` client on this one.
//!
//! A transfer that could not copy some files still returns `Ok`: check
//! [`Report::errors`].

mod chunk;
mod error;
mod event;
mod files;
mod filter;
mod lanes;
mod level;
mod limit;
mod meta;
mod partial;
mod pool;
mod probe;
mod proto;
mod receiver;
mod relay;
mod removal;
mod scan;
mod sender;
mod session;
mod stats;
mod transport;
#[cfg(target_os = "linux")]
mod udp;
mod watch;
mod web;
mod when;
mod wire;

pub(crate) use error::{bail, err, gone, misuse};

pub use error::ErrorKind;
pub use event::{Event, Events, Progress, Synced};
pub use files::Entry;
pub use probe::{Compression, Probe, Route};
pub use proto::{FileTime, Options, Totals};
pub use session::{Config, DEFAULT_PORT, Location, Prefer, Report, ServeConfig, TransportMode};
pub use transport::{Congestion, Fingerprint};

use std::fmt;

/// Why a transfer failed: a message for people, and its [`kind`](Self::kind) for
/// programs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    message: String,
    kind: ErrorKind,
    hint: Option<String>,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// What may help. Not every error has one.
    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

impl From<error::Error> for Error {
    fn from(e: error::Error) -> Self {
        let (message, kind, hint) = e.parts();
        Self {
            message,
            kind,
            hint,
        }
    }
}

/// Synchronizes `src` into `dst` and blocks until done.
///
/// Each is a local path, `[user@]host:path`, `dsync://host[:port]/path` or
/// `s3://bucket/path`; `src` may also be a URL with `https`, `http` or `ftp`. One
/// of them must be local, except from S3 to S3. As with rsync, `src/` means the
/// contents of `src`, and `src` the directory itself.
///
/// Starts its own runtime, so call [`sync_async`] from async code instead.
pub fn sync(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    Ok(session::sync(src, dst, cfg)?)
}

/// Like [`sync`], on the caller's Tokio runtime (time and I/O enabled).
///
/// Run it to completion: dropping the future does not stop work that was
/// already handed to other tasks.
pub async fn sync_async(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    Ok(session::sync_async(src, dst, cfg).await?)
}

/// Keeps `src` and `dst` the same until something fails that trying again does
/// not help with: every change on one side is copied to the other one.
///
/// Both are directories, one of which may be remote, or places in S3. With
/// [`Config::two_way`], changes and deletions go in both directions, otherwise
/// only from `src` to `dst`. Lost connections are made again.
pub fn watch(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    session::block_on(&session::runtime()?, || watch_async(src, dst, cfg))?
}

/// Like [`watch`], on the caller's Tokio runtime. Drop the future to stop.
pub async fn watch_async(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    Ok(watch::watch(src, dst, cfg).await?)
}

/// Measures how fast the ways to a place are: connections over UDP, TCP and SSH,
/// or protocols and numbers of connections for web servers, FTP and S3.
///
/// With `dst`, only the direction from `src` to `dst` is measured. Nothing is
/// written anywhere.
pub fn probe(src: &str, dst: Option<&str>, cfg: &Config) -> Result<Probe> {
    session::block_on(&session::runtime()?, || probe_async(src, dst, cfg))?
}

/// Like [`probe`], on the caller's Tokio runtime.
pub async fn probe_async(src: &str, dst: Option<&str>, cfg: &Config) -> Result<Probe> {
    Ok(probe::probe(src, dst, cfg).await?)
}

/// Lists all files in the directory `dst` and those below it, sorted by path.
///
/// `dst` is a local path, `[user@]host:path`, `dsync://host[:port]/path` or
/// `s3://bucket/path`. The filters in [`Config::options`] apply, those by time to
/// [`Entry::mtime`]. Directories and symbolic links are not listed. What cannot be
/// read is missing in the list, and there is an [`Event::Warning`] about it.
///
/// It is an error if there is no such directory. S3 has none, so there the list is
/// empty.
///
/// The other side needs dsync 0.4.3 or later.
pub fn list(dst: &str, cfg: &Config) -> Result<Vec<Entry>> {
    session::block_on(&session::runtime()?, || list_async(dst, cfg))?
}

/// Like [`list`], on the caller's Tokio runtime.
pub async fn list_async(dst: &str, cfg: &Config) -> Result<Vec<Entry>> {
    Ok(files::list(dst, cfg).await?)
}

/// Removes files from the directory `dst` and leaves all others alone.
///
/// `paths` are relative to `dst`, as in [`Entry::path`]. The filters do not apply,
/// but [`Options::dry_run`] does. Directories are not removed, even if they are
/// empty then.
///
/// `files_deleted` in [`Report::receiver`] tells how many files were removed. One
/// that is not there is no error, and only S3 counts it. If others cannot be
/// removed, this still returns `Ok`: check [`Report::errors`].
///
/// ```no_run
/// # let cfg = dsync::Config::default();
/// // Keep the 30 newest backups.
/// let mut backups = dsync::list("s3://bucket/backups", &cfg)?;
/// backups.sort_by_key(|entry| std::cmp::Reverse(entry.mtime));
/// let old: Vec<_> = backups.into_iter().skip(30).map(|entry| entry.path).collect();
/// let report = dsync::remove("s3://bucket/backups", &old, &cfg)?;
/// println!("{} removed", report.receiver.files_deleted);
/// # Ok::<(), dsync::Error>(())
/// ```
pub fn remove<P: AsRef<str> + Sync>(dst: &str, paths: &[P], cfg: &Config) -> Result<Report> {
    session::block_on(&session::runtime()?, || remove_async(dst, paths, cfg))?
}

/// Like [`remove`], on the caller's Tokio runtime.
pub async fn remove_async<P: AsRef<str>>(dst: &str, paths: &[P], cfg: &Config) -> Result<Report> {
    let paths = paths.iter().map(|path| path.as_ref().to_string()).collect();
    Ok(files::remove(dst, paths, cfg).await?)
}

/// Runs a daemon for `dsync://` clients. Returns only on failure.
pub fn serve(cfg: ServeConfig) -> Result<()> {
    Ok(session::serve(cfg)?)
}

/// Like [`serve`], on the caller's Tokio runtime.
pub async fn serve_async(cfg: ServeConfig) -> Result<()> {
    Ok(session::serve_async(cfg).await?)
}

/// Parses a certificate fingerprint, 64 hexadecimal digits.
pub fn parse_fingerprint(s: &str) -> Result<Fingerprint> {
    Ok(transport::parse_fingerprint(s)?)
}

impl Location {
    /// Tells local paths, SSH targets and daemon URLs apart.
    pub fn parse(s: &str) -> Result<Self> {
        Ok(Self::parse_inner(s)?)
    }
}

impl Config {
    /// Sets an option by the name of its long command-line flag, for callers
    /// that get options as text: `set("exclude", "*.tmp")`,
    /// `set("delete", "true")`. Repeating `exclude` adds patterns.
    pub fn set(&mut self, name: &str, value: &str) -> Result<()> {
        Ok(self.set_inner(name, value)?)
    }
}

/// Entry points of the `dsync` command that its peer starts over SSH. Not
/// part of the public API.
#[doc(hidden)]
pub mod internal {
    pub use crate::probe::json_string;
    use crate::{Config, Congestion, Report, Result, session};
    use std::time::Duration;

    /// Like [`crate::sync`] or [`crate::watch`], but returns `None` after Ctrl-C.
    /// Temporary files are deleted then, except those of large files, which can
    /// be continued.
    pub fn run(src: &str, dst: &str, cfg: &Config, watch: bool) -> Result<Option<Report>> {
        let runtime = session::runtime()?;
        let work = || async {
            match watch {
                true => crate::watch_async(src, dst, cfg).await.map(Some),
                false => crate::sync_async(src, dst, cfg).await.map(Some),
            }
        };
        let interrupted = || async {
            session::interrupted().await;
            Ok(None)
        };
        let both = || crate::lanes::first(work(), interrupted());
        let result = session::block_on(&runtime, both)?;
        if matches!(result, Ok(None)) {
            runtime.shutdown_timeout(Duration::from_secs(3));
        }
        result
    }

    pub fn run_ssh_server(ports: Option<(u16, u16)>, cc: Congestion) -> Result<()> {
        Ok(session::run_ssh_server(ports, cc)?)
    }

    pub fn run_attach(port: u16) -> Result<()> {
        Ok(session::run_attach(port)?)
    }

    pub fn config_dir() -> std::path::PathBuf {
        session::config_dir()
    }
}
