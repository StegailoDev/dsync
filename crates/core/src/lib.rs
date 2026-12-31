//! dsync: fast, verified, delta-capable file synchronization over QUIC.
//!
//! This is the library behind the `dsync` command. It copies a file or a
//! directory tree between this computer and another one, S3, or a web or FTP
//! server, and transfers only what changed. [`watch`] keeps two directories the
//! same, [`list`] and [`remove`] look after the files at a place, [`clean`] removes
//! what interrupted transfers have left there, and [`probe`] tells which way to it
//! is the fastest.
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
//! [`Report::errors`], and [`Report::failed`] for the reasons.
//!
//! What has arrived of a large file stays after an interruption, so that the next
//! transfer can go on with it. If there will be none, switch [`Options::resume`]
//! off, or call [`clean`] now and then. [`Config::cancel`] stops a transfer.

mod chunk;
mod clean;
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
mod select;
mod sender;
mod session;
mod stats;
mod tasks;
mod transport;
#[cfg(target_os = "linux")]
mod udp;
mod watch;
mod web;
mod when;
mod wire;

pub(crate) use error::{bail, err, gone, misuse};

pub use clean::{Cleaned, Leftover};
pub use error::ErrorKind;
pub use event::{Event, Events, Progress, Synced};
pub use files::Entry;
pub use probe::{Compression, Probe, Route};
pub use proto::{FileTime, Options, Totals};
pub use session::{Config, DEFAULT_PORT, Location, Prefer, Report, ServeConfig, TransportMode};
pub use stats::Failed;
pub use tasks::Cancel;
pub use transport::{Congestion, Fingerprint};

use std::fmt;
use std::time::Duration;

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
    session::block_on(&session::runtime()?, || sync_async(src, dst, cfg))?
}

/// Like [`sync`], on the caller's Tokio runtime (time and I/O enabled).
///
/// To stop it, use [`Config::cancel`] and wait for the end, or drop the future.
/// Dropping it stops the same work and cleans up in the same way, but in the
/// background, so nothing tells when that is done; the runtime has to live on for
/// a moment. Every other function here behaves like that, too.
pub async fn sync_async(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    tasks::call(&cfg.cancel, session::sync_async(src, dst, cfg)).await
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

/// Like [`watch`], on the caller's Tokio runtime. Drop the future
/// or use [`Config::cancel`] to stop.
pub async fn watch_async(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    tasks::call(&cfg.cancel, watch::watch(src, dst, cfg)).await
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
    tasks::call(&cfg.cancel, probe::probe(src, dst, cfg)).await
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
    tasks::call(&cfg.cancel, files::list(dst, cfg)).await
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
    tasks::call(&cfg.cancel, files::remove(dst, paths, cfg)).await
}

/// Removes what interrupted transfers have left in the directory `dst` and those
/// below it, if nothing was written to it for `older_than`.
///
/// Usually, the next transfer of a file goes on with what is there, or removes it.
/// If a file never comes again, that stays: in directories as hidden files, and in
/// S3 as unfinished multipart uploads, which cost money but are in no listing.
/// [`list`] does not show either, and other files are left alone. To only see what
/// there is, set [`Options::dry_run`]. [`Options::excludes`] apply, but not the
/// filters by time.
///
/// Transfers that are still running are left alone, whatever `older_than` is. In a
/// directory, that is certain for those by dsync 0.6 or later on the same computer.
/// In S3, it is for those that this user has started on this computer. For others,
/// including those by other programs, `older_than` has to be longer than the time
/// that they need for a part of a file, and at least an hour always has to pass. A
/// day is a good choice.
///
/// `dst` is as in [`list`]. The other side needs dsync 0.6 or later.
///
/// ```no_run
/// # let cfg = dsync::Config::default();
/// let day = std::time::Duration::from_secs(24 * 3600);
/// let cleaned = dsync::clean("s3://bucket/backups", day, &cfg)?;
/// println!("{} bytes are free again", cleaned.bytes());
/// # Ok::<(), dsync::Error>(())
/// ```
pub fn clean(dst: &str, older_than: Duration, cfg: &Config) -> Result<Cleaned> {
    session::block_on(&session::runtime()?, || clean_async(dst, older_than, cfg))?
}

/// Like [`clean`], on the caller's Tokio runtime.
pub async fn clean_async(dst: &str, older_than: Duration, cfg: &Config) -> Result<Cleaned> {
    tasks::call(&cfg.cancel, clean::clean(dst, older_than, cfg)).await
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
        interruptible(cfg, || async {
            match watch {
                true => crate::watch_async(src, dst, cfg).await,
                false => crate::sync_async(src, dst, cfg).await,
            }
        })
    }

    /// Runs something until it is done, or until Ctrl-C. With the second one,
    /// nothing is cleaned up any more.
    fn interruptible<T: Send, F: Future<Output = Result<T>>>(
        cfg: &Config,
        work: impl FnOnce() -> F + Send,
    ) -> Result<Option<T>> {
        let runtime = session::runtime()?;
        let interrupted = || async {
            session::interrupted().await;
            cfg.cancel.cancel();
            session::interrupted().await;
            Ok(None)
        };
        let both = || async {
            let work = async { work().await.map(Some) };
            crate::lanes::first(work, interrupted()).await
        };
        let result = session::block_on(&runtime, both)?;
        if !cfg.cancel.is_cancelled() {
            return result;
        }
        runtime.shutdown_timeout(Duration::from_secs(1));
        match result {
            Err(e) if e.kind() == crate::ErrorKind::Cancelled => Ok(None),
            result => result,
        }
    }

    /// Reads a time such as `1d12h`.
    pub fn duration(text: &str) -> Option<Duration> {
        crate::when::duration(text)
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
