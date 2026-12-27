//! dsync: fast, verified, delta-capable file synchronization over QUIC.
//!
//! This is the library behind the `dsync` command. It copies a file or a
//! directory tree one way, between two local paths or between a local path
//! and a remote one, and transfers only what changed.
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
mod lanes;
mod meta;
mod partial;
mod proto;
mod receiver;
mod relay;
mod scan;
mod sender;
mod session;
mod stats;
mod transport;
mod web;
mod wire;

pub(crate) use error::{bail, err};

pub use event::{Event, Events, Progress};
pub use proto::{Options, Totals};
pub use session::{Config, DEFAULT_PORT, Location, Prefer, Report, ServeConfig, TransportMode};
pub use transport::{Congestion, Fingerprint};

use std::fmt;

/// Why a transfer failed, as a human-readable message.
#[derive(Clone, PartialEq, Eq)]
pub struct Error(String);

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Error").field(&self.0).finish()
    }
}

impl std::error::Error for Error {}

impl From<error::Error> for Error {
    fn from(e: error::Error) -> Self {
        Self(e.to_string())
    }
}

/// Synchronizes `src` into `dst` and blocks until done.
///
/// Each is a local path, `[user@]host:path` or `dsync://host[:port]/path`;
/// at most one may be remote. As with rsync, `src/` means the contents of
/// `src`, and `src` the directory itself.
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
    use crate::{Congestion, Result, session};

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
