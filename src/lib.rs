//! dsync — fast, verified, delta-capable file synchronization over QUIC.
//!
//! ```no_run
//! let mut cfg = dsync::Config::default();
//! cfg.options.delete = true;
//! let report = dsync::sync("data/", "backup@host:/srv/data", &cfg)?;
//! println!("{} files updated", report.receiver.files_transferred);
//! # Ok::<(), dsync::Error>(())
//! ```

pub mod chunk;
pub mod error;
pub mod proto;
mod receiver;
mod lanes;
mod relay;
pub mod scan;
mod sender;
pub mod session;
pub mod stats;
pub mod transport;
pub mod wire;

pub use error::{Error, Result};
pub use proto::{Options, Totals};
pub use session::{
    Config, Location, Report, ServeConfig, TransportMode, serve, serve_async, sync, sync_async,
};
pub use transport::Congestion;
