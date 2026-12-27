//! Downloads from servers that know nothing of dsync.

mod digest;
mod fetch;
mod ftp;
mod hash;
mod http;
mod s3;
mod source;
mod tree;
mod url;

pub use digest::Digest;
pub use http::both;
pub use s3::{Place, cache_name};
pub use url::{download, parse_header, s3_sync};

/// Connections for one file, unless the user wants another number.
const CONNECTIONS: usize = 10;
