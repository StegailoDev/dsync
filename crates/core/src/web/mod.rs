//! Downloads from servers that know nothing of dsync.

mod digest;
mod fetch;
mod ftp;
mod hash;
mod http;
mod login;
mod payload;
mod route;
mod s3;
mod source;
mod tree;
mod url;

pub use digest::Digest;
pub use http::{Protocol, both, from_civil};
pub use login::{Keys, Login, Secret};
pub use route::{probe_s3, probe_url};
pub use s3::{Place, cache_name, clean as s3_clean, list as s3_list, remove as s3_remove};
pub use url::{download, parse_header, s3_sync};

/// Connections for one file, unless the user wants another number.
const CONNECTIONS: usize = 10;
