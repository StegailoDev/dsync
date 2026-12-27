//! Downloads from servers that know nothing of dsync.

mod digest;
mod fetch;
mod http;
mod source;
mod url;

pub use digest::Digest;
pub use url::{download, parse_header};
