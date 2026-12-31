//! S3 and everything that speaks its protocol.
//!
//! A file is one plain object with the same path. Its times, mode and hash are
//! in the metadata of the object. Listings do not contain them, so what is
//! known about the objects is remembered locally, by their `ETag`.

mod auth;
mod backup;
mod between;
mod blocks;
mod clean;
mod client;
mod download;
mod files;
mod known;
mod pair;
mod pending;
mod upload;
mod xml;

pub use auth::sha256;
pub use between::between;
pub use blocks::{Match, search};
pub use clean::clean;
pub use client::{Call, S3};
pub use download::{download, split_target, verify};
pub use files::{list, remove};
pub use known::name as cache_name;
pub use upload::upload;

use crate::error::Result;
use crate::meta::Meta;
use crate::tasks::Set;
use crate::{ErrorKind, err, misuse};
use hyper::HeaderMap;

/// Files that are larger than two of these are sent in parts.
const PART: u64 = 8 << 20;
const MOST_PARTS: u64 = 9_000;
/// Requests at once for large files, unless the user wants another number.
const REQUESTS: usize = 64;
/// Parts of files to send at the same time. What was sent of those that are not
/// complete is lost after an interruption.
const PARTS: usize = 32;
/// Parts that the storage copies from an older version at the same time. That
/// takes nothing from the line, only time to wait for answers.
const COPIES: usize = 128;
/// With larger files than this, the time goes into the data and not into
/// waiting for answers.
const BULK: u64 = 1 << 20;
/// Requests at the same time for many small files.
const REQUESTS_FOR_SMALL: usize = 256;

/// `s3://bucket/key`
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub bucket: String,
    pub key: String,
}

impl Place {
    pub fn parse(s: &str) -> Result<Self> {
        let rest = s.split_once("://").map_or(s, |(_, rest)| rest);
        let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
        if bucket.is_empty() {
            misuse!("expected s3://BUCKET/PATH, got {s}");
        }
        if bucket.contains(['@', ':', '?', '#']) {
            misuse!("unusable bucket name {bucket}");
        }
        Ok(Self {
            bucket: bucket.into(),
            key: key.trim_start_matches('/').into(),
        })
    }
}

/// Size of the parts of a file. Always the same for the same size, so that
/// parts can be compared.
pub fn part_size(size: u64) -> u64 {
    size.div_ceil(MOST_PARTS).next_power_of_two().max(PART)
}

fn is_large(size: u64) -> bool {
    size > 2 * PART
}

/// An object in a listing.
#[derive(Clone, Debug)]
pub struct Object {
    key: String,
    size: u64,
    etag: String,
    modified: i64,
}

/// What dsync knows about the file in an object.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Known {
    /// `None` if something else has stored the object.
    pub meta: Option<Meta>,
    pub hash: Option<[u8; 32]>,
    /// See [`Hashes`](super::hash::Hashes). For the usual size of parts.
    pub parts: Vec<[u8; 32]>,
    /// Of large files, see [`blocks`]. Empty if they are not known.
    pub blocks: String,
}

const MTIME: &str = "x-amz-meta-mtime";
const BTIME: &str = "x-amz-meta-dsync-btime";
const MODE: &str = "x-amz-meta-dsync-mode";
const ATTRIBUTES: &str = "x-amz-meta-dsync-attributes";
const HASH: &str = "x-amz-meta-dsync-blake3";
const BLOCKS: &str = "x-amz-meta-dsync-blocks";
/// For objects without a mode.
const DEFAULT_MODE: u32 = 0o644;

impl Known {
    fn to_headers(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut add = |name: &str, value: String| out.push((name.to_string(), value));
        if let Some(meta) = &self.meta {
            // The form that rclone uses, too.
            add(MTIME, seconds(meta.mtime));
            if meta.btime != 0 {
                add(BTIME, seconds(meta.btime));
            }
            if meta.mode != 0 {
                add(MODE, format!("{:o}", meta.mode));
            }
            if let Some(attributes) = meta.attributes {
                add(ATTRIBUTES, attributes.to_string());
            }
        }
        if let Some(hash) = &self.hash {
            add(HASH, crate::wire::hex(hash));
        }
        if !self.blocks.is_empty() {
            add(BLOCKS, self.blocks.clone());
        }
        out
    }

    pub fn from_headers(headers: &HeaderMap) -> Self {
        let get = |name: &str| headers.get(name)?.to_str().ok();
        let meta = get(MTIME).and_then(parse_seconds).map(|mtime| Meta {
            mtime,
            btime: get(BTIME).and_then(parse_seconds).unwrap_or(0),
            mode: get(MODE)
                .and_then(|m| u32::from_str_radix(m, 8).ok())
                .unwrap_or(DEFAULT_MODE),
            attributes: get(ATTRIBUTES).and_then(|a| a.parse().ok()),
        });
        let hash = get(HASH).and_then(|h| crate::wire::unhex(h).ok());
        Self {
            meta,
            hash: hash.and_then(|h| h.try_into().ok()),
            parts: Vec::new(),
            blocks: get(BLOCKS).unwrap_or_default().to_string(),
        }
    }

    /// The metadata for a local file.
    pub fn meta_or(&self, modified: i64) -> Meta {
        self.meta.unwrap_or(Meta {
            mtime: modified,
            mode: DEFAULT_MODE,
            ..Meta::default()
        })
    }
}

/// `1700000000.123456789`
fn seconds(ns: i64) -> String {
    let sign = if ns < 0 { "-" } else { "" };
    let ns = ns.unsigned_abs();
    format!("{sign}{}.{:09}", ns / 1_000_000_000, ns % 1_000_000_000)
}

fn parse_seconds(s: &str) -> Option<i64> {
    let (negative, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s),
    };
    let (whole, fraction) = s.split_once('.').unwrap_or((s, ""));
    let digits: String = fraction
        .chars()
        .chain("000000000".chars())
        .take(9)
        .collect();
    let ns = whole.parse::<i64>().ok()?.checked_mul(1_000_000_000)? + digits.parse::<i64>().ok()?;
    Some(if negative { -ns } else { ns })
}

/// Does something with all items, a limited number of them at a time.
pub async fn for_all<T, R, F>(
    items: impl IntoIterator<Item = T>,
    limit: usize,
    work: impl Fn(T) -> F,
) -> Result<Vec<R>>
where
    R: Send + 'static,
    F: Future<Output = R> + Send + 'static,
{
    let mut tasks = Set::new();
    let mut out = Vec::new();
    for item in items {
        while tasks.len() >= limit {
            out.extend(tasks.join_next().await.transpose()?);
        }
        tasks.spawn(work(item));
    }
    while let Some(result) = tasks.join_next().await {
        out.push(result?);
    }
    Ok(out)
}

/// Tells an expected answer apart from a failure.
fn missing(e: &client::Failure) -> bool {
    e.status == Some(404)
}

fn no_bucket(place: &Place) -> crate::error::Error {
    err!("the bucket {} does not exist", place.bucket)
        .of(ErrorKind::NotFound)
        .hint("storage other than AWS needs --s3-endpoint or AWS_ENDPOINT_URL")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_and_parts() {
        let place = Place::parse("s3://b/x/y z").unwrap();
        assert_eq!((place.bucket.as_str(), place.key.as_str()), ("b", "x/y z"));
        assert_eq!(Place::parse("s3://b").unwrap().key, "");
        assert!(Place::parse("s3:///x").is_err());
        assert_eq!(part_size(1), PART);
        for size in [100 << 30, 5 << 40] {
            assert!(size / part_size(size) < 10_000);
        }
    }

    #[test]
    fn metadata_survives() {
        for ns in [0, 1, -1, 1_700_000_000_123_456_789, -5_000_000_001] {
            assert_eq!(parse_seconds(&seconds(ns)), Some(ns));
        }
        assert_eq!(parse_seconds("12.5"), Some(12_500_000_000));
        assert_eq!(parse_seconds("x"), None);
        let known = Known {
            meta: Some(Meta {
                mtime: 5,
                btime: 7,
                mode: 0o755,
                attributes: Some(33),
            }),
            hash: Some([9; 32]),
            parts: Vec::new(),
            blocks: "1AAAA".into(),
        };
        let mut headers = HeaderMap::new();
        for (name, value) in known.to_headers() {
            let name = hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap();
            headers.insert(name, value.parse().unwrap());
        }
        assert_eq!(Known::from_headers(&headers), known);
    }
}
