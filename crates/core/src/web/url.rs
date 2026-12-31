//! `dsync https://host/file .`

use super::digest::Digest;
use super::fetch::{FIRST_REQUEST, Item, Pool};
use super::ftp;
use super::http::{self, Answer, Client, Conn, Protocol, Url, header};
use super::login::{self, Login};
use super::route;
use super::s3;
use super::source::{Body, Connection, Source, parse_range};
use crate::error::{Context, Result};
use crate::event::Event;
use crate::filter::Filter;
use crate::meta::{self, Meta};
use crate::partial::Temp;
use crate::proto::Totals;
use crate::removal::Removal;
use crate::scan::{has_trailing_separator, join_safe};
use crate::session::{Config, Location, Report};
use crate::stats::{Stats, report_progress};
use crate::tasks;
use crate::{bail, err, misuse};
use hyper::StatusCode;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant, SystemTime};

/// Copies between S3 and a local path, or from S3 to S3.
pub async fn s3_sync(src: &Location, dst: &Location, cfg: &Config) -> Result<Report> {
    let work = async |stats: Arc<Stats>| match (src, dst) {
        (Location::S3(place), Location::Local(dst)) => s3::download(place, dst, cfg, &stats).await,
        (Location::Local(src), Location::S3(place)) => s3::upload(src, place, cfg, &stats).await,
        (Location::S3(src), Location::S3(dst)) => s3::between(src, dst, cfg, &stats).await,
        _ => misuse!("files can only be copied between S3 and a local path"),
    };
    let report = with_report(cfg, work).await?;
    Ok(Report {
        push: matches!(dst, Location::S3(_)),
        ..report
    })
}

/// Downloads a file.
pub async fn download(url: &str, dst: &str, cfg: &Config) -> Result<Report> {
    let mut url = Url::parse(url)?;
    Login::apply(cfg.login.as_ref(), &mut url)?;
    let work = async |stats: Arc<Stats>| match url.scheme.as_str() {
        "ftp" => ftp::download(&url, dst, cfg, &stats).await,
        _ => download_http(&url, dst, cfg, &stats).await,
    };
    with_report(cfg, work).await
}

/// Counts what is done by `work`, which returns the number of connections.
async fn with_report(
    cfg: &Config,
    work: impl AsyncFnOnce(Arc<Stats>) -> Result<usize>,
) -> Result<Report> {
    let started = Instant::now();
    let stats = Arc::new(Stats::new(&cfg.options));
    let progress = cfg
        .progress
        .then(|| tasks::spawn(report_progress(stats.clone(), cfg.events.clone())));
    let result = work(stats.clone()).await;
    if let Some(progress) = progress {
        progress.abort();
        let _ = progress.await;
    }
    let connections = result?;
    let totals = stats.totals();
    Ok(Report {
        sender: Totals {
            errors: 0,
            ..totals.clone()
        },
        receiver: totals,
        elapsed: started.elapsed(),
        connections,
        files_to_src: stats.files_to_src.load(Relaxed),
        failed: stats.all_failed(),
        ..Report::default()
    })
}

async fn download_http(url: &Url, dst: &str, cfg: &Config, stats: &Arc<Stats>) -> Result<usize> {
    let client = Client::default();
    let headers = login::headers(cfg, url);
    // The answer already brings data and tells the size. If the server knows
    // ranges, more connections help with the rest.
    let protocol = Protocol::Http1;
    let mut failures = 0;
    let (at, conn, response) = loop {
        let mut all = headers.clone();
        all.push(("range".into(), format!("bytes=0-{}", FIRST_REQUEST - 1)));
        let (at, conn, response) = client.get(url, protocol, &all).await?;
        let status = response.status();
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            // An empty file has no first byte.
            break client.get(url, protocol, &headers).await?;
        }
        if !http::is_temporary(status) {
            break (at, conn, response);
        }
        let e = http::status_error(status);
        if failures >= cfg.retries {
            return Err(e);
        }
        failures += 1;
        cfg.events.warn(format!("{e}; trying again"));
        tokio::time::sleep(Duration::from_millis(500 << failures.min(5))).await;
    };
    if !response.status().is_success() {
        return Err(http::status_error(response.status()));
    }
    let range = header(&response, "content-range").and_then(parse_range);
    let ranges = response.status() == StatusCode::PARTIAL_CONTENT;
    let size = match range {
        Some((0, size)) if ranges => Some(size),
        _ if ranges => bail!("the server sent something else than asked for"),
        _ => header(&response, "content-length").and_then(|s| s.parse().ok()),
    };
    let name = file_name(url, &at, &response);
    let target = target(dst, &name)?;
    let removal = Removal::new(target.parent().unwrap_or(Path::new("")), &cfg.options)?;
    let modified = header(&response, "last-modified").and_then(http::parse_date);
    let etag = header(&response, "etag").filter(|e| !e.starts_with("W/"));
    let validator = etag.or_else(|| header(&response, "last-modified"));
    // Signatures and the like may change, but do not make another file.
    let path = match validator {
        Some(_) => url.path.split('?').next().unwrap_or_default(),
        None => &url.path,
    };
    let identity = format!("{}{path} {size:?} {validator:?}", url.authority());
    let validator = validator.map(str::to_string);

    stats.list_done.store(true, Relaxed);
    let filter = Filter::new(&cfg.options)?;
    if modified.is_some_and(|time| !filter.wants_time(time)) {
        Stats::add(&stats.files_ignored, 1);
        return Ok(1);
    }
    Stats::add(&stats.files, 1);
    Stats::add(&stats.bytes, size.unwrap_or(0));
    if is_current(&target, size, modified, cfg).await? {
        Stats::add(&stats.files_unchanged, 1);
        return Ok(1);
    }
    if cfg.options.dry_run {
        Stats::add(&stats.files_transferred, 1);
        cfg.events.emit(Event::File(&name));
        return Ok(1);
    }
    let meta = Meta {
        mtime: modified.unwrap_or_else(|| meta::system_time_ns(SystemTime::now())),
        ..Meta::default()
    };
    let size = match size {
        Some(size) if ranges && size > 0 => size,
        size => {
            Stats::add(&stats.files_planned, 1);
            Stats::add(&stats.bytes_planned, size.unwrap_or(0));
            let whole = Whole {
                name,
                target,
                size,
                meta,
                digest: cfg.digest.clone(),
            };
            return whole
                .save((conn, response), removal, stats, cfg)
                .await
                .map(|()| 1);
        }
    };
    let item = Item {
        name,
        target,
        size,
        meta,
        url: at,
        validator,
        identity: *blake3::hash(identity.as_bytes()).as_bytes(),
        digest: cfg.digest.clone(),
        key: None,
        late: false,
        known: None,
    };
    let connections = cfg.requests(super::CONNECTIONS).min(Pool::useful(size));
    let source = Source::http(client, cfg.http.unwrap_or(protocol), url, headers);
    let pool = Pool::new(source, stats.clone(), cfg, false);
    pool.replace_with(removal);
    let http3 = route::offers_http3(&response);
    let routes = {
        let (pool, url) = (pool.clone(), item.url.clone());
        async move {
            if cfg.http.is_none() && cfg.options.bwlimit.is_none() {
                route::choose(&pool, &url, size, http3, &cfg.events).await;
            }
            std::future::pending().await
        }
    };
    pool.add(item);
    pool.close();
    let first = (Connection::Http(conn), Body::Http(response.into_body()));
    crate::lanes::first(pool.run(connections, Some(first)), routes).await?;
    Ok(pool.peak())
}

/// Whether the file is here already.
async fn is_current(
    target: &Path,
    size: Option<u64>,
    modified: Option<i64>,
    cfg: &Config,
) -> Result<bool> {
    let Ok(local) = fs::metadata(target) else {
        return Ok(false);
    };
    if local.is_dir() {
        misuse!("{} is a directory", target.display());
    }
    if size != Some(local.len()) {
        return Ok(false);
    }
    if let Some(digest) = cfg.digest.clone() {
        let file = File::open(target)?;
        let checked = tasks::spawn_blocking(move || digest.check(file)).await?;
        return Ok(checked.is_ok());
    }
    let same = |t: i64| {
        local
            .modified()
            .is_ok_and(|l| (meta::system_time_ns(l) - t).abs() < 1_000_000_000)
    };
    Ok(!cfg.options.checksum && modified.is_some_and(same))
}

/// A file that has to be loaded in one piece.
struct Whole {
    name: String,
    target: PathBuf,
    size: Option<u64>,
    meta: Meta,
    digest: Option<Digest>,
}

impl Whole {
    async fn save(
        self,
        (_conn, response): (Conn, Answer),
        removal: Removal,
        stats: &Stats,
        cfg: &Config,
    ) -> Result<()> {
        if let Some(dir) = self.target.parent().filter(|d| !d.as_os_str().is_empty()) {
            fs::create_dir_all(dir)?;
        }
        let temp = Temp::new(&self.target)?;
        let mut body = response.into_body();
        let mut len = 0u64;
        while let Some(data) = http::next_chunk(&mut body).await? {
            len += data.len() as u64;
            stats.down.wait(data.len()).await;
            Stats::add(&stats.literal_bytes, data.len() as u64);
            Stats::add(&stats.payload_bytes, data.len() as u64);
            tokio::task::block_in_place(|| temp.file().write_all(&data))?;
        }
        if self.size.is_some_and(|size| size != len) {
            bail!("the server closed the connection");
        }
        if self.size.is_none() {
            Stats::add(&stats.bytes, len);
        }
        let fsync = cfg.options.fsync;
        let install = move || {
            if let Some(digest) = &self.digest {
                digest.check(File::open(temp.path())?)?;
            }
            self.meta.apply(temp.path(), Some(temp.file()), false)?;
            if fsync {
                temp.file().sync_all()?;
            }
            removal.install(temp, &self.target).map(|()| self.name)
        };
        let name = tasks::spawn_blocking(install).await??;
        Stats::add(&stats.files_transferred, 1);
        cfg.events.emit(Event::File(&name));
        Ok(())
    }
}

/// Where to put a file, as with rsync.
fn target(dst: &str, name: &str) -> Result<PathBuf> {
    let path = PathBuf::from(if dst.is_empty() { "." } else { dst });
    if has_trailing_separator(dst) || path.is_dir() {
        return join_safe(&path, name).with_ctx(|| "no usable file name in the URL");
    }
    Ok(path)
}

fn file_name(url: &Url, at: &Url, response: &Answer) -> String {
    let given = header(response, "content-disposition").and_then(disposition_name);
    let names = [given.unwrap_or_default(), url.file_name(), at.file_name()];
    let clean = |name: &String| {
        name.rsplit(['/', '\\'])
            .next()
            .unwrap_or_default()
            .replace(|c: char| c.is_control() || "<>:\"|?*".contains(c), "_")
    };
    names
        .iter()
        .map(clean)
        .find(|name| !name.is_empty() && name != "." && name != "..")
        .unwrap_or_else(|| "index.html".into())
}

/// The name from `attachment; filename="x"; filename*=UTF-8''x`.
fn disposition_name(s: &str) -> Option<String> {
    let value = |key: &str| {
        s.split(';').find_map(|part| {
            let (name, value) = part.split_once('=')?;
            name.trim()
                .eq_ignore_ascii_case(key)
                .then(|| value.trim().trim_matches('"').to_string())
        })
    };
    if let Some(name) = value("filename*") {
        let (_, encoded) = name.split_once("''")?;
        return Some(http::decode(encoded));
    }
    value("filename")
}

/// Reads `Name: value`.
pub fn parse_header(s: &str) -> Result<(String, String)> {
    let (name, value) = s
        .split_once(':')
        .ok_or_else(|| err!("expected NAME: VALUE, got {s:?}"))?;
    let name = name.trim().to_ascii_lowercase();
    hyper::header::HeaderName::from_bytes(name.as_bytes())?;
    hyper::header::HeaderValue::from_str(value.trim())?;
    Ok((name, value.trim().to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers() {
        for (s, name) in [
            ("attachment; filename=\"a b.zip\"", "a b.zip"),
            (
                "attachment; filename=x; filename*=UTF-8''%D1%8F.zip",
                "я.zip",
            ),
        ] {
            assert_eq!(disposition_name(s).as_deref(), Some(name));
        }
        assert_eq!(disposition_name("inline"), None);
        assert_eq!(
            parse_header("X-A:  b:c ").unwrap(),
            ("x-a".into(), "b:c".into())
        );
        assert!(parse_header("a b: c").is_err());
    }
}
