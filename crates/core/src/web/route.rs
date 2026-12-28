//! Which way is the fastest: tries protocols and numbers of connections.

use super::ftp::Ftp;
use super::http::{self, Answer, Client, Protocol, Url, header};
use super::login::{self, Login};
use super::s3::{Place, S3};
use super::source::{Failure, Source, parse_range};
use super::{CONNECTIONS, fetch};
use crate::error::Result;
use crate::event::Events;
use crate::meta::Meta;
use crate::probe::{MEASURE, Route, WARM_UP};
use crate::session::Config;
use crate::{bail, err};
use fetch::{Item, Pool};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

/// Smaller files are through before it is clear what is faster.
const LARGE: u64 = 1 << 30;
/// Seconds that a download must still take for the others to be tried. They may
/// be slower, and trying one takes [`TRIAL`].
const LONG: f64 = 20.0;
/// For a protocol to get up to speed, and to see how fast that is.
const TRIAL: Duration = Duration::from_millis(2500);
/// When it is clear that something is much slower.
const HOPELESS: Duration = Duration::from_millis(1200);
const TICK: Duration = Duration::from_millis(100);
/// How long connections may take that are to be measured.
const CONNECTING: Duration = Duration::from_secs(10);
/// Speeds vary. Something else has to be better by this to be used.
const BETTER: f64 = 1.2;
/// Size of the requests while measuring.
const REQUEST: u64 = 16 << 20;

/// Whether a server says that it knows HTTP/3, too.
pub fn offers_http3(response: &Answer) -> bool {
    header(response, "alt-svc").is_some_and(|v| v.contains("h3="))
}

/// During a long download of a large file: tries the other protocols and stays
/// with the fastest. What is loaded meanwhile counts.
pub async fn choose(pool: &Arc<Pool>, url: &Url, size: u64, http3: bool, events: &Events) {
    if size < LARGE || !url.tls() {
        return;
    }
    let source = pool.source();
    let started = Instant::now();
    let mut best = (Protocol::Http1, speed(pool, 0.0).await);
    let first = best.1;
    for protocol in [Protocol::Http3, Protocol::Http2] {
        // HTTP/2 uses the same network connections. It only helps if the server
        // does not want many of them.
        let useful = match protocol {
            Protocol::Http3 => http3,
            _ => pool.was_refused(),
        };
        if !useful {
            continue;
        }
        let left = size.saturating_sub(pool.received_so_far()) as f64;
        if best.1 > 0.0 && left / best.1 < LONG {
            break;
        }
        if source.offers(url, protocol).await.is_err() {
            continue;
        }
        source.change_to(protocol);
        let speed = speed(pool, best.1).await;
        if speed > best.1 * BETTER {
            best = (protocol, speed);
        }
        source.change_to(best.0);
    }
    if best.0 != Protocol::Http1 {
        events.info(format!(
            "changed to {} after {:.0} s: {:.0} MB/s instead of {:.0} MB/s",
            best.0,
            started.elapsed().as_secs_f64(),
            best.1 / 1e6,
            first / 1e6
        ));
    }
}

/// The most that a download gets within a second. Gives up early if that will
/// clearly not be more than `other`.
async fn speed(pool: &Pool, other: f64) -> f64 {
    let start = Instant::now();
    let mut samples = std::collections::VecDeque::from([pool.received_so_far()]);
    let mut best = 0;
    while start.elapsed() < TRIAL {
        tokio::time::sleep(TICK).await;
        let now = pool.received_so_far();
        samples.push_back(now);
        if samples.len() > 10 {
            let before = samples.pop_front().expect("samples");
            best = best.max(now.saturating_sub(before));
        }
        let half = samples[samples.len().saturating_sub(5)];
        if start.elapsed() > HOPELESS && now.saturating_sub(half) as f64 * 2.5 < other * 0.7 {
            break;
        }
    }
    best as f64
}

/// Loads parts of a file in different ways and tells how fast that is.
pub async fn probe_url(url: &str, cfg: &Config) -> Result<Vec<Route>> {
    let mut url = Url::parse(url)?;
    Login::apply(cfg.login.as_ref(), &mut url)?;
    if url.scheme == "ftp" {
        return probe_ftp(url, cfg).await;
    }
    let client = Client::default();
    let headers = login::headers(cfg, &url);
    let mut all = headers.clone();
    all.push(("range".into(), "bytes=0-0".into()));
    let (at, _, response) = client.get(&url, Protocol::Http1, &all).await?;
    let status = response.status();
    if !status.is_success() {
        return Err(http::status_error(status));
    }
    let size = header(&response, "content-range").and_then(parse_range);
    let Some((_, size)) = size.filter(|(_, size)| *size > 0) else {
        bail!("the server only sends whole files, so there is nothing to choose");
    };
    let http3 = offers_http3(&response);
    let many = cfg.web_connections.unwrap_or(CONNECTIONS);
    let mut routes = Vec::new();
    for (protocol, count) in [
        (Protocol::Http1, 1),
        (Protocol::Http1, many),
        (Protocol::Http2, many),
        (Protocol::Http3, many),
    ] {
        let what = match protocol {
            Protocol::Http1 => "connection",
            _ => "stream",
        };
        let mut route = Route::new(&protocol.to_string(), count, what);
        let known = match protocol {
            Protocol::Http1 => Ok(()),
            _ if !at.tls() => Err(err!("only with https://")),
            Protocol::Http3 if !http3 => Err(err!("the server does not offer it")),
            _ => Ok(()),
        };
        let source = Source::http(Client::default(), protocol, &url, headers.clone());
        route.down = match known {
            Ok(()) => measure(source, item(at.clone(), size), count, &mut route.rtt).await,
            Err(e) => Err(e),
        }
        .map_err(|e| route.error = Some(e.to_string()))
        .ok();
        routes.push(route);
    }
    Ok(routes)
}

async fn probe_ftp(url: Url, cfg: &Config) -> Result<Vec<Route>> {
    let path = http::decode(&url.path);
    let found = Ftp::connect(&Client::default(), &url).await;
    let found = found?.stat(&path).await?;
    let Some((size, _)) = found.filter(|(size, _)| *size > 0) else {
        bail!("name a file to measure with");
    };
    let mut routes = Vec::new();
    for count in [1, cfg.web_connections.unwrap_or(CONNECTIONS)] {
        let mut route = Route::new("FTP", count, "connection");
        let source = Source::ftp(Client::default(), url.clone());
        route.down = measure(source, item(url.clone(), size), count, &mut route.rtt)
            .await
            .map_err(|e| route.error = Some(e.to_string()))
            .ok();
        routes.push(route);
    }
    Ok(routes)
}

/// The same for an object, or the largest one of the first that are listed.
pub async fn probe_s3(place: &Place, cfg: &Config) -> Result<Vec<Route>> {
    let s3 = Arc::new(S3::new(place.clone(), cfg)?);
    let (key, size) = s3.example().await?;
    cfg.events.info(format!("measuring with {key}"));
    let mut routes = Vec::new();
    let many = cfg.web_connections.unwrap_or(32);
    for count in [1, many / 4, many] {
        let mut route = Route::new("HTTP/1.1", count, "connection");
        let item = Item {
            key: Some(key.clone()),
            ..item(s3.url(&key), size)
        };
        route.down = measure(Source::S3(s3.clone()), item, count, &mut route.rtt)
            .await
            .map_err(|e| route.error = Some(e.to_string()))
            .ok();
        routes.push(route);
    }
    Ok(routes)
}

fn item(url: Url, size: u64) -> Item {
    Item {
        name: String::new(),
        target: PathBuf::new(),
        size,
        meta: Meta::default(),
        url,
        validator: None,
        identity: [0; 32],
        digest: None,
        key: None,
        late: false,
        known: None,
    }
}

/// Bytes per second with so many requests at the same time. `rtt` becomes the
/// time until the first answer over an open connection.
async fn measure(
    source: Source,
    item: Item,
    count: usize,
    rtt: &mut Option<Duration>,
) -> Result<f64> {
    let failed = |failure| match failure {
        Failure::File(e) | Failure::Connection(e) => e,
    };
    let mut first = source.connect(&item).await.map_err(failed)?;
    let started = Instant::now();
    let answer = source.open(&mut first, &item, 0, 1).await.map_err(failed)?;
    *rtt = Some(started.elapsed());
    answer.0.finish(Some(&mut first)).await;
    drop(first);

    let connected = Arc::new(AtomicUsize::new(0));
    let shared = Arc::new((source, item, AtomicU64::new(0), AtomicU64::new(0)));
    let mut workers = JoinSet::new();
    for _ in 0..count.max(1) {
        let (shared, connected) = (shared.clone(), connected.clone());
        workers.spawn(async move {
            let (source, item, next, received) = &*shared;
            let first = source.connect(item).await;
            connected.fetch_add(1, Relaxed);
            let mut conn = Some(first?);
            loop {
                if conn.is_none() {
                    conn = Some(source.connect(item).await?);
                }
                let at = conn.as_mut().expect("connected");
                let from = next.fetch_add(REQUEST, Relaxed) % item.size;
                let to = (from + REQUEST).min(item.size);
                let (mut body, _) = source.open(at, item, from, to).await?;
                while let Some(data) = body.next().await.map_err(Failure::Connection)? {
                    received.fetch_add(data.len() as u64, Relaxed);
                }
                if !body.finish(Some(at)).await {
                    conn = None;
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), Failure>(())
        });
    }
    let started = Instant::now();
    while connected.load(Relaxed) < count.max(1) && started.elapsed() < CONNECTING {
        tokio::time::sleep(TICK).await;
    }
    tokio::time::sleep(WARM_UP).await;
    let (since, before) = (Instant::now(), shared.3.load(Relaxed));
    tokio::time::sleep(MEASURE).await;
    let speed = (shared.3.load(Relaxed) - before) as f64 / since.elapsed().as_secs_f64();
    // They only end if something fails.
    let error = match workers.try_join_next() {
        Some(result) => result?.err().map(failed),
        None => None,
    };
    match error {
        Some(e) if speed == 0.0 => Err(e),
        _ => Ok(speed),
    }
}
