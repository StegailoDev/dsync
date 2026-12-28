//! `dsync probe`: how fast the ways to a place are.

use crate::error::Result;
use crate::filter::Filter;
use crate::lanes::Lanes;
use crate::proto::{Role, T_PROBE};
use crate::scan::scan_source;
use crate::session::{Config, Location, Session, TransportMode, check_login};
use crate::stats::Stats;
use crate::wire::{self, Dec, Frame, read_frame};
use crate::{err, misuse, transport, web};
use bytes::Bytes;
use std::fmt::Write;
use std::fs::File;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// For connections to get up to speed, and to measure it.
pub const WARM_UP: Duration = Duration::from_millis(1000);
pub const MEASURE: Duration = Duration::from_millis(1500);
/// How long extra connections may take.
const CONNECT: Duration = Duration::from_secs(5);
const STREAMS_PER_LANE: usize = 2;
const BLOCK: usize = 256 << 10;
/// How much of the source is compressed as a sample, from how many files.
const SAMPLE: usize = 16 << 20;
const SAMPLES: usize = 64;

/// One way to a place.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Route {
    pub name: String,
    /// Such as "4 connections".
    pub detail: String,
    /// Bytes per second from there, if that was measured.
    pub down: Option<f64>,
    /// Bytes per second to there, if that was measured.
    pub up: Option<f64>,
    /// How long an answer takes.
    pub rtt: Option<Duration>,
    /// Why it cannot be used.
    pub error: Option<String>,
}

impl Route {
    pub(crate) fn new(name: &str, count: usize, what: &str) -> Self {
        let s = if count == 1 { "" } else { "s" };
        Self {
            name: name.into(),
            detail: format!("{count} {what}{s}"),
            ..Self::default()
        }
    }

    fn speed(&self) -> f64 {
        self.down.unwrap_or(0.0) + self.up.unwrap_or(0.0)
    }
}

/// How well the source can be compressed.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Compression {
    pub level: i32,
    /// Size before, divided by the size after.
    pub ratio: f64,
    /// Bytes per second before compression, with all threads that are used.
    pub speed: f64,
}

/// The result of [`probe`](crate::probe).
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Probe {
    pub routes: Vec<Route>,
    /// If the source is local and the other side knows how to decompress.
    pub compression: Option<Compression>,
}

impl Probe {
    /// The index of the fastest route.
    pub fn fastest(&self) -> Option<usize> {
        let routes = self.routes.iter().enumerate();
        let usable = routes.filter(|(_, r)| r.speed() > 0.0);
        usable
            .max_by(|(_, a), (_, b)| a.speed().total_cmp(&b.speed()))
            .map(|(i, _)| i)
    }

    pub fn to_json(&self) -> String {
        let number = |v: Option<f64>| v.map_or("null".into(), |v| format!("{v:.0}"));
        let text = json_string;
        let mut out = String::from("{\"routes\":[");
        for (i, r) in self.routes.iter().enumerate() {
            let _ = write!(
                out,
                "{}{{\"name\":{},\"detail\":{},\"down\":{},\"up\":{},\"rtt_ms\":{},\"error\":{}}}",
                if i > 0 { "," } else { "" },
                text(&r.name),
                text(&r.detail),
                number(r.down),
                number(r.up),
                r.rtt
                    .map_or("null".into(), |t| format!("{:.1}", t.as_secs_f64() * 1e3)),
                r.error.as_deref().map_or("null".into(), text),
            );
        }
        let fastest = self.fastest();
        let _ = write!(
            out,
            "],\"fastest\":{}",
            fastest.map_or("null".into(), |i| i.to_string())
        );
        if let Some(c) = &self.compression {
            let _ = write!(
                out,
                ",\"compression\":{{\"level\":{},\"ratio\":{:.2},\"speed\":{:.0}}}",
                c.level, c.ratio, c.speed
            );
        }
        out + "}"
    }
}

/// Text with quotes around it.
pub fn json_string(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            c if c < ' ' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out + "\""
}

/// Measures the ways between two places, or to one place in both directions.
pub async fn probe(src: &str, dst: Option<&str>, cfg: &Config) -> Result<Probe> {
    let from = Location::parse(src)?;
    let to = dst.map(Location::parse).transpose()?;
    check_login(&from, to.as_ref(), cfg)?;
    let (remote, down, up) = match (&from, &to) {
        (Location::Local(_), None) => misuse!("name a remote place, such as host: or a URL"),
        (Location::Local(_), Some(Location::Local(_))) => misuse!("both places are local"),
        (Location::Local(_), Some(to)) => (to, false, true),
        (from, Some(Location::Local(_))) => (from, true, false),
        (from, None) => (from, true, true),
        (_, Some(_)) => misuse!("one of the places must be local"),
    };
    let mut result = Probe::default();
    match remote {
        Location::Web(url) => result.routes = web::probe_url(url, cfg).await?,
        Location::S3(place) => result.routes = web::probe_s3(place, cfg).await?,
        remote => {
            let modes = match remote {
                Location::Ssh { .. } => {
                    let all = [
                        ("UDP", TransportMode::Direct),
                        ("TCP", TransportMode::Tcp),
                        ("SSH", TransportMode::Ssh),
                    ];
                    let wanted = |mode| [TransportMode::Auto, mode].contains(&cfg.transport);
                    all.into_iter().filter(|(_, mode)| wanted(*mode)).collect()
                }
                _ => vec![("UDP", TransportMode::Direct)],
            };
            for (name, mode) in modes {
                let mut cfg = cfg.clone();
                cfg.transport = mode;
                let mut route = Route::new(name, cfg.connections, "connection");
                if let Err(e) = peer(remote, &cfg, [down, up], &mut route).await {
                    route.error = Some(e.to_string());
                }
                result.routes.push(route);
            }
            if let (Location::Local(path), true) = (&from, cfg.options.compress_level != 0) {
                let (path, cfg) = (path.clone(), cfg.clone());
                let sample = move || compression(&path, &cfg);
                result.compression = tokio::task::spawn_blocking(sample).await??;
            }
        }
    }
    Ok(result)
}

/// Sends data through one kind of connections, in the directions `[down, up]`.
async fn peer(
    remote: &Location,
    cfg: &Config,
    directions: [bool; 2],
    route: &mut Route,
) -> Result<()> {
    let stats = Arc::new(Stats::default());
    // All connections are wanted, which otherwise depends on the data.
    stats.bytes_planned.store(u64::MAX / 2, Relaxed);
    let mut session = Session::start(remote, Role::Probe, 0, cfg, stats).await?;
    let result = async {
        session.all_connected(CONNECT).await;
        let lanes = session.lanes.clone();
        let count = lanes.connections().len();
        route.detail = Route::new("", count, "connection").detail;
        let (cs, _) = session.control.as_mut().ok_or_else(|| err!("no session"))?;
        if directions[0] {
            let mut f = Frame::new(T_PROBE);
            f.var((WARM_UP + MEASURE).as_millis() as u64 + 500);
            wire::write(cs, f.finish()).await?;
            let received = Arc::new(AtomicU64::new(0));
            let reader = tokio::spawn(drain(lanes.clone(), received.clone()));
            route.down = Some(measure(&received).await);
            reader.abort();
        }
        if directions[1] {
            let sent = Arc::new(AtomicU64::new(0));
            let writers = tokio::spawn(fill(lanes.clone(), sent.clone()));
            route.up = Some(measure(&sent).await);
            writers.abort();
        }
        route.rtt = lanes.connections().first().map(quinn::Connection::rtt);
        Ok(())
    }
    .await;
    session.end().await;
    result
}

async fn measure(bytes: &AtomicU64) -> f64 {
    tokio::time::sleep(WARM_UP).await;
    let (since, before) = (Instant::now(), bytes.load(Relaxed));
    tokio::time::sleep(MEASURE).await;
    (bytes.load(Relaxed) - before) as f64 / since.elapsed().as_secs_f64()
}

/// Reads and forgets everything that arrives.
async fn drain(lanes: Arc<Lanes>, received: Arc<AtomicU64>) {
    let mut new = lanes.watch();
    let mut tasks = tokio::task::JoinSet::new();
    while let Some(conn) = new.recv().await {
        let received = received.clone();
        tasks.spawn(async move {
            let mut streams = tokio::task::JoinSet::new();
            while let Ok(mut stream) = conn.accept_uni().await {
                let received = received.clone();
                streams.spawn(async move {
                    while let Ok(Some(chunk)) = stream.read_chunk(BLOCK, false).await {
                        received.fetch_add(chunk.bytes.len() as u64, Relaxed);
                    }
                });
            }
        });
    }
}

/// Sends noise through all connections until it is stopped.
async fn fill(lanes: Arc<Lanes>, sent: Arc<AtomicU64>) {
    let mut noise = vec![0; BLOCK];
    if let Ok(seed) = transport::random_bytes::<32>() {
        blake3::Hasher::new_keyed(&seed)
            .finalize_xof()
            .fill(&mut noise);
    }
    let noise = Bytes::from(noise);
    let mut streams = tokio::task::JoinSet::new();
    for conn in lanes.connections() {
        for _ in 0..STREAMS_PER_LANE {
            let (conn, noise, sent) = (conn.clone(), noise.clone(), sent.clone());
            streams.spawn(async move {
                let Ok(mut stream) = conn.open_uni().await else {
                    return;
                };
                while stream.write_chunk(noise.clone()).await.is_ok() {
                    sent.fetch_add(noise.len() as u64, Relaxed);
                }
            });
        }
    }
    while streams.join_next().await.is_some() {}
}

/// The server's side: takes everything, and sends for a while when asked to.
pub async fn serve(lanes: Arc<Lanes>, mut cr: quinn::RecvStream) {
    let work = async {
        let mut buf = Vec::new();
        while let Ok(Some(T_PROBE)) = read_frame(&mut cr, &mut buf).await {
            let Ok(ms) = Dec::new(&buf).var() else { break };
            let time = Duration::from_millis(ms.min(10_000));
            let _ = tokio::time::timeout(time, fill(lanes.clone(), Arc::default())).await;
        }
    };
    let drain = async {
        drain(lanes.clone(), Arc::default()).await;
        std::future::pending().await
    };
    crate::lanes::first(work, drain).await;
}

/// Compresses parts of the source as a transfer would.
fn compression(path: &str, cfg: &Config) -> Result<Option<Compression>> {
    let tree = scan_source(path, &Filter::new(&cfg.options)?)?;
    let files: Vec<_> = tree.entries.iter().filter(|e| e.size > 0).collect();
    let step = files.len().div_ceil(SAMPLES).max(1);
    let files: Vec<_> = files.into_iter().step_by(step).collect();
    let mut data = Vec::new();
    for entry in &files {
        let path = match tree.single_file {
            true => tree.base.clone(),
            false => tree.base.join(&entry.path),
        };
        // What cannot be read is reported when it is copied.
        if let Ok(file) = File::open(path) {
            let share = (SAMPLE / files.len()) as u64;
            let _ = file.take(share).read_to_end(&mut data);
        }
    }
    if data.is_empty() {
        return Ok(None);
    }
    let level = cfg.options.compress_level;
    let mut z = zstd::bulk::Compressor::new(level)?;
    let started = Instant::now();
    let mut after = 0;
    for block in data.chunks(BLOCK) {
        after += z.compress(block)?.len().min(block.len());
    }
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let speed = data.len() as f64 / started.elapsed().as_secs_f64().max(1e-9);
    Ok(Some(Compression {
        level,
        ratio: data.len() as f64 / after.max(1) as f64,
        speed: speed * threads.min(cfg.options.jobs) as f64,
    }))
}
