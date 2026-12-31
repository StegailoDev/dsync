//! Session setup: locations, SSH bootstrap, the daemon, and the glue that
//! runs the local half of a transfer.

use crate::error::{Context, Error, Result};
use crate::event::Events;
use crate::lanes::{self, Lanes, SessionId, first};
use crate::proto::*;
use crate::receiver::run_receiver;
use crate::relay::{self, PIPE_CLIENT, PIPE_SERVER, PipeSocket};
use crate::removal;
use crate::scan::join_safe;
use crate::select;
use crate::sender::{Source, run_sender};
use crate::stats::{Failed, Stats, report_progress};
use crate::tasks::{self, Cancel};
use crate::transport::{self, Congestion, Fingerprint, Identity};
use crate::wire::{self, Dec, Frame, hex, read_frame};
use crate::{ErrorKind, bail, err, gone, misuse};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// Default UDP port of the daemon, and the first one tried by servers
/// started over SSH.
pub const DEFAULT_PORT: u16 = 7444;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Someone may have to type a password.
const BOOTSTRAP_TIMEOUT: Duration = Duration::from_secs(120);
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// Shorter: a firewall that drops packets delays the use of SSH instead.
const TCP_TIMEOUT: Duration = Duration::from_millis(1500);
const CLOSE_GRACE: Duration = Duration::from_millis(50);
const READY: &str = "DSYNC-READY";

/// One end of a transfer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    /// A path on this machine.
    Local(String),
    /// `[user@]host:path`, reached by starting `dsync --server` over SSH.
    Ssh { target: String, path: String },
    /// `http://`, `https://` or `ftp://`, only as a source.
    Web(String),
    /// `s3://bucket/path`
    S3(crate::web::Place),
    /// `dsync://host[:port]/path`, served by `dsync serve`.
    Daemon {
        host: String,
        port: u16,
        path: String,
    },
}

impl Location {
    /// The other computer, for messages.
    fn host(&self) -> &str {
        match self {
            Location::Ssh { target, .. } => target,
            Location::Daemon { host, .. } => host,
            Location::S3(place) => &place.bucket,
            Location::Local(path) | Location::Web(path) => path,
        }
    }

    pub(crate) fn parse_inner(s: &str) -> Result<Self> {
        if let Some(rest) = s.strip_prefix("dsync://") {
            let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
            let (host, port) = split_host_port(authority)?;
            return Ok(Location::Daemon {
                host,
                port: port.unwrap_or(DEFAULT_PORT),
                path: path.to_string(),
            });
        }
        let scheme = s.split_once("://").map(|(s, _)| s.to_ascii_lowercase());
        match scheme.as_deref() {
            Some("http" | "https" | "ftp") => return Ok(Location::Web(s.to_string())),
            Some("s3") => return crate::web::Place::parse(s).map(Location::S3),
            Some(other) if other.bytes().all(|b| b.is_ascii_alphanumeric()) => {
                let e = err!("dsync does not know {other}://").of(ErrorKind::Usage);
                let known = "a path, HOST:PATH, dsync://, s3://, http://, https:// or ftp://";
                return Err(e.hint(format!("a place is {known}")));
            }
            _ => {}
        }
        let b = s.as_bytes();
        let windows_drive = b.len() >= 2
            && b[0].is_ascii_alphabetic()
            && b[1] == b':'
            && (b.len() == 2 || b[2] == b'\\' || b[2] == b'/');
        if !windows_drive {
            if let Some((host, path)) = s.split_once(':') {
                if !host.is_empty() && !host.contains('/') && !host.contains('\\') {
                    return Ok(Location::Ssh {
                        target: host.to_string(),
                        path: path.to_string(),
                    });
                }
            }
        }
        Ok(Location::Local(s.to_string()))
    }
}

pub fn split_host_port(s: &str) -> Result<(String, Option<u16>)> {
    if let Some(rest) = s.strip_prefix('[') {
        let (host, tail) = rest
            .split_once(']')
            .ok_or_else(|| err!("bad address {s}"))?;
        let port = match tail.strip_prefix(':') {
            Some(p) => Some(p.parse()?),
            None => None,
        };
        return Ok((host.to_string(), port));
    }
    match s.rsplit_once(':') {
        Some((h, p)) => Ok((h.to_string(), Some(p.parse()?))),
        None => Ok((s.to_string(), None)),
    }
}

/// Client-side configuration of one transfer. Start from
/// [`Config::default`] and change what you need.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Config {
    pub options: Options,
    /// SSH command and leading arguments, e.g. `["ssh", "-p", "2222"]`. It
    /// inherits stderr, and may ask for a password on the terminal.
    pub ssh: Vec<String>,
    /// Program to start on the remote side.
    pub remote_dsync: String,
    /// Range of UDP and TCP ports for the remote side to listen on.
    pub ports: Option<(u16, u16)>,
    pub congestion: Congestion,
    /// Daemon token (falls back to `DSYNC_TOKEN`).
    pub token: Option<String>,
    /// Expected daemon certificate fingerprint.
    pub fingerprint: Option<Fingerprint>,
    /// Receives warnings, transferred paths and progress.
    pub events: Events,
    /// Emit [`Event::Progress`](crate::Event::Progress).
    pub progress: bool,
    /// Stops what was started with this configuration.
    pub cancel: Cancel,
    pub transport: TransportMode,
    /// Connections per session. Over TCP and through SSH, long transfers may
    /// use twice as many.
    pub connections: usize,
    /// How often to try again after a connection broke, without getting any
    /// further. Large files continue where they were interrupted.
    pub retries: u32,
    /// Connections to web servers, FTP servers and S3. The default depends on
    /// what is transferred.
    pub web_connections: Option<usize>,
    /// Sent to web servers: names in lower case, and values.
    pub headers: Vec<(String, String)>,
    /// URL of a storage other than AWS.
    pub s3_endpoint: Option<String>,
    pub s3_region: Option<String>,
    /// Section of the AWS configuration files.
    pub s3_profile: Option<String>,
    /// The same for the source, if both places are in S3 and it needs others.
    pub s3_source_endpoint: Option<String>,
    pub s3_source_region: Option<String>,
    pub s3_source_profile: Option<String>,
    /// Copy what is new, changed or deleted on either side to the other one.
    /// Both are directories, or places in S3.
    pub two_way: bool,
    /// What to do if a file has changed on both sides. By default, that is an
    /// error, and neither is overwritten.
    pub prefer: Option<Prefer>,
    /// Leave files alone that exist in the destination, even if they differ.
    /// Only between two places in S3.
    pub ignore_existing: bool,
    /// Options `s3-access-key`, `s3-secret-key` and `s3-session-token`.
    pub(crate) s3_keys: crate::web::Keys,
    pub(crate) s3_source_keys: crate::web::Keys,
    /// Options `user` and `bearer`.
    pub(crate) login: Option<crate::web::Login>,
    /// What to download with. Otherwise that is tried if it takes long.
    pub(crate) http: Option<crate::web::Protocol>,
    /// What a downloaded file must have.
    pub(crate) digest: Option<crate::web::Digest>,
}

/// Which version of a file wins, with [`Config::two_way`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Prefer {
    /// The one that was stored last.
    Newer,
    Src,
    Dst,
}

/// How to reach an SSH remote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportMode {
    /// QUIC over UDP, or through the SSH session when UDP is blocked. Long
    /// transfers also try TCP (or SSH, when TCP is blocked) and use it if it
    /// is faster than UDP.
    Auto,
    /// QUIC over UDP only.
    Direct,
    /// QUIC over TCP connections only.
    Tcp,
    /// QUIC tunnelled through the SSH session (no extra open ports needed).
    Ssh,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            options: Options::default(),
            ssh: vec!["ssh".into()],
            remote_dsync: "dsync".into(),
            ports: None,
            congestion: Congestion::Cubic,
            token: None,
            fingerprint: None,
            events: Events::default(),
            progress: false,
            cancel: Cancel::new(),
            transport: TransportMode::Auto,
            connections: 4,
            retries: 5,
            web_connections: None,
            s3_endpoint: None,
            s3_region: None,
            s3_profile: None,
            s3_source_endpoint: None,
            s3_source_region: None,
            s3_source_profile: None,
            two_way: false,
            prefer: None,
            ignore_existing: false,
            headers: Vec::new(),
            s3_keys: Default::default(),
            s3_source_keys: Default::default(),
            login: None,
            http: None,
            digest: None,
        }
    }
}

impl Config {
    /// How many requests to servers without dsync to have at the same time, if
    /// the user does not say.
    pub(crate) fn requests(&self, default: usize) -> usize {
        let count = self.web_connections.unwrap_or(default);
        crate::limit::connections(count, self.options.bwlimit)
    }

    pub(crate) fn set_inner(&mut self, name: &str, value: &str) -> Result<()> {
        let flag = || match value {
            "true" | "1" | "yes" | "on" => Ok(true),
            "false" | "0" | "no" | "off" => Ok(false),
            _ => Err(err!("expected true or false, got {value:?}")),
        };
        let count = || {
            let count = value.parse::<usize>();
            count.map_err(|_| err!("expected a number, got {value:?}"))
        };
        let secret = || match value.trim() {
            // Such as from a variable that is not set.
            "" => Err(err!("it is empty")),
            value => Ok(crate::web::Secret(value.into())),
        };
        let mut apply = || -> Result<()> {
            let o = &mut self.options;
            match name {
                "dry-run" => o.dry_run = flag()?,
                "checksum" => o.checksum = flag()?,
                "delete" => o.delete = flag()?,
                "whole-file" => o.whole_file = flag()?,
                "fsync" => o.fsync = flag()?,
                "perms" => o.preserve_perms = flag()?,
                "compress-level" => {
                    let range = zstd::compression_level_range();
                    let highest = range.end();
                    let level = value.parse().ok().filter(|level| range.contains(level));
                    o.compress_level = level.ok_or_else(|| {
                        err!("expected 0 (off) to {highest}, or a negative number, got {value:?}")
                    })?;
                }
                "jobs" => o.jobs = count()?.clamp(1, 64),
                "exclude" => o.excludes.push(value.to_string()),
                "exclude-regex" => {
                    crate::filter::regex(value)?;
                    o.exclude_regexes.push(value.to_string());
                }
                "backup-dir" => o.backup_dir = Some(value.to_string()),
                "max-delete" => o.max_delete = Some(count()? as u64),
                "bwlimit" => o.bwlimit = crate::limit::parse(value)?,
                "resume" => o.resume = flag()?,
                "files-from" => {
                    let files = o.files.get_or_insert_default();
                    files.extend(select::read_list(value)?);
                }
                "since" => o.since = Some(crate::when::parse(value, SystemTime::now())?),
                "before" => o.before = Some(crate::when::parse(value, SystemTime::now())?),
                "time" => {
                    o.time = match value {
                        "either" => FileTime::Either,
                        "modified" => FileTime::Modified,
                        "created" => FileTime::Created,
                        _ => bail!("expected either, modified or created, got {value:?}"),
                    }
                }
                "ssh" => self.ssh = split_command(value),
                "remote-dsync" => self.remote_dsync = value.to_string(),
                "port" => self.ports = Some(parse_ports(value)?),
                "connections" => {
                    let count = count()?.max(1);
                    self.connections = count.min(16);
                    self.web_connections = Some(count.min(256));
                }
                "header" => self.headers.push(crate::web::parse_header(value)?),
                "digest" => self.digest = Some(crate::web::Digest::parse(value)?),
                "http" => {
                    self.http = match value {
                        "auto" => None,
                        "1" | "1.1" => Some(crate::web::Protocol::Http1),
                        "2" => Some(crate::web::Protocol::Http2),
                        "3" => Some(crate::web::Protocol::Http3),
                        _ => bail!("expected auto, 1.1, 2 or 3, got {value:?}"),
                    }
                }
                "s3-endpoint" => self.s3_endpoint = Some(value.into()),
                "s3-region" => self.s3_region = Some(value.into()),
                "s3-profile" => self.s3_profile = Some(value.into()),
                "s3-source-endpoint" => self.s3_source_endpoint = Some(value.into()),
                "s3-source-region" => self.s3_source_region = Some(value.into()),
                "s3-source-profile" => self.s3_source_profile = Some(value.into()),
                "s3-access-key" => self.s3_keys.access = Some(secret()?),
                "s3-secret-key" => self.s3_keys.secret = Some(secret()?),
                "s3-session-token" => self.s3_keys.session = Some(secret()?),
                "s3-source-access-key" => self.s3_source_keys.access = Some(secret()?),
                "s3-source-secret-key" => self.s3_source_keys.secret = Some(secret()?),
                "s3-source-session-token" => self.s3_source_keys.session = Some(secret()?),
                "user" => self.login = Some(crate::web::Login::basic(value)?),
                "bearer" => self.login = Some(crate::web::Login::bearer(value)?),
                "two-way" => self.two_way = flag()?,
                "ignore-existing" => self.ignore_existing = flag()?,
                "prefer" => {
                    self.prefer = Some(match value {
                        "newer" => Prefer::Newer,
                        "src" => Prefer::Src,
                        "dst" => Prefer::Dst,
                        _ => bail!("expected newer, src or dst, got {value:?}"),
                    })
                }
                "retries" => self.retries = count()?.try_into().unwrap_or(u32::MAX),
                "transport" => {
                    self.transport = match value {
                        "auto" => TransportMode::Auto,
                        "direct" => TransportMode::Direct,
                        "tcp" => TransportMode::Tcp,
                        "ssh" => TransportMode::Ssh,
                        _ => bail!("expected auto, direct, tcp or ssh, got {value:?}"),
                    }
                }
                "cc" => {
                    self.congestion = match value {
                        "cubic" => Congestion::Cubic,
                        "bbr" => Congestion::Bbr,
                        _ => bail!("expected cubic or bbr, got {value:?}"),
                    }
                }
                "token" => self.token = Some(value.to_string()),
                "fingerprint" => self.fingerprint = Some(transport::parse_fingerprint(value)?),
                "progress" => self.progress = flag()?,
                _ => bail!("unknown option"),
            }
            Ok(())
        };
        apply()
            .with_ctx(|| name.to_string())
            .map_err(|e| e.of(ErrorKind::Usage))
    }
}

fn parse_ports(s: &str) -> Result<(u16, u16)> {
    let (a, b) = s.split_once('-').unwrap_or((s, s));
    match (a.parse(), b.parse()) {
        (Ok(a), Ok(b)) if a <= b => Ok((a, b)),
        _ => bail!("expected a port like 7444 or a range like 7444-7459, got {s:?}"),
    }
}

/// Splits a command line into words, honouring quotes.
fn split_command(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote = None;
    for c in s.chars() {
        match (quote, c) {
            (None, '"' | '\'') => quote = Some(c),
            (Some(q), c) if c == q => quote = None,
            (None, c) if c.is_whitespace() => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            (_, c) => cur.push(c),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Outcome of a transfer.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Report {
    /// Counters reported by the receiving side (authoritative for what was
    /// written).
    pub receiver: Totals,
    /// Counters of the sending side.
    pub sender: Totals,
    pub elapsed: Duration,
    /// UDP bytes sent / received by this process.
    pub udp_tx: u64,
    pub udp_rx: u64,
    pub rtt: Duration,
    pub lost_packets: u64,
    /// Connections the session ended up using.
    pub connections: usize,
    /// The source was local and the destination remote (or both local).
    pub push: bool,
    /// How many of the transferred files went to the source. That only happens
    /// between two places in S3, if it is allowed.
    pub files_to_src: u64,
    /// What [`errors`](Self::errors) counts, and why. There may be fewer: at most
    /// 10,000 from each side, and none from the other side if that is older than
    /// version 0.6.
    pub failed: Vec<Failed>,
}

impl Report {
    /// Files that could not be read, transferred, written or deleted. The
    /// rest of the transfer is complete.
    pub fn errors(&self) -> u64 {
        self.receiver.errors + self.sender.errors
    }

    /// The report as one line of JSON.
    pub fn to_json(&self) -> String {
        let t = &self.receiver;
        format!(
            concat!(
                "{{\"files\":{},\"dirs\":{},\"bytes\":{},\"files_transferred\":{},\"files_to_src\":{},",
                "\"files_unchanged\":{},\"files_deleted\":{},\"literal_bytes\":{},",
                "\"matched_bytes\":{},\"payload_bytes\":{},\"errors\":{},\"files_ignored\":{},",
                "\"udp_tx\":{},\"udp_rx\":{},\"rtt_ms\":{:.1},\"lost_packets\":{},\"connections\":{},",
                "\"elapsed_s\":{:.3},\"direction\":\"{}\",\"failed\":{}}}"
            ),
            t.files,
            t.dirs,
            t.bytes,
            t.files_transferred,
            self.files_to_src,
            t.files_unchanged,
            t.files_deleted,
            t.literal_bytes,
            t.matched_bytes,
            t.payload_bytes,
            self.errors(),
            self.sender.files_ignored,
            self.udp_tx,
            self.udp_rx,
            self.rtt.as_secs_f64() * 1000.0,
            self.lost_packets,
            self.connections,
            self.elapsed.as_secs_f64(),
            if self.push { "push" } else { "pull" },
            crate::stats::failed_as_json(&self.failed),
        )
    }
}

/// Whether there was a connection between two dsyncs.
pub(crate) static GATHER: AtomicBool = AtomicBool::new(false);

/// Called before a thread sleeps. While packets arrive in a steady flow, it would be
/// woken up for every few of them, which costs more than what is to be done then. So
/// this waits a moment for more, as network cards do. Windows sleeps for longer than
/// asked, which made transfers slower there, as it did with S3.
#[cfg(target_os = "linux")]
fn gather() {
    /// That many times in a row, with this much time for all of them.
    const TIMES: u32 = 16;
    const WITHIN: Duration = Duration::from_millis(16);
    const WAIT: Duration = Duration::from_micros(250);
    thread_local! {
        static SLEEPS: std::cell::Cell<(u32, Option<Instant>)> =
            const { std::cell::Cell::new((0, None)) };
    }
    let (count, since) = SLEEPS.get();
    let now = Instant::now();
    match since {
        Some(since) if now - since < WITHIN => {
            SLEEPS.set((count + 1, Some(since)));
            if count >= TIMES && GATHER.load(Ordering::Relaxed) {
                std::thread::sleep(WAIT);
            }
        }
        // It was busy until now, and probably still is.
        Some(_) if count >= TIMES => SLEEPS.set((TIMES / 2, Some(now))),
        _ => SLEEPS.set((0, Some(now))),
    }
}

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime> {
    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(2, 4);
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    #[cfg(target_os = "linux")]
    builder.on_thread_park(gather);
    Ok(builder
        .worker_threads(workers)
        .max_blocking_threads(64)
        .thread_stack_size(512 * 1024)
        .enable_all()
        .build()?)
}

/// Enough for everything that is polled on one thread, also without
/// optimization. The main thread of a program has only 1 MiB on Windows.
const STACK: usize = 8 << 20;

/// Runs a future on a thread of its own, as the caller's may have little space.
pub(crate) fn block_on<T: Send, F: Future<Output = T>>(
    runtime: &tokio::runtime::Runtime,
    work: impl FnOnce() -> F + Send,
) -> Result<T> {
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new()
            .name("dsync".into())
            .stack_size(STACK)
            .spawn_scoped(scope, || runtime.block_on(work()))?;
        Ok(thread
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
    })
}

/// Waits for Ctrl-C, or to be asked to stop.
pub(crate) async fn interrupted() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending().await
        }
    };
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let terminated = async {
            match signal(SignalKind::terminate()) {
                Ok(mut s) => drop(s.recv().await),
                Err(_) => std::future::pending().await,
            }
        };
        first(ctrl_c, terminated).await;
    }
    #[cfg(not(unix))]
    ctrl_c.await;
}

/// How far one attempt got.
#[derive(Default)]
struct Link {
    /// The connection broke, so another attempt may help.
    lost: bool,
    /// File data arrived, some of which the next attempt can use.
    progress: bool,
}

/// `--user` and `--bearer` would be of no use for other places.
pub(crate) fn check_login(src: &Location, dst: Option<&Location>, cfg: &Config) -> Result<()> {
    if cfg.login.is_none() || matches!(src, Location::Web(_)) {
        return Ok(());
    }
    let hint = match (src, dst) {
        (Location::S3(_), _) | (_, Some(Location::S3(_))) => {
            "S3 needs --s3-access-key and --s3-secret-key"
        }
        (Location::Daemon { .. }, _) | (_, Some(Location::Daemon { .. })) => {
            "a dsync daemon needs --token"
        }
        _ => "SSH uses its own keys and settings, see --ssh",
    };
    let e = err!("--user and --bearer are for downloads from web and FTP servers");
    Err(e.of(ErrorKind::Usage).hint(hint))
}

pub async fn sync_async(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    let src = Location::parse_inner(src)?;
    let dst = Location::parse_inner(dst)?;
    check_login(&src, Some(&dst), cfg)?;
    select::check(&src, cfg)?;
    let cfg = &removal::prepare(cfg)?;
    match (&src, &dst) {
        (Location::Web(url), Location::Local(path)) => {
            return crate::web::download(url, path, cfg).await;
        }
        (Location::S3(_), Location::S3(_)) => {
            return crate::web::s3_sync(&src, &dst, cfg).await;
        }
        _ if cfg.ignore_existing => {
            misuse!("--ignore-existing only works between two places in S3")
        }
        (Location::S3(_), _) | (_, Location::S3(_)) if cfg.two_way => {
            misuse!("--two-way works between two places in S3, or between two others")
        }
        (Location::S3(_), Location::Local(_)) | (Location::Local(_), Location::S3(_)) => {
            return crate::web::s3_sync(&src, &dst, cfg).await;
        }
        (Location::S3(_), _) | (_, Location::S3(_)) => {
            misuse!("files in S3 can only be copied to and from a local path or S3")
        }
        (Location::Web(_), _) | (_, Location::Web(_)) => {
            misuse!(
                "web and FTP servers can only be the source, and the destination has to be local"
            )
        }
        _ if cfg.two_way => return crate::watch::run(&src, &dst, cfg, true).await,
        _ => {}
    }
    let started = Instant::now();
    let mut failures = 0;
    let mut connected = false;
    loop {
        let mut link = Link::default();
        // Nothing of this attempt may get in the way of the next one.
        let session = run_session(&src, &dst, cfg, &mut link);
        let result = tasks::run(&cfg.cancel, session).await;
        if link.progress {
            failures = 0;
        }
        connected |= link.lost;
        // Once it has worked, not getting a connection again means the same.
        let again = match &result {
            Ok(report) => link.lost && report.errors() > 0,
            Err(_) => connected,
        };
        if !again || failures >= cfg.retries {
            return result.map(|report| Report {
                elapsed: started.elapsed(),
                ..report
            });
        }
        let wait = Duration::from_secs(1 << failures.min(5));
        failures += 1;
        let why = match result {
            Ok(_) => "a connection was lost".into(),
            Err(e) => e.to_string(),
        };
        cfg.events
            .warn(format!("{why}; trying again in {} s", wait.as_secs()));
        tokio::time::sleep(wait).await;
    }
}

async fn run_session(
    src: &Location,
    dst: &Location,
    cfg: &Config,
    link: &mut Link,
) -> Result<Report> {
    let started = Instant::now();
    let (remote, server_role, local_path) = match (src, dst) {
        // For two local paths, this process is the server as well.
        (src, Location::Local(path)) => (src, Role::Sender, path.clone()),
        (Location::Local(path), dst) => (dst, Role::Receiver, path.clone()),
        _ => {
            let e = err!("both places are remote, but one has to be on this computer");
            let hint =
                "start dsync on one of the two computers instead, like: ssh HOST dsync SRC DST";
            return Err(e.of(ErrorKind::Usage).hint(hint));
        }
    };
    let opts = Arc::new(cfg.options.clone());
    let stats = Arc::new(Stats::new(&opts));
    let mut session = Session::start(remote, server_role, 0, cfg, stats.clone()).await?;
    let (cs, cr) = session.control.take().expect("not used yet");
    let (lanes, features) = (session.lanes.clone(), session.features);

    let progress = cfg
        .progress
        .then(|| tasks::spawn(report_progress(stats.clone(), cfg.events.clone())));
    let events = cfg.events.clone();
    let result = if server_role == Role::Sender {
        let (stats, dest) = (stats.clone(), local_path);
        run_receiver(
            lanes, cs, cr, dest, opts, features, stats, events, false, None,
        )
        .await
        .map(|o| (o.sender, o.failed, true))
    } else {
        let (stats, source) = (stats.clone(), Source::Path(local_path));
        run_sender(lanes, cs, cr, source, opts, features, stats, events)
            .await
            .map(|o| (o.receiver, o.failed, false))
    }
    .map(|(theirs, failed, receiving)| match receiving {
        true => (stats.totals(), theirs, failed),
        false => (theirs, stats.totals(), failed),
    });
    if let Some(progress) = progress {
        progress.abort();
        // Nothing may be reported after the final result.
        let _ = progress.await;
    }
    link.lost = session.is_lost();
    link.progress = stats.literal_bytes.load(Ordering::Relaxed) > 0;
    let is_gone = |e: &Error| e.kind() == ErrorKind::Connection;
    if result.as_ref().is_err_and(is_gone) {
        // The reason may arrive a little later than the end of everything else.
        let primary = session.lanes.connections().swap_remove(0);
        let _ = tokio::time::timeout(Duration::from_millis(300), primary.closed()).await;
    }
    // Unless it is only that this side has ended.
    let why = session.lanes.why_failed();
    let why = why.filter(|why| !is_gone(why));
    let net = session.end().await;
    let (receiver, sender, theirs) = result.map_err(|e| match why {
        Some(why) if is_gone(&e) => at(remote, why),
        _ => e,
    })?;
    let mut failed = stats.all_failed();
    failed.extend(theirs);
    Ok(Report {
        failed,
        receiver,
        sender,
        elapsed: started.elapsed(),
        udp_tx: net.udp_tx,
        udp_rx: net.udp_rx,
        rtt: net.rtt,
        lost_packets: net.lost,
        connections: net.connections,
        push: server_role == Role::Receiver,
        files_to_src: 0,
    })
}

/// A connection to a server, before anything was said.
struct Connected {
    endpoint: quinn::Endpoint,
    conn: quinn::Connection,
    token: Vec<u8>,
    path: String,
    routes: Routes,
    child: Option<Ssh>,
    /// The server is in this process.
    local_server: Option<LocalServer>,
}

/// A running `ssh` command. It ends by itself once nothing is connected to it.
struct Ssh(Option<Child>);

impl Ssh {
    fn running(&mut self) -> &mut Child {
        self.0.as_mut().expect("until it is dropped")
    }

    fn take(mut self) -> Option<Child> {
        self.0.take()
    }
}

impl Drop for Ssh {
    fn drop(&mut self) {
        if let Some(child) = self.0.take() {
            tasks::later(async move {
                let finish = move || finish_children(vec![child]);
                let _ = tasks::spawn_blocking(finish).await;
            });
        }
    }
}

type LocalServer = tasks::Task<()>;

async fn connect(remote: &Location, cfg: &Config) -> Result<Connected> {
    let mut child = None;
    let mut local_server = None;
    let mut routes = Routes::default();
    let (endpoint, conn, token, path) = match remote.clone() {
        Location::Local(path) => {
            let identity = Identity::generate()?;
            let token = transport::random_bytes::<32>()?;
            let server = transport::server_config(&identity, cfg.congestion, false)?;
            let ep = transport::endpoint("127.0.0.1:0".parse()?, Some(server))?;
            let addr = ep.local_addr()?;
            let fp = identity.fingerprint();
            local_server = Some(tasks::spawn(async move {
                let Some(incoming) = ep.accept().await else {
                    return;
                };
                if let Ok(conn) = incoming.await {
                    // The client is told if something goes wrong.
                    let _ = serve_connection(conn, &token, None, false, Events::default()).await;
                }
            }));
            let (ep, conn, _) =
                transport::connect(addr, Some(fp), cfg.congestion, CONNECT_TIMEOUT).await?;
            (ep, conn, token.to_vec(), path.clone())
        }
        Location::Ssh { target, path } => {
            let mut boot = {
                let (cfg, target) = (cfg.clone(), target.clone());
                tasks::spawn_blocking(move || ssh_bootstrap(&cfg, &target)).await??
            };
            let fp = Some(boot.fingerprint);
            let cc = cfg.congestion;
            let (ep, conn) = if cfg.transport == TransportMode::Direct {
                let (ep, conn, _) = transport::connect(boot.addr, fp, cc, CONNECT_TIMEOUT).await?;
                (ep, conn)
            } else if cfg.transport == TransportMode::Tcp {
                let addr = boot
                    .tcp_addr
                    .ok_or_else(|| err!("the server cannot listen on TCP"))?;
                connect_tcp(addr, fp, cc).await?
            } else {
                // Start the tunnel right away; in auto mode race it against
                // a direct UDP connection and prefer the direct one.
                let mut stdin = boot.child.running().stdin.take().expect("piped stdin");
                stdin.write_all(b"RELAY\n")?;
                stdin.flush()?;
                let reader = boot.stdout.take().expect("bootstrap stdout");
                let pipe = PipeSocket::new(reader, stdin, PIPE_CLIENT, PIPE_SERVER)?;
                let pipe_ep = transport::pipe_endpoint(pipe, None)?;
                let tunnel = tasks::spawn(transport::connect_on(
                    pipe_ep,
                    PIPE_SERVER,
                    fp,
                    cc,
                    true,
                    CONNECT_TIMEOUT,
                ));
                let direct = (cfg.transport == TransportMode::Auto)
                    .then(|| tasks::spawn(transport::connect(boot.addr, fp, cc, PROBE_TIMEOUT)));
                let (ep, conn, via) = race_connections(tunnel, direct).await?;
                cfg.events.info(format!("connected via {via}"));
                (ep, conn)
            };
            routes = Routes {
                fingerprint: fp,
                udp: (!relay::is_pipe(&conn)).then_some(boot.addr),
                tcp: boot
                    .tcp_addr
                    .filter(|_| matches!(cfg.transport, TransportMode::Auto | TransportMode::Tcp)),
                ssh: boot
                    .attach_port
                    .filter(|_| matches!(cfg.transport, TransportMode::Auto | TransportMode::Ssh))
                    .map(|port| LaneRoute::Ssh {
                        target: target.clone(),
                        port,
                    }),
            };
            child = Some(boot.child);
            (ep, conn, boot.token, path)
        }
        Location::Daemon { host, port, path } => {
            let addr = resolve(&host, port)?;
            let key = format!("{host}:{port}");
            let pinned = cfg.fingerprint.or_else(|| known_host(&key));
            let connected = transport::connect(addr, pinned, cfg.congestion, CONNECT_TIMEOUT);
            let (ep, conn, seen) = connected.await.map_err(|e| {
                let kind = match e.message().contains("fingerprint") {
                    true => ErrorKind::Authentication,
                    false => ErrorKind::Connection,
                };
                let hint = match kind {
                    ErrorKind::Authentication => {
                        "either the server has a new certificate, or this is another server. If you \
                         expect that, give the new one with --fingerprint"
                    }
                    _ => "is `dsync serve` running there, and does the firewall let UDP through?",
                };
                e.of(kind).hint(hint)
            })?;
            if pinned.is_none() {
                if let Some(fp) = seen {
                    cfg.events.warn(format!(
                        "trusting new server {key} with fingerprint {}",
                        hex(&fp)
                    ));
                    remember_host(&key, &fp);
                }
            }
            routes.fingerprint = pinned.or(seen);
            routes.udp = Some(addr);
            let token = cfg
                .token
                .clone()
                .or_else(|| std::env::var("DSYNC_TOKEN").ok())
                .unwrap_or_default();
            (ep, conn, token.into_bytes(), path)
        }
        Location::Web(_) | Location::S3(_) => bail!("not a place for this"),
    };
    Ok(Connected {
        endpoint,
        conn,
        token,
        path,
        routes,
        child,
        local_server,
    })
}

/// The client's side of a session.
pub(crate) struct Session {
    pub lanes: Arc<Lanes>,
    /// What both sides know.
    pub features: u64,
    pub control: Option<(quinn::SendStream, quinn::RecvStream)>,
    /// What a server that watches says about itself.
    pub watch: u64,
    child_is_gone: Arc<AtomicBool>,
    /// Until the session has ended.
    rest: Option<Rest>,
}

/// What has to be put away at the end of a session.
struct Rest {
    lanes: Arc<Lanes>,
    extra: Arc<ExtraLanes>,
    joiner: tasks::Task<()>,
    endpoint: quinn::Endpoint,
    child: Arc<Mutex<Option<Ssh>>>,
    /// Notices when the `ssh` command ends.
    child_watcher: tasks::Task<()>,
    local_server: Option<LocalServer>,
}

/// If nobody waited for the end, it comes later.
impl Drop for Session {
    fn drop(&mut self) {
        if let Some(rest) = self.rest.take() {
            // The server should not go on in the meantime.
            rest.lanes.close_all(b"cancelled");
            tasks::later(async move {
                rest.end().await;
            });
        }
    }
}

/// Closes the connections if the `ssh` command ends before they do. Over UDP,
/// it would take long to find out otherwise that there is no server any more.
async fn watch_child(child: Arc<Mutex<Option<Ssh>>>, lanes: Arc<Lanes>, gone: Arc<AtomicBool>) {
    let has_ended = || match &mut *child.lock().expect("child lock") {
        Some(child) => !matches!(child.running().try_wait(), Ok(None)),
        None => false,
    };
    while !has_ended() {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // If the server has closed them, that arrives.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let open = |c: &quinn::Connection| c.close_reason().is_none();
    if lanes.connections().first().is_some_and(open) {
        gone.store(true, Ordering::Relaxed);
        lanes.close_all(b"no server");
    }
}

impl Session {
    /// Connects to a server and tells it what to do. More connections follow if
    /// `stats` shows that much is transferred.
    pub async fn start(
        remote: &Location,
        role: Role,
        watch: u64,
        cfg: &Config,
        stats: Arc<Stats>,
    ) -> Result<Self> {
        let Connected {
            endpoint,
            conn,
            token,
            path,
            routes,
            child,
            local_server,
        } = connect(remote, cfg).await?;
        // Extra connections start now, in parallel with the handshake, and join
        // the session as soon as its id is known.
        let lanes = Lanes::new(conn.clone());
        let extra = Arc::new(ExtraLanes::default());
        let (id_tx, id_rx) = tokio::sync::watch::channel(None);
        let joiner = tasks::spawn(open_lanes(
            routes,
            cfg.clone(),
            token.clone(),
            id_rx,
            lanes.clone(),
            extra.clone(),
            stats,
        ));
        let child = Arc::new(Mutex::new(child));
        let child_is_gone = Arc::new(AtomicBool::new(false));
        let watcher = watch_child(child.clone(), lanes.clone(), child_is_gone.clone());
        let rest = Rest {
            lanes: lanes.clone(),
            extra,
            joiner,
            endpoint,
            child,
            child_watcher: tasks::spawn(watcher),
            local_server,
        };
        let mut session = Self {
            lanes,
            features: 0,
            control: None,
            watch: 0,
            child_is_gone,
            rest: Some(rest),
        };
        let hello = Hello {
            token,
            server_role: role,
            path,
            options: cfg.options.clone(),
            features: FEATURES,
            watch,
        };
        let (mut cs, mut cr) = conn.open_bi().await?;
        wire::write(&mut cs, hello.encode().finish()).await?;
        let mut buf = Vec::new();
        let id: SessionId = match read_frame(&mut cr, &mut buf).await? {
            Some(T_HELLO_OK) => {
                let mut d = Dec::new(&buf);
                d.var()?;
                let id = d.raw(16)?.try_into()?;
                session.features = decode_features(&mut d)?;
                if session.features & F_FILTERS == 0 && cfg.options.needs_filters() {
                    session.end().await;
                    return Err(too_old(remote, "0.4"));
                }
                if session.features & F_LIMITS == 0 && cfg.options.needs_limits(role) {
                    session.end().await;
                    return Err(too_old(remote, "0.5"));
                }
                if session.features & F_DETAILS == 0 && cfg.options.needs_choice(role) {
                    session.end().await;
                    return Err(too_old(remote, "0.6"));
                }
                if role == Role::Watch {
                    session.watch = d.var()?;
                }
                id
            }
            Some(T_ERROR) => {
                let why = error_from(&buf);
                session.end().await;
                if why.message().starts_with("unknown role") {
                    return Err(too_old(remote, role.since()));
                }
                return Err(at(remote, why));
            }
            _ => bail!("unexpected handshake reply"),
        };
        let _ = id_tx.send(Some(id));
        session.control = Some((cs, cr));
        Ok(session)
    }

    /// Whether a connection broke. Not if one side ended it.
    pub fn is_lost(&self) -> bool {
        let gone = self.child_is_gone.load(Ordering::Relaxed);
        gone || self.lanes.connections().iter().any(|c| {
            use quinn::ConnectionError::*;
            matches!(c.close_reason(), Some(TimedOut | Reset | TransportError(_)))
        })
    }

    /// Waits for the extra connections, if they are made at all.
    pub async fn all_connected(&mut self, limit: Duration) {
        if let Some(rest) = &mut self.rest {
            let _ = tokio::time::timeout(limit, &mut rest.joiner).await;
        }
    }

    pub async fn end(mut self) -> NetStats {
        let rest = self.rest.take().expect("it ends once");
        let net = NetStats::of(&self.lanes.connections());
        // Also if nobody waits for it any more.
        tasks::surely(rest.end()).await.unwrap_or(net)
    }
}

impl Rest {
    async fn end(self) -> NetStats {
        self.joiner.abort();
        self.child_watcher.abort();
        let conns = self.lanes.connections();
        let net = NetStats::of(&conns);
        self.lanes.close_all(b"done");
        let mut endpoints = std::mem::take(&mut *self.extra.endpoints.lock().expect("lanes lock"));
        endpoints.push(self.endpoint);
        // CONNECTION_CLOSE goes out at once; the draining period need not be
        // waited out in full. At the end of a pipe, the peer notices anyway.
        let udp = |e: &&quinn::Endpoint| e.local_addr().ok() != Some(PIPE_CLIENT);
        let idle = endpoints.iter().filter(udp).map(|e| e.wait_idle());
        let _ = tokio::time::timeout(CLOSE_GRACE, join_all(idle)).await;
        if let Some(server) = self.local_server {
            let _ = server.await;
        }
        let mut children = std::mem::take(&mut *self.extra.children.lock().expect("lanes lock"));
        children.extend(self.child.lock().expect("child lock").take());
        let children = children.into_iter().filter_map(Ssh::take).collect();
        let _ = tasks::spawn_blocking(move || finish_children(children)).await;
        net
    }
}

/// Waits for all futures (sequentially polled; they run concurrently).
async fn join_all<F: std::future::Future>(futures: impl Iterator<Item = F>) {
    for f in futures {
        f.await;
    }
}

pub(crate) struct NetStats {
    pub udp_tx: u64,
    pub udp_rx: u64,
    pub rtt: Duration,
    pub lost: u64,
    pub connections: usize,
}

impl NetStats {
    fn of(conns: &[quinn::Connection]) -> Self {
        let mut n = NetStats {
            udp_tx: 0,
            udp_rx: 0,
            rtt: conns.first().map(|c| c.rtt()).unwrap_or_default(),
            lost: 0,
            connections: conns.len(),
        };
        for c in conns {
            let s = c.stats();
            n.udp_tx += s.udp_tx.bytes;
            n.udp_rx += s.udp_rx.bytes;
            n.lost += s.path.lost_packets;
        }
        n
    }
}

/// How one extra connection reaches the server.
#[derive(Clone)]
enum LaneRoute {
    Udp(SocketAddr),
    Tcp(SocketAddr),
    /// One more SSH session, attached to the running server.
    Ssh {
        target: String,
        port: u16,
    },
}

/// The extra connections of a session. TCP is preferred to SSH.
#[derive(Default)]
struct Routes {
    fingerprint: Option<Fingerprint>,
    udp: Option<SocketAddr>,
    tcp: Option<SocketAddr>,
    ssh: Option<LaneRoute>,
}

/// Endpoints and SSH processes of the extra connections, for cleanup.
#[derive(Default)]
struct ExtraLanes {
    endpoints: std::sync::Mutex<Vec<quinn::Endpoint>>,
    children: std::sync::Mutex<Vec<Ssh>>,
}

async fn open_lanes(
    routes: Routes,
    cfg: Config,
    token: Vec<u8>,
    id: tokio::sync::watch::Receiver<Option<SessionId>>,
    lanes: Arc<Lanes>,
    extra: Arc<ExtraLanes>,
    stats: Arc<Stats>,
) {
    let cfg = Arc::new(cfg);
    let token = Arc::new(token);
    let mut tasks = tasks::Set::new();
    let mut open = |route: LaneRoute, count: usize| {
        for _ in 0..count {
            let (route, cfg, token, id) = (route.clone(), cfg.clone(), token.clone(), id.clone());
            let (lanes, extra) = (lanes.clone(), extra.clone());
            tasks.spawn(async move {
                match open_lane(&route, routes.fingerprint, &cfg, &token, id, &extra).await {
                    Ok(conn) => lanes.add(conn),
                    Err(e) => cfg.events.info(format!("extra connection failed: {e}")),
                }
            });
        }
    };
    if let Some(addr) = routes.udp {
        open(LaneRoute::Udp(addr), cfg.connections - 1);
    }
    if routes.tcp.is_some() || routes.ssh.is_some() {
        // Finds out early whether a firewall lets TCP through.
        let probe = routes
            .tcp
            .map(|addr| tasks::spawn(async move { tcp_connect(addr).await.map(|_| addr) }));
        // SSH sessions are costly to start: only for real data to move.
        while stats.bytes_planned.load(Ordering::Relaxed) < TUNNELS_AFTER {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let primary = &lanes.connections()[0];
        let over_udp = !relay::is_pipe(primary);
        let tcp = match probe {
            Some(probe) => probe.await.ok().and_then(Result::ok),
            None => None,
        };
        if over_udp {
            let long = if tcp.is_some() { LONG } else { LONG_FOR_SSH };
            wait_until_left(&stats, long, cfg.options.bwlimit).await;
        }
        // The session's own connection is one of them, unless it uses UDP.
        let count = cfg.connections * 2 - usize::from(!over_udp);
        match (tcp, routes.ssh) {
            (Some(addr), _) => open(LaneRoute::Tcp(addr), count),
            (None, Some(ssh)) => {
                let far = primary.rtt() > FAR;
                let spare = if far { 0 } else { cfg.connections };
                open(ssh, count - spare);
            }
            (None, None) => {}
        }
    }
    while tasks.join_next().await.is_some() {}
}

async fn tcp_connect(addr: SocketAddr) -> Result<TcpStream> {
    let connecting = tokio::net::TcpStream::connect(addr);
    let stream = tokio::time::timeout(TCP_TIMEOUT, connecting)
        .await
        .map_err(|_| err!("timed out"))
        .and_then(|r| r.map_err(Into::into))
        .with_ctx(|| format!("TCP connection to {addr}"))?
        .into_std()?;
    stream.set_nonblocking(false)?;
    Ok(stream)
}

/// Returns once a transfer has run for a moment and is expected to take at least
/// `seconds` more. Never if it is as fast as the user allows.
async fn wait_until_left(stats: &Stats, seconds: f64, limit: Option<u64>) {
    const TICK: Duration = Duration::from_millis(100);
    let done = || {
        stats.literal_bytes.load(Ordering::Relaxed) + stats.matched_bytes.load(Ordering::Relaxed)
    };
    while done() == 0 {
        tokio::time::sleep(TICK).await;
    }
    // The connections still get faster.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut samples = std::collections::VecDeque::from([(Instant::now(), done())]);
    loop {
        tokio::time::sleep(TICK).await;
        let now = done();
        samples.push_back((Instant::now(), now));
        if samples.len() > 10 {
            let (since, before) = samples.pop_front().expect("samples");
            let speed = now.saturating_sub(before) as f64 / since.elapsed().as_secs_f64();
            let planned = stats.bytes_planned.load(Ordering::Relaxed);
            if limit.is_some_and(|limit| speed >= 0.9 * limit as f64) {
                continue;
            }
            if speed > 0.0 && planned.saturating_sub(now) as f64 / speed >= seconds {
                return;
            }
        }
    }
}

async fn open_lane(
    route: &LaneRoute,
    fingerprint: Option<Fingerprint>,
    cfg: &Config,
    token: &[u8],
    mut id: tokio::sync::watch::Receiver<Option<SessionId>>,
    extra: &ExtraLanes,
) -> Result<quinn::Connection> {
    let conn = match route {
        LaneRoute::Udp(addr) => {
            let (ep, conn, _) =
                transport::connect(*addr, fingerprint, cfg.congestion, CONNECT_TIMEOUT).await?;
            extra.endpoints.lock().expect("lanes lock").push(ep);
            conn
        }
        LaneRoute::Tcp(addr) => {
            let (ep, conn) = connect_tcp(*addr, fingerprint, cfg.congestion).await?;
            extra.endpoints.lock().expect("lanes lock").push(ep);
            conn
        }
        LaneRoute::Ssh { target, port } => {
            let (program, base_args) = cfg
                .ssh
                .split_first()
                .ok_or_else(|| err!("empty ssh command"))?;
            // Never prompt: extra sessions only exist when keys (or a
            // control master) let them log in silently.
            let mut child = Command::new(program)
                .args(base_args)
                .args(["-o", "BatchMode=yes"])
                .arg(target)
                .arg(format!("{} --attach {port}", cfg.remote_dsync))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .with_ctx(|| format!("cannot run {program}"))?;
            let mut stdin = child.stdin.take().expect("piped stdin");
            let stdout = child.stdout.take().expect("piped stdout");
            let child = Ssh(Some(child));
            extra.children.lock().expect("lanes lock").push(child);
            // Not on the command line, which other users of the server can see.
            stdin.write_all(token)?;
            let pipe = PipeSocket::new(stdout, stdin, PIPE_CLIENT, PIPE_SERVER)?;
            let ep = transport::pipe_endpoint(pipe, None)?;
            let (ep, conn, _) = transport::connect_on(
                ep,
                PIPE_SERVER,
                fingerprint,
                cfg.congestion,
                true,
                CONNECT_TIMEOUT,
            )
            .await?;
            extra.endpoints.lock().expect("lanes lock").push(ep);
            conn
        }
    };
    let id = id
        .wait_for(Option::is_some)
        .await
        .map_err(|_| gone!("session ended"))?
        .expect("session id");
    let (mut cs, mut cr) = conn.open_bi().await?;
    let mut join = Frame::new(T_JOIN);
    join.raw(MAGIC).var(VERSION).bytes(token).raw(&id);
    wire::write(&mut cs, join.finish()).await?;
    let mut buf = Vec::new();
    match read_frame(&mut cr, &mut buf).await? {
        Some(T_HELLO_OK) => Ok(conn),
        Some(T_ERROR) => Err(error_from(&buf)),
        _ => bail!("unexpected reply to join"),
    }
}

/// Connects to a server over TCP.
async fn connect_tcp(
    addr: SocketAddr,
    fingerprint: Option<Fingerprint>,
    cc: Congestion,
) -> Result<(quinn::Endpoint, quinn::Connection)> {
    let pipe = relay::tcp_pipe(tcp_connect(addr).await?, PIPE_CLIENT, PIPE_SERVER)?;
    let ep = transport::pipe_endpoint(pipe, None)?;
    let (ep, conn, _) =
        transport::connect_on(ep, PIPE_SERVER, fingerprint, cc, true, CONNECT_TIMEOUT).await?;
    Ok((ep, conn))
}

type ConnectTask = tasks::Task<Result<(quinn::Endpoint, quinn::Connection, Option<Fingerprint>)>>;

/// Picks the direct connection when it succeeds within a short grace period
/// after the tunnel is up; otherwise the tunnel.
async fn race_connections(
    tunnel: ConnectTask,
    direct: Option<ConnectTask>,
) -> Result<(quinn::Endpoint, quinn::Connection, &'static str)> {
    let Some(direct) = direct else {
        let (ep, conn, _) = tunnel.await??;
        return Ok((ep, conn, "ssh tunnel"));
    };
    let mut tunnel = Some(tunnel);
    let mut tunnel_result = None;
    let mut grace_until = None;
    loop {
        if direct.is_finished() {
            match direct.await? {
                Ok((ep, conn, _)) => {
                    if let Some(t) = tunnel.take() {
                        t.abort();
                    }
                    if let Some(Ok((tep, tconn, _))) = tunnel_result.take() {
                        let (tep, tconn): (quinn::Endpoint, quinn::Connection) = (tep, tconn);
                        tconn.close(quinn::VarInt::from_u32(0), b"unused");
                        drop(tep);
                    }
                    return Ok((ep, conn, VIA_DIRECT));
                }
                Err(_) => {
                    let result = match tunnel_result.take() {
                        Some(r) => r,
                        None => tunnel.take().expect("tunnel task").await?,
                    };
                    let (ep, conn, _) = result?;
                    return Ok((ep, conn, "ssh tunnel (UDP blocked)"));
                }
            }
        }
        if let Some(t) = tunnel.as_ref().filter(|t| t.is_finished()) {
            let _ = t;
            let result = tunnel.take().expect("tunnel task").await?;
            if result.is_ok() {
                grace_until = Some(Instant::now() + Duration::from_millis(300));
            }
            tunnel_result = Some(result);
        }
        if let Some(deadline) = grace_until.filter(|d| Instant::now() >= *d) {
            let _ = deadline;
            direct.abort();
            let (ep, conn, _) = tunnel_result.take().expect("tunnel result")?;
            return Ok((ep, conn, "ssh tunnel (UDP blocked)"));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

const VIA_DIRECT: &str = "direct UDP";
/// Bytes to transfer before a session starts to open tunnels.
const TUNNELS_AFTER: u64 = 16 << 20;
/// Expected rest of a transfer over UDP, in seconds, that makes TCP
/// connections worth it, or SSH sessions.
const LONG: f64 = 6.0;
const LONG_FOR_SSH: f64 = 15.0;
/// One SSH session carries at most about 2 MB per round trip, the window of
/// OpenSSH. From this round-trip time on, a session starts twice as many.
const FAR: Duration = Duration::from_millis(50);
/// TCP connections a server accepts. Anyone can open one, but not get further
/// than the TLS handshake.
const MAX_TCP: usize = 64;
const ABANDONED: &str = "session abandoned before the handshake";
const REFUSED: &str = "authentication failed: the server does not know this token";

/// Handles one incoming session on the server side.
///
/// `root` confines paths for the daemon; SSH-started servers use paths as
/// given (they run with the SSH user's own permissions).
///
/// Returns `false` when the connection only was an extra lane of a session
/// handled by another call.
pub async fn serve_connection(
    conn: quinn::Connection,
    token: &[u8],
    root: Option<&Path>,
    read_only: bool,
    events: Events,
) -> Result<bool> {
    let Ok((mut cs, mut cr)) = conn.accept_bi().await else {
        bail!("{ABANDONED}");
    };
    let mut buf = Vec::new();
    match read_frame(&mut cr, &mut buf).await {
        Ok(Some(T_HELLO)) => {}
        Ok(Some(T_JOIN)) => {
            join_lane(conn, cs, &buf, token).await?;
            return Ok(false);
        }
        _ => bail!("{ABANDONED}"),
    }
    let mut hello = match Hello::decode(&buf) {
        Ok(h) => h,
        Err(e) => return refuse(&conn, &mut cs, e).await,
    };
    if !transport::constant_time_eq(&hello.token, token) {
        let e = err!("{REFUSED}").of(ErrorKind::Authentication);
        let e = e.hint("both sides need the same token, with --token or in DSYNC_TOKEN");
        return refuse(&conn, &mut cs, e).await;
    }
    if hello.server_role == Role::Probe {
        let id: SessionId = transport::random_bytes::<16>()?;
        let lanes = Lanes::new(conn.clone());
        let _registration = lanes::register(id, &lanes);
        let mut ok = Frame::new(T_HELLO_OK);
        ok.var(VERSION).raw(&id).var(FEATURES);
        wire::write(&mut cs, ok.finish()).await?;
        crate::probe::serve(lanes, cr).await;
        return Ok(true);
    }
    let writes = match hello.server_role {
        Role::Sender | Role::Probe | Role::List => false,
        Role::Receiver | Role::Remove | Role::Clean => true,
        Role::Watch => hello.watch & W_WRITES != 0,
    };
    if read_only && writes {
        let e = err!("the server is read-only").of(ErrorKind::PermissionDenied);
        return refuse(&conn, &mut cs, e).await;
    }
    if let (true, Some(root), Some(dir)) = (writes, root, &hello.options.backup_dir) {
        match confine_backup(root, dir) {
            Ok(dir) => hello.options.backup_dir = Some(dir),
            Err(e) => return refuse(&conn, &mut cs, e).await,
        }
    }
    let path = match root {
        None => hello.path.clone(),
        Some(root) => match confine(root, &hello.path) {
            Ok(p) => p,
            Err(e) => return refuse(&conn, &mut cs, e).await,
        },
    };
    if hello.server_role == Role::Sender && !Path::new(&path).exists() {
        let e = err!("there is no file or directory {}", hello.path);
        return refuse(&conn, &mut cs, e.of(ErrorKind::NotFound)).await;
    }
    let files = match hello.server_role {
        Role::List | Role::Remove | Role::Clean => {
            match crate::files::directory(&path, &hello.path) {
                Ok(root) => Some((root, hello.path.clone())),
                Err(e) => return refuse(&conn, &mut cs, e).await,
            }
        }
        _ => None,
    };
    if hello.server_role == Role::Watch {
        let usable = match writes {
            true => removal::Removal::new(Path::new(&path), &hello.options).map(drop),
            false => Ok(()),
        };
        let usable = usable.and_then(|()| prepare_to_watch(&hello, Path::new(&path)));
        if let Err(e) = usable {
            return refuse(&conn, &mut cs, e).await;
        }
    }
    // Joinable by extra connections from here on.
    let id: SessionId = transport::random_bytes::<16>()?;
    let lanes = Lanes::new(conn.clone());
    let _registration = lanes::register(id, &lanes);
    let mut ok = Frame::new(T_HELLO_OK);
    ok.var(VERSION).raw(&id).var(FEATURES);
    if hello.server_role == Role::Watch {
        ok.var(if cfg!(windows) { W_NO_LINKS } else { 0 });
    }
    wire::write(&mut cs, ok.finish()).await?;
    let mut options = hello.options;
    options.jobs = options.jobs.clamp(1, 64);
    let features = hello.features;
    if let Some(root) = files {
        let role = hello.server_role;
        crate::files::serve(&conn, (cs, cr), role, root, options, features, &events).await?;
        return Ok(true);
    }
    if hello.server_role == Role::Watch {
        let watch = hello.watch;
        crate::watch::serve(conn, lanes, cs, path, options, features, watch, events).await?;
        return Ok(true);
    }
    let opts = Arc::new(options);
    let stats = Arc::new(Stats::new(&opts));
    let result = match hello.server_role {
        Role::Sender => {
            let source = Source::Path(path);
            run_sender(lanes.clone(), cs, cr, source, opts, features, stats, events)
                .await
                .map(drop)
        }
        _ => run_receiver(
            lanes.clone(),
            cs,
            cr,
            path,
            opts,
            features,
            stats,
            events,
            true,
            None,
        )
        .await
        .map(drop),
    };
    if let Err(e) = &result {
        lanes.fail(e, features & F_FILTERS != 0);
    }
    result.map(|()| true)
}

/// Checks that there is a directory at `path`, or may be one.
fn prepare_to_watch(hello: &Hello, path: &Path) -> Result<()> {
    let has = |flag| hello.watch & flag != 0;
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_dir() => Ok(()),
        Ok(_) => bail!("not a directory: {}", hello.path),
        Err(_) if has(W_WRITES) && has(W_EXISTS) => {
            if !hello.options.dry_run {
                std::fs::create_dir_all(path)
                    .with_ctx(|| format!("cannot create {}", hello.path))?;
            }
            Ok(())
        }
        Err(e) => bail!("cannot read {}: {e}", hello.path),
    }
}

/// What went wrong on the other side.
pub(crate) fn at(remote: &Location, e: Error) -> Error {
    match remote {
        Location::Local(_) => e,
        remote => e.context(remote.host()),
    }
}

fn too_old(remote: &Location, version: &str) -> Error {
    let e = err!(
        "{}: the dsync there is too old for this; it needs {version} or later",
        remote.host()
    );
    e.of(ErrorKind::Incompatible)
        .hint("install the current version there: https://dsync.stegailo.com")
}

/// Reads an `ERROR` frame.
pub(crate) fn error_from(payload: &[u8]) -> Error {
    let mut d = Dec::new(payload);
    let mut read = || -> Result<Error> {
        let msg = d.str()?.to_string();
        // Version 0.3 only sends the message.
        match d.is_empty() {
            true => Ok(Error::new(msg)),
            false => Ok(Error::from_text(d.str()?)),
        }
    };
    read().unwrap_or_else(|e| e)
}

/// Adds a connection to a running session (`T_JOIN`) and keeps it until it
/// closes.
async fn join_lane(
    conn: quinn::Connection,
    mut cs: quinn::SendStream,
    payload: &[u8],
    token: &[u8],
) -> Result<()> {
    let parse = || -> Result<(Vec<u8>, SessionId)> {
        let mut d = Dec::new(payload);
        if d.raw(4)? != MAGIC || d.var()? != VERSION {
            bail!("bad join");
        }
        let presented = d.bytes()?.to_vec();
        Ok((presented, d.raw(16)?.try_into()?))
    };
    let lanes = match parse() {
        Ok((presented, id)) if transport::constant_time_eq(&presented, token) => lanes::lookup(&id),
        _ => None,
    };
    let Some(lanes) = lanes else {
        wire::write(&mut cs, error_frame(&err!("unknown session")).finish()).await?;
        let _ = cs.finish();
        let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
        return Ok(());
    };
    let mut ok = Frame::new(T_HELLO_OK);
    ok.var(VERSION);
    wire::write(&mut cs, ok.finish()).await?;
    lanes.add(conn.clone());
    conn.closed().await;
    Ok(())
}

async fn refuse(conn: &quinn::Connection, cs: &mut quinn::SendStream, e: Error) -> Result<bool> {
    wire::write(cs, error_frame(&e).finish()).await?;
    let _ = cs.finish();
    let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
    Err(e)
}

/// Maps a client-supplied daemon path under `root`, keeping a trailing `/`.
fn confine(root: &Path, path: &str) -> Result<String> {
    let trimmed = path.trim_matches('/');
    let joined = if trimmed.is_empty() {
        root.to_path_buf()
    } else {
        join_safe(root, trimmed)?
    };
    let mut s = joined
        .to_str()
        .ok_or_else(|| err!("path is not valid UTF-8"))?
        .to_string();
    if path.ends_with('/') || trimmed.is_empty() {
        s.push(std::path::MAIN_SEPARATOR);
    }
    Ok(s)
}

/// The same for a backup directory. One that is not below the destination has to be
/// below `root`, too.
fn confine_backup(root: &Path, dir: &str) -> Result<String> {
    if removal::is_inside(dir) {
        // Not all that systems understand in a path is allowed.
        return join_safe(root, dir).map(|_| dir.to_string());
    }
    if !dir.starts_with('/') {
        let e = err!("the server does not allow the backup directory {dir}");
        let hint = "give a name like .old, or a path from its root on, like /old";
        return Err(e.of(ErrorKind::PermissionDenied).hint(hint));
    }
    let root = std::path::absolute(root)?;
    confine(&root, dir)
}

struct Bootstrap {
    child: Ssh,
    attach_port: Option<u16>,
    tcp_addr: Option<SocketAddr>,
    stdout: Option<BufReader<std::process::ChildStdout>>,
    addr: SocketAddr,
    fingerprint: Fingerprint,
    token: Vec<u8>,
}

/// Why there is no server. `ssh` has printed what it knows.
fn not_started(cfg: &Config, target: &str, code: Option<i32>) -> Error {
    let (ssh, dsync) = (cfg.ssh.join(" "), &cfg.remote_dsync);
    match code {
        // Of ssh itself. All others come from the other computer.
        Some(255) => err!("cannot connect to {target} over SSH")
            .of(ErrorKind::Connection)
            .hint(format!("this has to work first: {ssh} {target}")),
        Some(126 | 127 | 1 | 9009) => err!("cannot start `{dsync}` on {target}")
            .of(ErrorKind::NotInstalled)
            .hint(
                "dsync has to be installed there, too: https://dsync.stegailo.com. If it is not in \
                 the PATH, tell where it is with --remote-dsync",
            ),
        code => {
            let code = code.map_or("unknown".into(), |c| c.to_string());
            err!("`{dsync}` on {target} ended before it was ready, with exit status {code}")
                .of(ErrorKind::NotInstalled)
        }
    }
}

fn ssh_bootstrap(cfg: &Config, target: &str) -> Result<Bootstrap> {
    let (program, base_args) = cfg
        .ssh
        .split_first()
        .ok_or_else(|| err!("empty --ssh command"))?;
    // Like rsync's --rsync-path, the program is interpreted by the remote
    // shell, so wrappers such as `nice dsync` work.
    let mut remote_cmd = format!("{} --server", cfg.remote_dsync);
    if let Some((a, b)) = cfg.ports {
        remote_cmd.push_str(&format!(" --port {a}-{b}"));
    }
    if cfg.congestion == Congestion::Bbr {
        remote_cmd.push_str(" --cc bbr");
    }
    let mut child = Command::new(program)
        .args(base_args)
        .arg(target)
        .arg(&remote_cmd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|e| {
            let e = Error::from(e).context(format!("cannot start {program}"));
            e.hint("an SSH client is needed for HOST:PATH, see --ssh")
        })?;
    let stdout = child.stdout.take().expect("piped stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => {
                    let _ = tx.send(None);
                    return;
                }
                Ok(_) if line.starts_with(READY) => {
                    let _ = tx.send(Some((line.trim().to_string(), reader)));
                    return;
                }
                Ok(_) => {}
            }
        }
    });
    let started = Instant::now();
    let (line, reader) = loop {
        use std::sync::mpsc::RecvTimeoutError::Timeout;
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(Some(v)) => break v,
            Err(Timeout) if tasks::check().is_ok() && started.elapsed() < BOOTSTRAP_TIMEOUT => {}
            _ => {
                let _ = child.kill();
                let status = child.wait().ok();
                return Err(not_started(cfg, target, status.and_then(|s| s.code())));
            }
        }
    };
    let child = Ssh(Some(child));
    // DSYNC-READY 1 <port> <fingerprint> <token> <server-ip|->
    //     [<attach-port> [<TCP port|0> <protocol version>]]
    let parts: Vec<&str> = line.split_whitespace().collect();
    if parts.len() < 5 || parts[1] != "1" {
        bail!("unexpected bootstrap line from remote: {line}");
    }
    // Version 0.1 did not tell.
    let version = parts.get(8).and_then(|v| v.parse().ok()).unwrap_or(1);
    if version != VERSION {
        return Err(version_mismatch(version));
    }
    let port: u16 = parts[2].parse()?;
    let fingerprint = transport::parse_fingerprint(parts[3])?;
    let token = wire::unhex(parts[4])?;
    let host = ssh_hostname(cfg, target).unwrap_or_else(|| {
        let h = target.rsplit_once('@').map(|(_, h)| h).unwrap_or(target);
        h.to_string()
    });
    let addr = match resolve(&host, port) {
        Ok(a) => a,
        Err(e) => match parts.get(5).and_then(|ip| ip.parse().ok()) {
            Some(ip) => SocketAddr::new(ip, port),
            None => return Err(e),
        },
    };
    Ok(Bootstrap {
        child,
        attach_port: parts.get(6).and_then(|p| p.parse().ok()),
        tcp_addr: parts
            .get(7)
            .and_then(|p| p.parse().ok())
            .filter(|port| *port != 0)
            .map(|port| SocketAddr::new(addr.ip(), port)),
        stdout: Some(reader),
        addr,
        fingerprint,
        token,
    })
}

/// `dsync --attach PORT`: joins an existing `dsync --server` as one more
/// tunnel pipe by relaying stdin/stdout to its loopback listener. The client
/// sends the token first.
pub fn run_attach(port: u16) -> Result<()> {
    // The server may already be gone when a short session ends first.
    let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
        return Ok(());
    };
    stream.set_nodelay(true)?;
    let mut upstream = stream.try_clone()?;
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut upstream);
        let _ = upstream.shutdown(std::net::Shutdown::Write);
    });
    // Not io::copy: stdout is line-buffered and must be flushed after every
    // read, or the tail of a datagram would wait for the next one.
    let mut out = std::io::stdout().lock();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        match std::io::Read::read(&mut stream, &mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if out.write_all(&buf[..n]).and_then(|()| out.flush()).is_err() {
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Asks ssh which host name it really connects to (honours ~/.ssh/config).
fn ssh_hostname(cfg: &Config, target: &str) -> Option<String> {
    let (program, base_args) = cfg.ssh.split_first()?;
    let out = Command::new(program)
        .args(base_args)
        .arg("-G")
        .arg(target)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .find_map(|l| l.strip_prefix("hostname ").map(|h| h.trim().to_string()))
}

/// Lets SSH processes exit on their own (stdin closed), killing stragglers.
fn finish_children(mut children: Vec<Child>) {
    for child in &mut children {
        drop(child.stdin.take());
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        children.retain_mut(|c| !matches!(c.try_wait(), Ok(Some(_))));
        if children.is_empty() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    for mut child in children {
        let _ = child.kill();
        let _ = child.wait();
    }
}

fn resolve(host: &str, port: u16) -> Result<SocketAddr> {
    (host, port)
        .to_socket_addrs()
        .map_err(|e| {
            let e = Error::from(e).context(format!("cannot find the host {host}"));
            e.of(ErrorKind::Connection)
        })?
        .min_by_key(|a| a.is_ipv6())
        .ok_or_else(|| err!("no address for {host}").of(ErrorKind::Connection))
}

/// Entry point of `dsync --server`, started over SSH: prints one bootstrap
/// line, serves exactly one authenticated session, then exits.
pub fn run_ssh_server(ports: Option<(u16, u16)>, cc: Congestion) -> Result<()> {
    let rt = runtime()?;
    rt.block_on(async move {
        let identity = Identity::generate()?;
        let token = transport::random_bytes::<32>()?;
        let server = transport::server_config(&identity, cc, false)?;
        let (endpoint, tcp) = match ports {
            Some(range) => transport::bind_server(range, server)?,
            // Prefer the well-known range so a single firewall rule suffices.
            None => transport::bind_server((DEFAULT_PORT, DEFAULT_PORT + 15), server.clone())
                .or_else(|_| transport::bind_server((0, 0), server))?,
        };
        let port = endpoint.local_addr()?.port();
        let server_ip = std::env::var("SSH_CONNECTION")
            .ok()
            .and_then(|v| v.split_whitespace().nth(2).map(str::to_string))
            .unwrap_or_else(|| "-".into());
        // Extra SSH sessions join the tunnel through this loopback listener.
        let attach = std::net::TcpListener::bind(("127.0.0.1", 0))?;
        let attach_port = attach.local_addr()?.port();
        let tcp_port = if tcp.is_some() { port } else { 0 };
        {
            let mut out = std::io::stdout().lock();
            writeln!(
                out,
                "{READY} 1 {port} {} {} {server_ip} {attach_port} {tcp_port} {VERSION}",
                hex(&identity.fingerprint()),
                hex(&token)
            )?;
            out.flush()?;
        }
        // Several connections may arrive (direct and tunnelled); the first
        // one that completes a session decides the exit status.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Result<()>>();
        let token = Arc::new(token);
        let active = Arc::new(AtomicUsize::new(0));
        spawn_acceptor(endpoint.clone(), token.clone(), tx.clone(), active.clone());
        let tunnel_config = transport::server_config(&identity, cc, true)?;
        let handle = tokio::runtime::Handle::current();
        let start_tunnel = {
            let (token, tx, active) = (token.clone(), tx.clone(), active.clone());
            move |pipe: std::io::Result<Arc<PipeSocket>>| {
                let _guard = handle.enter();
                let started = pipe
                    .map_err(crate::error::Error::from)
                    .and_then(|pipe| transport::pipe_endpoint(pipe, Some(tunnel_config.clone())));
                match started {
                    Ok(ep) => {
                        spawn_acceptor(ep, token.clone(), tx.clone(), active.clone());
                        true
                    }
                    Err(e) => {
                        eprintln!("dsync: cannot start tunnel: {e}");
                        false
                    }
                }
            }
        };
        if let Some(listener) = tcp {
            let start_tunnel = start_tunnel.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming().take(MAX_TCP) {
                    let Ok(stream) = stream else { continue };
                    start_tunnel(relay::tcp_pipe(stream, PIPE_SERVER, PIPE_CLIENT));
                }
            });
        }
        // Extra connections of a tunnelled session come through more SSH
        // sessions running `dsync --attach`, which connect here.
        {
            let start_tunnel = start_tunnel.clone();
            let token = token.clone();
            std::thread::spawn(move || {
                for stream in attach.incoming() {
                    let Ok(mut stream) = stream else { continue };
                    let mut presented = [0u8; 32];
                    if std::io::Read::read_exact(&mut stream, &mut presented).is_err()
                        || !transport::constant_time_eq(&presented, &token[..])
                    {
                        continue;
                    }
                    start_tunnel(relay::tcp_pipe(stream, PIPE_SERVER, PIPE_CLIENT));
                }
            });
        }
        // The client asks for the SSH tunnel with a `RELAY` line, or keeps
        // stdin open until it is done; exit when the SSH session goes away.
        let client_gone = Arc::new(tokio::sync::Notify::new());
        let gone = client_gone.clone();
        let tx = tx.clone();
        std::thread::spawn(move || {
            let mut stdin = BufReader::new(std::io::stdin());
            let mut line = String::new();
            if matches!(stdin.read_line(&mut line), Ok(n) if n > 0) && line.trim() == "RELAY" {
                let pipe = PipeSocket::new(stdin, std::io::stdout(), PIPE_SERVER, PIPE_CLIENT);
                if !start_tunnel(pipe) {
                    std::process::exit(1);
                }
            } else {
                let mut sink = Vec::new();
                let _ = std::io::Read::read_to_end(&mut stdin, &mut sink);
                // Not exit(): temporary files are deleted on the way out.
                gone.notify_one();
                let _ = tx.send(Ok(()));
            }
        });
        let started = Instant::now();
        loop {
            match tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
                Ok(Some(result)) => {
                    let end = first(endpoint.wait_idle(), client_gone.notified());
                    let _ = tokio::time::timeout(CLOSE_GRACE, end).await;
                    return result;
                }
                Ok(None) => bail!("endpoint closed"),
                Err(_) => {
                    if active.load(Ordering::Relaxed) == 0
                        && started.elapsed() > Duration::from_secs(60)
                    {
                        bail!("no client connected within 60s");
                    }
                }
            }
        }
    })
}

fn spawn_acceptor(
    endpoint: quinn::Endpoint,
    token: Arc<[u8; 32]>,
    tx: tokio::sync::mpsc::UnboundedSender<Result<()>>,
    active: Arc<AtomicUsize>,
) {
    tasks::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            let tx = tx.clone();
            let token = token.clone();
            let active = active.clone();
            tasks::spawn(async move {
                let Ok(conn) = incoming.await else { return };
                active.fetch_add(1, Ordering::Relaxed);
                let session = serve_connection(conn, &token[..], None, false, Events::default());
                let result = tasks::run(&Cancel::new(), session).await;
                active.fetch_sub(1, Ordering::Relaxed);
                match result {
                    // Extra lanes and stray or unauthenticated connections
                    // don't end the server.
                    Ok(false) => {}
                    Err(e) if e.message() == ABANDONED || e.message() == REFUSED => {}
                    result => {
                        let _ = tx.send(result.map(drop));
                    }
                }
            });
        }
    });
}

/// Configuration of the daemon.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ServeConfig {
    /// Clients only see paths under this directory.
    pub root: PathBuf,
    pub listen: SocketAddr,
    /// Shared secret that clients must present.
    pub token: String,
    /// Refuse uploads and deletions.
    pub read_only: bool,
    /// Where the server keeps its certificate; created on first use.
    pub cert_dir: PathBuf,
    pub congestion: Congestion,
    /// Receives the listening address, failed sessions and changed paths.
    pub events: Events,
}

impl ServeConfig {
    /// Serves `root` on UDP port 7444 of all IPv4 interfaces.
    pub fn new(root: impl Into<PathBuf>, token: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            listen: SocketAddr::from(([0, 0, 0, 0], DEFAULT_PORT)),
            token: token.into(),
            read_only: false,
            cert_dir: config_dir().join("server"),
            congestion: Congestion::Cubic,
            events: Events::default(),
        }
    }
}

pub fn serve(cfg: ServeConfig) -> Result<()> {
    block_on(&runtime()?, || serve_async(cfg))?
}

pub async fn serve_async(cfg: ServeConfig) -> Result<()> {
    tasks::run(&Cancel::new(), accept_all(cfg)).await
}

async fn accept_all(cfg: ServeConfig) -> Result<()> {
    if cfg.token.is_empty() {
        misuse!("a token is required, with --token or in DSYNC_TOKEN");
    }
    std::fs::create_dir_all(&cfg.root)?;
    let identity = Identity::load_or_create(&cfg.cert_dir)?;
    let endpoint = transport::endpoint(
        cfg.listen,
        Some(transport::server_config(&identity, cfg.congestion, false)?),
    )?;
    cfg.events.info(format!(
        "serving {} on {}, fingerprint {}",
        cfg.root.display(),
        endpoint.local_addr()?,
        hex(&identity.fingerprint())
    ));
    let cfg = Arc::new(cfg);
    while let Some(incoming) = endpoint.accept().await {
        let cfg = cfg.clone();
        tasks::spawn(async move {
            let remote = incoming.remote_address();
            let conn = match incoming.await {
                Ok(c) => c,
                Err(e) => {
                    cfg.events
                        .warn(format!("handshake with {remote} failed: {e}"));
                    return;
                }
            };
            let session = serve_connection(
                conn,
                cfg.token.as_bytes(),
                Some(&cfg.root),
                cfg.read_only,
                cfg.events.clone(),
            );
            if let Err(e) = tasks::run(&Cancel::new(), session).await {
                cfg.events.warn(format!("session with {remote}: {e}"));
            }
        });
    }
    Ok(())
}

pub fn config_dir() -> PathBuf {
    if cfg!(windows) {
        if let Some(appdata) = std::env::var_os("APPDATA") {
            return PathBuf::from(appdata).join("dsync");
        }
    }
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME") {
        return PathBuf::from(xdg).join("dsync");
    }
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|h| PathBuf::from(h).join(".config").join("dsync"))
        .unwrap_or_else(|| PathBuf::from(".dsync"))
}

/// For what can be found out again.
pub fn cache_dir() -> PathBuf {
    let var = |name: &str| std::env::var_os(name).filter(|v| !v.is_empty());
    if let Some(dir) = var("DSYNC_CACHE_DIR") {
        return PathBuf::from(dir);
    }
    if cfg!(windows) {
        if let Some(dir) = var("LOCALAPPDATA") {
            return PathBuf::from(dir).join("dsync").join("cache");
        }
    }
    match (var("XDG_CACHE_HOME"), var("HOME")) {
        (Some(dir), _) => PathBuf::from(dir).join("dsync"),
        (_, Some(home)) => PathBuf::from(home).join(".cache").join("dsync"),
        _ => config_dir().join("cache"),
    }
}

fn known_host(key: &str) -> Option<Fingerprint> {
    let data = std::fs::read_to_string(config_dir().join("known_hosts")).ok()?;
    data.lines().find_map(|line| {
        let (k, fp) = line.split_once(' ')?;
        (k == key).then(|| transport::parse_fingerprint(fp).ok())?
    })
}

fn remember_host(key: &str, fp: &Fingerprint) {
    let dir = config_dir();
    let _ = std::fs::create_dir_all(&dir);
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("known_hosts"))
    {
        let _ = writeln!(f, "{key} {}", hex(fp));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_locations() {
        assert_eq!(
            Location::parse_inner("user@host:/data/x").unwrap(),
            Location::Ssh {
                target: "user@host".into(),
                path: "/data/x".into()
            }
        );
        assert_eq!(
            Location::parse_inner("C:\\data").unwrap(),
            Location::Local("C:\\data".into())
        );
        assert_eq!(
            Location::parse_inner("./a:b").unwrap(),
            Location::Local("./a:b".into())
        );
        assert_eq!(
            Location::parse_inner("dsync://[::1]:9000/sub/dir/").unwrap(),
            Location::Daemon {
                host: "::1".into(),
                port: 9000,
                path: "sub/dir/".into()
            }
        );
        assert_eq!(
            Location::parse_inner("dsync://example.org/x").unwrap(),
            Location::Daemon {
                host: "example.org".into(),
                port: DEFAULT_PORT,
                path: "x".into()
            }
        );
    }

    /// Changes between UDP and TCP in the middle of a transfer.
    #[test]
    fn segments_move_to_other_connections() {
        let dir = std::env::temp_dir().join(format!("dsync-move-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("src")).unwrap();
        let data: Vec<u8> = (0..60u32 << 20)
            .flat_map(|i| i.wrapping_mul(0x9e37_79b1).to_le_bytes())
            .collect();
        std::fs::write(dir.join("src/big"), &data).unwrap();
        let arg = |name: &str| format!("{}/{name}", dir.display());
        let cc = Congestion::Cubic;
        let (sent, received) = runtime().unwrap().block_on(async {
            let id = Identity::generate().unwrap();
            let fp = Some(id.fingerprint());
            let token = [7; 32];
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let accept = |ep| spawn_acceptor(ep, token.into(), tx.clone(), Arc::default());
            let any = "127.0.0.1:0";
            let config = transport::server_config(&id, cc, false).unwrap();
            let server = transport::endpoint(any.parse().unwrap(), Some(config)).unwrap();
            accept(server.clone());
            let listener = std::net::TcpListener::bind(any).unwrap();
            let tcp = LaneRoute::Tcp(listener.local_addr().unwrap());

            let udp = server.local_addr().unwrap();
            let (_ep, conn, _) = transport::connect(udp, fp, cc, CONNECT_TIMEOUT)
                .await
                .unwrap();
            let (mut cs, mut cr) = conn.open_bi().await.unwrap();
            let cfg = Config::default();
            let options = Options {
                compress_level: 0,
                ..Options::default()
            };
            let hello = Hello {
                token: token.to_vec(),
                server_role: Role::Receiver,
                path: arg("dst"),
                options: options.clone(),
                features: 0,
                watch: 0,
            };
            wire::write(&mut cs, hello.encode().finish()).await.unwrap();
            let mut buf = Vec::new();
            read_frame(&mut cr, &mut buf).await.unwrap();
            let session: SessionId = buf[1..17].try_into().unwrap();

            let lanes = Lanes::new(conn);
            let extra = ExtraLanes::default();
            let (_tx, session) = tokio::sync::watch::channel(Some(session));
            let accepted = tasks::spawn_blocking(move || listener.accept().unwrap().0);
            let open = open_lane(&tcp, fp, &cfg, &token, session, &extra);
            let serve = async {
                let pipe = relay::tcp_pipe(accepted.await.unwrap(), PIPE_SERVER, PIPE_CLIENT);
                let config = transport::server_config(&id, cc, true).unwrap();
                accept(transport::pipe_endpoint(pipe.unwrap(), Some(config)).unwrap());
                std::future::pending().await
            };
            let lane = lanes::first(open, serve).await.unwrap();
            lanes.add(lane);

            let stats = Arc::new(Stats::default());
            let send = tasks::spawn(run_sender(
                lanes.clone(),
                cs,
                cr,
                Source::Path(arg("src/")),
                options.into(),
                0,
                stats.clone(),
                Events::default(),
            ));
            for (after, tunnels) in [(20 << 20, true), (120 << 20, false)] {
                while stats.literal_bytes.load(Ordering::Relaxed) < after {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                lanes.change_to(tunnels).await;
            }
            let received = send.await.unwrap().unwrap().receiver;
            rx.recv().await.unwrap().unwrap();
            assert!(lanes.sent(true) > 0);
            (stats.totals(), received)
        });
        assert_eq!((received.files_transferred, received.errors), (1, 0));
        assert_eq!(received.literal_bytes, data.len() as u64);
        assert_eq!(sent.files_transferred, 1);
        assert!(std::fs::read(dir.join("dst/big")).unwrap() == data);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn daemon_paths_are_confined() {
        let root = Path::new("/srv/data");
        assert!(confine(root, "../etc").is_err());
        assert!(confine(root, "a/../../b").is_err());
        assert!(
            confine(root, "/")
                .unwrap()
                .ends_with(std::path::MAIN_SEPARATOR)
        );
        assert!(
            confine(root, "sub/dir/")
                .unwrap()
                .ends_with(std::path::MAIN_SEPARATOR)
        );
    }
}
