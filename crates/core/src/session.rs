//! Session setup: locations, SSH bootstrap, the daemon, and the glue that
//! runs the local half of a transfer.

use crate::error::{Context, Result};
use crate::event::Events;
use crate::lanes::{self, Lanes, SessionId};
use crate::proto::*;
use crate::receiver::run_receiver;
use crate::relay::{PIPE_CLIENT, PIPE_SERVER, PipeSocket};
use crate::scan::join_safe;
use crate::sender::run_sender;
use crate::stats::{Stats, report_progress};
use crate::transport::{self, Congestion, Fingerprint, Identity};
use crate::wire::{self, Dec, Frame, hex, read_frame};
use crate::{bail, err};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Default UDP port of the daemon, and the first one tried by servers
/// started over SSH.
pub const DEFAULT_PORT: u16 = 7444;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const CLOSE_GRACE: Duration = Duration::from_millis(300);
const READY: &str = "DSYNC-READY";

/// One end of a transfer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    /// A path on this machine.
    Local(String),
    /// `[user@]host:path`, reached by starting `dsync --server` over SSH.
    Ssh { target: String, path: String },
    /// `dsync://host[:port]/path`, served by `dsync serve`.
    Daemon {
        host: String,
        port: u16,
        path: String,
    },
}

impl Location {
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

fn split_host_port(s: &str) -> Result<(String, Option<u16>)> {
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
    /// UDP port range for the remote side to listen on.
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
    pub transport: TransportMode,
    /// Connections per session (separate UDP flows or SSH sessions).
    pub connections: usize,
}

/// How to reach an SSH remote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportMode {
    /// Direct QUIC over UDP, falling back to the SSH tunnel when UDP is blocked.
    Auto,
    /// Direct QUIC over UDP only.
    Direct,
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
            transport: TransportMode::Auto,
            connections: 4,
        }
    }
}

impl Config {
    pub(crate) fn set_inner(&mut self, name: &str, value: &str) -> Result<()> {
        let flag = || match value {
            "true" | "1" | "yes" | "on" => Ok(true),
            "false" | "0" | "no" | "off" => Ok(false),
            _ => Err(err!("expected true or false, got {value:?}")),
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
                    let level: i32 = value.parse()?;
                    if !zstd::compression_level_range().contains(&level) {
                        bail!("level out of range");
                    }
                    o.compress_level = level;
                }
                "jobs" => o.jobs = value.parse::<usize>()?.clamp(1, 64),
                "exclude" => o.excludes.push(value.to_string()),
                "ssh" => self.ssh = split_command(value),
                "remote-dsync" => self.remote_dsync = value.to_string(),
                "port" => self.ports = Some(parse_ports(value)?),
                "connections" => self.connections = value.parse::<usize>()?.clamp(1, 16),
                "transport" => {
                    self.transport = match value {
                        "auto" => TransportMode::Auto,
                        "direct" => TransportMode::Direct,
                        "ssh" => TransportMode::Ssh,
                        _ => bail!("expected auto, direct or ssh, got {value:?}"),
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
        apply().with_ctx(|| format!("option {name}"))
    }
}

fn parse_ports(s: &str) -> Result<(u16, u16)> {
    let (a, b) = s.split_once('-').unwrap_or((s, s));
    let (a, b): (u16, u16) = (a.parse()?, b.parse()?);
    if a > b {
        bail!("invalid port range {s}");
    }
    Ok((a, b))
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
                "{{\"files\":{},\"dirs\":{},\"bytes\":{},\"files_transferred\":{},",
                "\"files_unchanged\":{},\"files_deleted\":{},\"literal_bytes\":{},",
                "\"matched_bytes\":{},\"payload_bytes\":{},\"errors\":{},",
                "\"udp_tx\":{},\"udp_rx\":{},\"rtt_ms\":{:.1},\"lost_packets\":{},\"connections\":{},",
                "\"elapsed_s\":{:.3},\"direction\":\"{}\"}}"
            ),
            t.files,
            t.dirs,
            t.bytes,
            t.files_transferred,
            t.files_unchanged,
            t.files_deleted,
            t.literal_bytes,
            t.matched_bytes,
            t.payload_bytes,
            self.errors(),
            self.udp_tx,
            self.udp_rx,
            self.rtt.as_secs_f64() * 1000.0,
            self.lost_packets,
            self.connections,
            self.elapsed.as_secs_f64(),
            if self.push { "push" } else { "pull" },
        )
    }
}

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime> {
    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(2, 4);
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .max_blocking_threads(64)
        .thread_stack_size(512 * 1024)
        .enable_all()
        .build()?)
}

pub fn sync(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    runtime()?.block_on(sync_async(src, dst, cfg))
}

pub async fn sync_async(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    let src = Location::parse_inner(src)?;
    let dst = Location::parse_inner(dst)?;
    let started = Instant::now();
    let (remote, server_role, local_path) = match (&src, &dst) {
        (Location::Local(_), Location::Local(_)) => (None, Role::Sender, dst.clone()),
        (r, Location::Local(_)) => (Some(r.clone()), Role::Sender, dst.clone()),
        (Location::Local(_), r) => (Some(r.clone()), Role::Receiver, src.clone()),
        _ => bail!("either the source or the destination must be local"),
    };
    let Location::Local(local_path) = local_path else {
        unreachable!()
    };
    let opts = Arc::new(cfg.options.clone());

    let mut child = None;
    let mut local_server = None;
    let mut routes = Vec::new();
    let (endpoint, conn, token, remote_path) = match remote {
        None => {
            let Location::Local(src_path) = &src else {
                unreachable!()
            };
            let identity = Identity::generate()?;
            let token = transport::random_bytes::<32>()?;
            let server = transport::server_config(&identity, cfg.congestion, false)?;
            let ep = transport::endpoint("127.0.0.1:0".parse()?, Some(server))?;
            let addr = ep.local_addr()?;
            let fp = identity.fingerprint();
            local_server = Some(tokio::spawn(async move {
                let incoming = ep.accept().await.ok_or_else(|| err!("endpoint closed"))?;
                let conn = incoming.await?;
                serve_connection(conn, &token, None, false, Events::default()).await
            }));
            let (ep, conn, _) =
                transport::connect(addr, Some(fp), cfg.congestion, CONNECT_TIMEOUT).await?;
            (ep, conn, token.to_vec(), src_path.clone())
        }
        Some(Location::Ssh { target, path }) => {
            let mut boot = {
                let (cfg, target) = (cfg.clone(), target.clone());
                tokio::task::spawn_blocking(move || ssh_bootstrap(&cfg, &target)).await??
            };
            let fp = Some(boot.fingerprint);
            let cc = cfg.congestion;
            let (ep, conn, direct) = if cfg.transport == TransportMode::Direct {
                let (ep, conn, _) = transport::connect(boot.addr, fp, cc, CONNECT_TIMEOUT).await?;
                (ep, conn, true)
            } else {
                // Start the tunnel right away; in auto mode race it against
                // a direct UDP connection and prefer the direct one.
                let mut stdin = boot.child.stdin.take().expect("piped stdin");
                stdin.write_all(b"RELAY\n")?;
                stdin.flush()?;
                let reader = boot.stdout.take().expect("bootstrap stdout");
                let pipe = PipeSocket::new(reader, stdin, PIPE_CLIENT, PIPE_SERVER)?;
                let pipe_ep = transport::pipe_endpoint(pipe, None)?;
                let tunnel = tokio::spawn(transport::connect_on(
                    pipe_ep,
                    PIPE_SERVER,
                    fp,
                    cc,
                    true,
                    CONNECT_TIMEOUT,
                ));
                let direct = (cfg.transport == TransportMode::Auto)
                    .then(|| tokio::spawn(transport::connect(boot.addr, fp, cc, PROBE_TIMEOUT)));
                let (ep, conn, via) = race_connections(tunnel, direct).await?;
                cfg.events.info(format!("connected via {via}"));
                (ep, conn, via == VIA_DIRECT)
            };
            let udp = LaneRoute::Udp {
                addr: boot.addr,
                fingerprint: fp,
            };
            let ssh = boot.attach_port.map(|port| LaneRoute::Ssh {
                target: target.clone(),
                port,
                fingerprint: fp,
            });
            let extra = cfg.connections.saturating_sub(1);
            routes = match (direct, ssh) {
                (true, ssh) => {
                    let mut routes = vec![udp; extra];
                    // For a long transfer, see `lanes`.
                    if let Some(ssh) = ssh.filter(|_| cfg.transport == TransportMode::Auto) {
                        routes.extend(vec![ssh; cfg.connections * SSH_LANES]);
                    }
                    routes
                }
                (false, Some(ssh)) => vec![ssh; cfg.connections * SSH_LANES - 1],
                (false, None) => Vec::new(),
            };
            child = Some(boot.child);
            (ep, conn, boot.token, path)
        }
        Some(Location::Daemon { host, port, path }) => {
            let addr = resolve(&host, port)?;
            let key = format!("{host}:{port}");
            let pinned = cfg.fingerprint.or_else(|| known_host(&key));
            let (ep, conn, seen) =
                transport::connect(addr, pinned, cfg.congestion, CONNECT_TIMEOUT).await?;
            if pinned.is_none() {
                if let Some(fp) = seen {
                    cfg.events.warn(format!(
                        "trusting new server {key} with fingerprint {}",
                        hex(&fp)
                    ));
                    remember_host(&key, &fp);
                }
            }
            routes = vec![
                LaneRoute::Udp {
                    addr,
                    fingerprint: pinned.or(seen),
                };
                cfg.connections.saturating_sub(1)
            ];
            let token = cfg
                .token
                .clone()
                .or_else(|| std::env::var("DSYNC_TOKEN").ok())
                .unwrap_or_default();
            (ep, conn, token.into_bytes(), path)
        }
        Some(Location::Local(_)) => unreachable!(),
    };

    // Extra connections start now, in parallel with the handshake, and join
    // the session as soon as its id is known.
    let lanes = Lanes::new(conn.clone());
    let extra = Arc::new(ExtraLanes::default());
    let stats = Arc::new(Stats::default());
    let (id_tx, id_rx) = tokio::sync::watch::channel(None);
    let joiner = (!routes.is_empty()).then(|| {
        tokio::spawn(open_lanes(
            routes,
            cfg.clone(),
            token.clone(),
            id_rx,
            lanes.clone(),
            extra.clone(),
            stats.clone(),
        ))
    });

    let (mut cs, mut cr) = conn.open_bi().await?;
    let hello = Hello {
        token: token.clone(),
        server_role,
        path: remote_path,
        options: cfg.options.clone(),
    };
    wire::write(&mut cs, hello.encode().finish()).await?;
    let mut buf = Vec::new();
    let session_id: SessionId = match read_frame(&mut cr, &mut buf).await? {
        Some(T_HELLO_OK) => {
            let mut d = Dec::new(&buf);
            d.var()?;
            d.raw(16)?.try_into()?
        }
        Some(T_ERROR) => bail!("server refused the session: {}", Dec::new(&buf).str()?),
        _ => bail!("unexpected handshake reply"),
    };

    let _ = id_tx.send(Some(session_id));

    let progress = cfg
        .progress
        .then(|| tokio::spawn(report_progress(stats.clone(), cfg.events.clone())));
    let result = match server_role {
        Role::Sender => run_receiver(
            lanes.clone(),
            cs,
            cr,
            local_path,
            opts,
            stats.clone(),
            cfg.events.clone(),
            false,
        )
        .await
        .map(|o| (stats.totals(), o.sender)),
        Role::Receiver => run_sender(
            lanes.clone(),
            cs,
            cr,
            local_path,
            opts,
            stats.clone(),
            cfg.events.clone(),
        )
        .await
        .map(|o| (o.receiver, stats.totals())),
    };
    if let Some(progress) = progress {
        progress.abort();
        // Nothing may be reported after the final result.
        let _ = progress.await;
    }
    if let Some(joiner) = joiner {
        joiner.abort();
    }
    let conns = lanes.connections();
    let net = NetStats::of(&conns);
    lanes.close_all(b"done");
    let mut endpoints = std::mem::take(&mut *extra.endpoints.lock().expect("lanes lock"));
    endpoints.push(endpoint);
    let idle = endpoints.iter().map(|e| e.wait_idle());
    // CONNECTION_CLOSE goes out at once; the draining period need not be
    // waited out in full.
    let _ = tokio::time::timeout(CLOSE_GRACE, join_all(idle)).await;
    if let Some(server) = local_server {
        if let Ok(Err(e)) = server.await {
            cfg.events.warn(format!("local peer: {e}"));
        }
    }
    let mut children = std::mem::take(&mut *extra.children.lock().expect("lanes lock"));
    children.extend(child);
    let _ = tokio::task::spawn_blocking(move || finish_children(children)).await;
    let (receiver, sender) = result?;
    Ok(Report {
        receiver,
        sender,
        elapsed: started.elapsed(),
        udp_tx: net.udp_tx,
        udp_rx: net.udp_rx,
        rtt: net.rtt,
        lost_packets: net.lost,
        connections: conns.len(),
        push: server_role == Role::Receiver,
    })
}

/// Waits for all futures (sequentially polled; they run concurrently).
async fn join_all<F: std::future::Future>(futures: impl Iterator<Item = F>) {
    for f in futures {
        f.await;
    }
}

struct NetStats {
    udp_tx: u64,
    udp_rx: u64,
    rtt: Duration,
    lost: u64,
}

impl NetStats {
    fn of(conns: &[quinn::Connection]) -> Self {
        let mut n = NetStats {
            udp_tx: 0,
            udp_rx: 0,
            rtt: conns.first().map(|c| c.rtt()).unwrap_or_default(),
            lost: 0,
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

/// How extra connections reach the server.
#[derive(Clone)]
enum LaneRoute {
    Udp {
        addr: SocketAddr,
        fingerprint: Option<Fingerprint>,
    },
    /// One more SSH session per connection, attached to the running server.
    Ssh {
        target: String,
        port: u16,
        fingerprint: Option<Fingerprint>,
    },
}

/// Endpoints and SSH processes of the extra connections, for cleanup.
#[derive(Default)]
struct ExtraLanes {
    endpoints: std::sync::Mutex<Vec<quinn::Endpoint>>,
    children: std::sync::Mutex<Vec<Child>>,
}

async fn open_lanes(
    routes: Vec<LaneRoute>,
    cfg: Config,
    token: Vec<u8>,
    id: tokio::sync::watch::Receiver<Option<SessionId>>,
    lanes: Arc<Lanes>,
    extra: Arc<ExtraLanes>,
    stats: Arc<Stats>,
) {
    let over_udp = !crate::relay::is_pipe(&lanes.connections()[0]);
    let cfg = Arc::new(cfg);
    let token = Arc::new(token);
    let mut tasks = tokio::task::JoinSet::new();
    for route in routes {
        let (cfg, token, lanes, extra, id, stats) = (
            cfg.clone(),
            token.clone(),
            lanes.clone(),
            extra.clone(),
            id.clone(),
            stats.clone(),
        );
        tasks.spawn(async move {
            // SSH sessions are costly to start: only for real data to move.
            if matches!(route, LaneRoute::Ssh { .. }) {
                while stats.bytes_planned.load(Ordering::Relaxed) < SSH_LANES_AFTER {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                if over_udp {
                    wait_until_long(&stats).await;
                }
            }
            match open_lane(&route, &cfg, &token, id, &extra).await {
                Ok(conn) => lanes.add(conn),
                Err(e) => {
                    cfg.events.info(format!("extra connection failed: {e}"));
                }
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

/// Returns once a transfer has run for a moment and has a good while to go.
async fn wait_until_long(stats: &Stats) {
    const TICK: Duration = Duration::from_millis(250);
    let done = || {
        stats.literal_bytes.load(Ordering::Relaxed) + stats.matched_bytes.load(Ordering::Relaxed)
    };
    let mut samples = std::collections::VecDeque::from([done()]);
    loop {
        tokio::time::sleep(TICK).await;
        let now = done();
        samples.push_back(now);
        // The speed of the last two seconds.
        if samples.len() > 8 {
            let speed = (now - samples.pop_front().expect("samples")) / 2;
            let left = stats
                .bytes_planned
                .load(Ordering::Relaxed)
                .saturating_sub(now);
            if speed > 0 && left / speed >= SSH_LANES_SECONDS {
                return;
            }
        }
    }
}

async fn open_lane(
    route: &LaneRoute,
    cfg: &Config,
    token: &[u8],
    mut id: tokio::sync::watch::Receiver<Option<SessionId>>,
    extra: &ExtraLanes,
) -> Result<quinn::Connection> {
    let conn = match route {
        LaneRoute::Udp { addr, fingerprint } => {
            let (ep, conn, _) =
                transport::connect(*addr, *fingerprint, cfg.congestion, CONNECT_TIMEOUT).await?;
            extra.endpoints.lock().expect("lanes lock").push(ep);
            conn
        }
        LaneRoute::Ssh {
            target,
            port,
            fingerprint,
        } => {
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
                .arg(format!(
                    "{} --attach {port} {}",
                    cfg.remote_dsync,
                    hex(token)
                ))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .spawn()
                .with_ctx(|| format!("cannot run {program}"))?;
            let stdin = child.stdin.take().expect("piped stdin");
            let stdout = child.stdout.take().expect("piped stdout");
            extra.children.lock().expect("lanes lock").push(child);
            let pipe = PipeSocket::new(stdout, stdin, PIPE_CLIENT, PIPE_SERVER)?;
            let ep = transport::pipe_endpoint(pipe, None)?;
            let (ep, conn, _) = transport::connect_on(
                ep,
                PIPE_SERVER,
                *fingerprint,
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
        .map_err(|_| err!("session ended"))?
        .expect("session id");
    let (mut cs, mut cr) = conn.open_bi().await?;
    let mut join = Frame::new(T_JOIN);
    join.raw(MAGIC).var(VERSION).bytes(token).raw(&id);
    wire::write(&mut cs, join.finish()).await?;
    let mut buf = Vec::new();
    match read_frame(&mut cr, &mut buf).await? {
        Some(T_HELLO_OK) => Ok(conn),
        Some(T_ERROR) => bail!("server refused the connection: {}", Dec::new(&buf).str()?),
        _ => bail!("unexpected reply to join"),
    }
}

type ConnectTask =
    tokio::task::JoinHandle<Result<(quinn::Endpoint, quinn::Connection, Option<Fingerprint>)>>;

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
/// Bytes to transfer before a tunnelled session starts extra SSH sessions.
const SSH_LANES_AFTER: u64 = 16 << 20;
/// Expected rest of a transfer over UDP that makes them worth starting there.
const SSH_LANES_SECONDS: u64 = 15;
/// SSH sessions for every configured connection. One carries at most about 2 MB
/// per round trip, the window of OpenSSH.
const SSH_LANES: usize = 2;
const ABANDONED: &str = "session abandoned before the handshake";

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
    let hello = match Hello::decode(&buf) {
        Ok(h) => h,
        Err(e) => return refuse(&conn, &mut cs, &e.to_string()).await,
    };
    if !transport::constant_time_eq(&hello.token, token) {
        return refuse(&conn, &mut cs, "authentication failed").await;
    }
    if read_only && hello.server_role == Role::Receiver {
        return refuse(&conn, &mut cs, "server is read-only").await;
    }
    let path = match root {
        None => hello.path.clone(),
        Some(root) => match confine(root, &hello.path) {
            Ok(p) => p,
            Err(e) => return refuse(&conn, &mut cs, &e.to_string()).await,
        },
    };
    if hello.server_role == Role::Sender && !Path::new(&path).exists() {
        let msg = format!("source does not exist: {}", hello.path);
        return refuse(&conn, &mut cs, &msg).await;
    }
    // Joinable by extra connections from here on.
    let id: SessionId = transport::random_bytes::<16>()?;
    let lanes = Lanes::new(conn);
    let _registration = lanes::register(id, &lanes);
    let mut ok = Frame::new(T_HELLO_OK);
    ok.var(VERSION).raw(&id);
    wire::write(&mut cs, ok.finish()).await?;
    let mut options = hello.options;
    options.jobs = options.jobs.clamp(1, 64);
    let opts = Arc::new(options);
    let stats = Arc::new(Stats::default());
    let result = match hello.server_role {
        Role::Sender => run_sender(lanes.clone(), cs, cr, path, opts, stats, events)
            .await
            .map(drop),
        Role::Receiver => run_receiver(lanes.clone(), cs, cr, path, opts, stats, events, true)
            .await
            .map(drop),
    };
    result.map(|()| true)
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
        wire::write(&mut cs, error_frame("unknown session").finish()).await?;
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

async fn refuse(conn: &quinn::Connection, cs: &mut quinn::SendStream, msg: &str) -> Result<bool> {
    wire::write(cs, error_frame(msg).finish()).await?;
    let _ = cs.finish();
    let _ = tokio::time::timeout(Duration::from_secs(5), conn.closed()).await;
    bail!("{msg}")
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

struct Bootstrap {
    child: Child,
    attach_port: Option<u16>,
    stdout: Option<BufReader<std::process::ChildStdout>>,
    addr: SocketAddr,
    fingerprint: Fingerprint,
    token: Vec<u8>,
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
        .with_ctx(|| format!("cannot start {program}"))?;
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
    let (line, reader) = match rx.recv_timeout(Duration::from_secs(120)) {
        Ok(Some(v)) => v,
        _ => {
            let _ = child.kill();
            let status = child.wait().ok();
            bail!(
                "could not start `{}` on {target} via ssh (exit status: {}); is dsync installed there? (see --remote-dsync)",
                cfg.remote_dsync,
                status
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| "unknown".into())
            );
        }
    };
    // DSYNC-READY <version> <port> <fingerprint> <token> <server-ip|-> [<attach-port>]
    let parts: Vec<&str> = line.split_whitespace().collect();
    if parts.len() < 5 || parts[1] != "1" {
        bail!("unexpected bootstrap line from remote: {line}");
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
        stdout: Some(reader),
        addr,
        fingerprint,
        token,
    })
}

/// `dsync --attach PORT TOKEN`: joins an existing `dsync --server` as one
/// more tunnel pipe by relaying stdin/stdout to its loopback listener.
pub fn run_attach(port: u16, token: &str) -> Result<()> {
    let token = wire::unhex(token)?;
    // The server may already be gone when a short session ends first.
    let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", port)) else {
        return Ok(());
    };
    stream.set_nodelay(true)?;
    stream.write_all(&token)?;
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
        .with_ctx(|| format!("cannot resolve {host}"))?
        .min_by_key(|a| a.is_ipv6())
        .ok_or_else(|| err!("no address for {host}"))
}

/// Entry point of `dsync --server`, started over SSH: prints one bootstrap
/// line, serves exactly one authenticated session, then exits.
pub fn run_ssh_server(ports: Option<(u16, u16)>, cc: Congestion) -> Result<()> {
    let rt = runtime()?;
    rt.block_on(async move {
        let identity = Identity::generate()?;
        let token = transport::random_bytes::<32>()?;
        let server = transport::server_config(&identity, cc, false)?;
        let endpoint = match ports {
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
        {
            let mut out = std::io::stdout().lock();
            writeln!(
                out,
                "{READY} 1 {port} {} {} {server_ip} {attach_port}",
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
            move |reader: Box<dyn std::io::Read + Send>, writer: Box<dyn Write + Send>| {
                let _guard = handle.enter();
                let started = PipeSocket::new(reader, writer, PIPE_SERVER, PIPE_CLIENT)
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
                    let _ = stream.set_nodelay(true);
                    if let Ok(reader) = stream.try_clone() {
                        start_tunnel(Box::new(reader), Box::new(stream));
                    }
                }
            });
        }
        // The client asks for the SSH tunnel with a `RELAY` line, or keeps
        // stdin open until it is done; exit when the SSH session goes away.
        std::thread::spawn(move || {
            let mut stdin = BufReader::new(std::io::stdin());
            let mut line = String::new();
            if matches!(stdin.read_line(&mut line), Ok(n) if n > 0) && line.trim() == "RELAY" {
                if !start_tunnel(Box::new(stdin), Box::new(std::io::stdout())) {
                    std::process::exit(1);
                }
            } else {
                let mut sink = Vec::new();
                let _ = std::io::Read::read_to_end(&mut stdin, &mut sink);
                std::process::exit(0);
            }
        });
        let started = Instant::now();
        loop {
            match tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
                Ok(Some(result)) => {
                    let _ = tokio::time::timeout(CLOSE_GRACE, endpoint.wait_idle()).await;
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
    tokio::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            let tx = tx.clone();
            let token = token.clone();
            let active = active.clone();
            tokio::spawn(async move {
                let Ok(conn) = incoming.await else { return };
                active.fetch_add(1, Ordering::Relaxed);
                let result =
                    serve_connection(conn, &token[..], None, false, Events::default()).await;
                active.fetch_sub(1, Ordering::Relaxed);
                match result {
                    // Extra lanes and stray or unauthenticated connections
                    // don't end the server.
                    Ok(false) => {}
                    Err(e)
                        if e.message() == ABANDONED || e.message() == "authentication failed" => {}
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
    /// Refuse uploads.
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
    runtime()?.block_on(serve_async(cfg))
}

pub async fn serve_async(cfg: ServeConfig) -> Result<()> {
    if cfg.token.is_empty() {
        bail!("a token is required");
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
        tokio::spawn(async move {
            let remote = incoming.remote_address();
            let conn = match incoming.await {
                Ok(c) => c,
                Err(e) => {
                    cfg.events
                        .warn(format!("handshake with {remote} failed: {e}"));
                    return;
                }
            };
            if let Err(e) = serve_connection(
                conn,
                cfg.token.as_bytes(),
                Some(&cfg.root),
                cfg.read_only,
                cfg.events.clone(),
            )
            .await
            {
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
