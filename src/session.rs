//! Session setup: locations, SSH bootstrap, the daemon, and the glue that
//! runs the local half of a transfer.

use crate::error::{Context, Result};
use crate::proto::*;
use crate::receiver::run_receiver;
use crate::scan::join_safe;
use crate::sender::run_sender;
use crate::stats::{Progress, Stats};
use crate::transport::{self, Congestion, Fingerprint, Identity};
use crate::wire::{self, Dec, Frame, hex, read_frame};
use crate::{bail, err};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const DEFAULT_PORT: u16 = 7444;
const READY: &str = "DSYNC-READY";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    Local(String),
    /// `[user@]host:path`, reached by starting `dsync --server` over SSH.
    Ssh { target: String, path: String },
    /// `dsync://host[:port]/path`, served by `dsync serve`.
    Daemon { host: String, port: u16, path: String },
}

impl Location {
    pub fn parse(s: &str) -> Result<Self> {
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
        let (host, tail) = rest.split_once(']').ok_or_else(|| err!("bad address {s}"))?;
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

/// Client-side configuration of one transfer.
#[derive(Clone, Debug)]
pub struct Config {
    pub options: Options,
    /// SSH command and leading arguments, e.g. `["ssh", "-p", "2222"]`.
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
    pub progress: bool,
    pub verbose: bool,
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
            progress: false,
            verbose: false,
        }
    }
}

/// Outcome of a transfer.
#[derive(Clone, Debug, Default)]
pub struct Report {
    /// Counters reported by the receiving side (authoritative for what was
    /// written).
    pub receiver: Totals,
    pub sender: Totals,
    pub elapsed: Duration,
    /// UDP bytes sent / received by this process.
    pub udp_tx: u64,
    pub udp_rx: u64,
    pub rtt: Duration,
    pub lost_packets: u64,
    pub push: bool,
}

impl Report {
    pub fn to_json(&self) -> String {
        let t = &self.receiver;
        format!(
            concat!(
                "{{\"files\":{},\"dirs\":{},\"bytes\":{},\"files_transferred\":{},",
                "\"files_unchanged\":{},\"files_deleted\":{},\"literal_bytes\":{},",
                "\"matched_bytes\":{},\"payload_bytes\":{},\"errors\":{},",
                "\"udp_tx\":{},\"udp_rx\":{},\"rtt_ms\":{:.1},\"lost_packets\":{},",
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
            t.errors + self.sender.errors,
            self.udp_tx,
            self.udp_rx,
            self.rtt.as_secs_f64() * 1000.0,
            self.lost_packets,
            self.elapsed.as_secs_f64(),
            if self.push { "push" } else { "pull" },
        )
    }
}

pub fn runtime() -> Result<tokio::runtime::Runtime> {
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

/// Synchronizes `src` into `dst` (each a local path, `[user@]host:path`, or
/// `dsync://host[:port]/path`). Blocking.
pub fn sync(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    runtime()?.block_on(sync_async(src, dst, cfg))
}

pub async fn sync_async(src: &str, dst: &str, cfg: &Config) -> Result<Report> {
    let src = Location::parse(src)?;
    let dst = Location::parse(dst)?;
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
    let (endpoint, conn, token, remote_path) = match remote {
        None => {
            let Location::Local(src_path) = &src else {
                unreachable!()
            };
            let identity = Identity::generate()?;
            let token = transport::random_bytes::<32>()?;
            let server = transport::server_config(&identity, cfg.congestion)?;
            let ep = transport::endpoint("127.0.0.1:0".parse()?, Some(server))?;
            let addr = ep.local_addr()?;
            let fp = identity.fingerprint();
            local_server = Some(tokio::spawn(async move {
                let incoming = ep.accept().await.ok_or_else(|| err!("endpoint closed"))?;
                let conn = incoming.await?;
                serve_connection(conn, &token, None, false, false).await
            }));
            let (ep, conn, _) = transport::connect(addr, Some(fp), cfg.congestion).await?;
            (ep, conn, token.to_vec(), src_path.clone())
        }
        Some(Location::Ssh { target, path }) => {
            let boot = ssh_bootstrap(cfg, &target)?;
            let (ep, conn, _) =
                transport::connect(boot.addr, Some(boot.fingerprint), cfg.congestion).await?;
            child = Some(boot.child);
            (ep, conn, boot.token, path)
        }
        Some(Location::Daemon { host, port, path }) => {
            let addr = resolve(&host, port)?;
            let key = format!("{host}:{port}");
            let pinned = cfg.fingerprint.or_else(|| known_host(&key));
            let (ep, conn, seen) = transport::connect(addr, pinned, cfg.congestion).await?;
            if pinned.is_none() {
                if let Some(fp) = seen {
                    eprintln!(
                        "dsync: trusting new server {key} with fingerprint {}",
                        hex(&fp)
                    );
                    remember_host(&key, &fp);
                }
            }
            let token = cfg
                .token
                .clone()
                .or_else(|| std::env::var("DSYNC_TOKEN").ok())
                .unwrap_or_default();
            (ep, conn, token.into_bytes(), path)
        }
        Some(Location::Local(_)) => unreachable!(),
    };

    let (mut cs, mut cr) = conn.open_bi().await?;
    let hello = Hello {
        token,
        server_role,
        path: remote_path,
        options: cfg.options.clone(),
    };
    wire::write(&mut cs, hello.encode().finish()).await?;
    let mut buf = Vec::new();
    match read_frame(&mut cr, &mut buf).await? {
        Some(T_HELLO_OK) => {}
        Some(T_ERROR) => bail!("server refused the session: {}", Dec::new(&buf).str()?),
        _ => bail!("unexpected handshake reply"),
    }

    let stats = Arc::new(Stats::default());
    let progress = cfg.progress.then(|| Progress::start(stats.clone()));
    let result = match server_role {
        Role::Sender => run_receiver(
            conn.clone(),
            cs,
            cr,
            local_path,
            opts,
            stats.clone(),
            cfg.verbose,
        )
        .await
        .map(|o| (stats.totals(), o.sender)),
        Role::Receiver => run_sender(
            conn.clone(),
            cs,
            cr,
            local_path,
            opts,
            stats.clone(),
            cfg.verbose,
        )
        .await
        .map(|o| (o.receiver, stats.totals())),
    };
    drop(progress);
    let net = conn.stats();
    conn.close(quinn::VarInt::from_u32(0), b"done");
    let _ = tokio::time::timeout(Duration::from_secs(3), endpoint.wait_idle()).await;
    if let Some(server) = local_server {
        if let Ok(Err(e)) = server.await {
            eprintln!("dsync: local peer: {e}");
        }
    }
    if let Some(child) = child {
        finish_child(child);
    }
    let (receiver, sender) = result?;
    Ok(Report {
        receiver,
        sender,
        elapsed: started.elapsed(),
        udp_tx: net.udp_tx.bytes,
        udp_rx: net.udp_rx.bytes,
        rtt: net.path.rtt,
        lost_packets: net.path.lost_packets,
        push: server_role == Role::Receiver,
    })
}

/// Handles one incoming session on the server side.
///
/// `root` confines paths for the daemon; SSH-started servers use paths as
/// given (they run with the SSH user's own permissions).
pub async fn serve_connection(
    conn: quinn::Connection,
    token: &[u8],
    root: Option<&Path>,
    read_only: bool,
    verbose: bool,
) -> Result<()> {
    let (mut cs, mut cr) = conn.accept_bi().await?;
    let mut buf = Vec::new();
    let Some(T_HELLO) = read_frame(&mut cr, &mut buf).await? else {
        bail!("peer did not send a hello");
    };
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
    let mut ok = Frame::new(T_HELLO_OK);
    ok.var(VERSION);
    wire::write(&mut cs, ok.finish()).await?;
    let mut options = hello.options;
    options.jobs = options.jobs.clamp(1, 16);
    let opts = Arc::new(options);
    let stats = Arc::new(Stats::default());
    match hello.server_role {
        Role::Sender => {
            run_sender(conn, cs, cr, path, opts, stats, verbose).await?;
        }
        Role::Receiver => {
            run_receiver(conn, cs, cr, path, opts, stats, verbose).await?;
        }
    }
    Ok(())
}

async fn refuse(conn: &quinn::Connection, cs: &mut quinn::SendStream, msg: &str) -> Result<()> {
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
    addr: SocketAddr,
    fingerprint: Fingerprint,
    token: Vec<u8>,
}

fn ssh_bootstrap(cfg: &Config, target: &str) -> Result<Bootstrap> {
    let (program, base_args) = cfg
        .ssh
        .split_first()
        .ok_or_else(|| err!("empty --ssh command"))?;
    let mut remote_cmd = format!("{} --server", shell_quote(&cfg.remote_dsync));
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
                    let _ = tx.send(Some(line.trim().to_string()));
                    // Keep draining so the remote never blocks on stdout.
                    let mut sink = Vec::new();
                    let _ = std::io::Read::read_to_end(&mut reader, &mut sink);
                    return;
                }
                Ok(_) => {}
            }
        }
    });
    let line = match rx.recv_timeout(Duration::from_secs(120)) {
        Ok(Some(line)) => line,
        _ => {
            let _ = child.kill();
            let status = child.wait().ok();
            bail!(
                "could not start `{}` on {target} via ssh (exit status: {}); is dsync installed there? (see --remote-dsync)",
                cfg.remote_dsync,
                status.map(|s| s.to_string()).unwrap_or_else(|| "unknown".into())
            );
        }
    };
    // DSYNC-READY <version> <port> <fingerprint> <token> [<server-ip>]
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
        addr,
        fingerprint,
        token,
    })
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

fn finish_child(mut child: Child) {
    drop(child.stdin.take());
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn shell_quote(s: &str) -> String {
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || "/._-+=:,@".contains(c))
    {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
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
pub fn run_ssh_server(ports: (u16, u16), cc: Congestion) -> Result<()> {
    let rt = runtime()?;
    rt.block_on(async move {
        let identity = Identity::generate()?;
        let token = transport::random_bytes::<32>()?;
        let endpoint = transport::bind_server(ports, transport::server_config(&identity, cc)?)?;
        let port = endpoint.local_addr()?.port();
        let server_ip = std::env::var("SSH_CONNECTION")
            .ok()
            .and_then(|v| v.split_whitespace().nth(2).map(str::to_string))
            .unwrap_or_default();
        {
            let mut out = std::io::stdout().lock();
            writeln!(
                out,
                "{READY} 1 {port} {} {} {server_ip}",
                hex(&identity.fingerprint()),
                hex(&token)
            )?;
            out.flush()?;
        }
        // Exit if the SSH session goes away.
        std::thread::spawn(|| {
            let mut sink = Vec::new();
            let _ = std::io::Read::read_to_end(&mut std::io::stdin(), &mut sink);
            std::process::exit(0);
        });
        let deadline = Duration::from_secs(60);
        loop {
            let incoming = match tokio::time::timeout(deadline, endpoint.accept()).await {
                Ok(Some(i)) => i,
                Ok(None) => bail!("endpoint closed"),
                Err(_) => bail!("no client connected within {}s", deadline.as_secs()),
            };
            let conn = match incoming.await {
                Ok(c) => c,
                Err(_) => continue,
            };
            match serve_connection(conn, &token, None, false, false).await {
                Err(e) if e.message() == "authentication failed" => continue,
                result => {
                    let _ = tokio::time::timeout(Duration::from_secs(3), endpoint.wait_idle()).await;
                    return result;
                }
            }
        }
    })
}

/// Configuration of the long-running daemon (`dsync serve`).
#[derive(Clone, Debug)]
pub struct ServeConfig {
    pub root: PathBuf,
    pub listen: SocketAddr,
    pub token: String,
    pub read_only: bool,
    pub cert_dir: PathBuf,
    pub congestion: Congestion,
    pub verbose: bool,
}

pub fn serve(cfg: ServeConfig) -> Result<()> {
    runtime()?.block_on(serve_async(cfg))
}

pub async fn serve_async(cfg: ServeConfig) -> Result<()> {
    if cfg.token.is_empty() {
        bail!("a token is required (--token or DSYNC_TOKEN)");
    }
    std::fs::create_dir_all(&cfg.root)?;
    let identity = Identity::load_or_create(&cfg.cert_dir)?;
    let endpoint = transport::endpoint(
        cfg.listen,
        Some(transport::server_config(&identity, cfg.congestion)?),
    )?;
    eprintln!(
        "dsync serving {} on quic://{} fingerprint {}",
        cfg.root.display(),
        endpoint.local_addr()?,
        hex(&identity.fingerprint())
    );
    let cfg = Arc::new(cfg);
    while let Some(incoming) = endpoint.accept().await {
        let cfg = cfg.clone();
        tokio::spawn(async move {
            let remote = incoming.remote_address();
            let conn = match incoming.await {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("dsync: handshake with {remote} failed: {e}");
                    return;
                }
            };
            if let Err(e) = serve_connection(
                conn,
                cfg.token.as_bytes(),
                Some(&cfg.root),
                cfg.read_only,
                cfg.verbose,
            )
            .await
            {
                eprintln!("dsync: session with {remote}: {e}");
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
            Location::parse("user@host:/data/x").unwrap(),
            Location::Ssh {
                target: "user@host".into(),
                path: "/data/x".into()
            }
        );
        assert_eq!(
            Location::parse("C:\\data").unwrap(),
            Location::Local("C:\\data".into())
        );
        assert_eq!(
            Location::parse("./a:b").unwrap(),
            Location::Local("./a:b".into())
        );
        assert_eq!(
            Location::parse("dsync://[::1]:9000/sub/dir/").unwrap(),
            Location::Daemon {
                host: "::1".into(),
                port: 9000,
                path: "sub/dir/".into()
            }
        );
        assert_eq!(
            Location::parse("dsync://example.org/x").unwrap(),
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
        assert!(confine(root, "/").unwrap().ends_with(std::path::MAIN_SEPARATOR));
        assert!(confine(root, "sub/dir/").unwrap().ends_with(std::path::MAIN_SEPARATOR));
    }
}
