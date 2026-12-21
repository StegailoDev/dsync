use dsync::session::{self, Config, ServeConfig};
use dsync::stats::human_bytes;
use dsync::transport::{Congestion, parse_fingerprint};
use dsync::{Result, bail, err};
use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "\
dsync — fast, verified file synchronization over QUIC

Usage:
  dsync [OPTIONS] SRC DST
  dsync serve --root DIR [--listen ADDR] [--token TOKEN] [--read-only]

Locations:
  path                 local file or directory
  [user@]host:path     remote over SSH (dsync must be installed remotely)
  dsync://host[:port]/path   remote dsync daemon (default port 7444)

  As with rsync, `src/` copies the contents of src, `src` copies the
  directory itself into DST.

Options:
  -n, --dry-run            show what would be transferred
  -c, --checksum           compare file contents, not size and mtime
      --delete             delete destination files missing from the source
  -W, --whole-file         never use delta transfer
  -z, --compress-level N   zstd level (default 3, 0 disables)
      --no-compress        same as --compress-level 0
  -j, --jobs N             files transferred in parallel (default 8)
      --exclude PATTERN    skip matching paths (repeatable; *, **, ?)
      --no-perms           do not copy permission bits
      --fsync              fsync every file before installing it
  -P, --progress           show progress
  -v, --verbose            list transferred files
  -q, --quiet              print nothing but errors
      --json               print the final report as JSON
  -e, --ssh CMD            ssh command (default \"ssh\")
      --remote-dsync PATH  dsync program on the remote host (default \"dsync\")
      --port N[-M]         UDP port (range) for the remote side
                           (default: first free of 7444-7459, else any)
      --transport MODE     auto (default): direct UDP, else tunnel through ssh;
                           direct: UDP only; ssh: always tunnel through ssh
      --connections N      parallel connections per session (default 8)
      --cc cubic|bbr       congestion controller (default cubic)
      --token TOKEN        daemon token (or DSYNC_TOKEN)
      --fingerprint HEX    expected daemon certificate fingerprint
  -V, --version            print version
  -h, --help               print this help
";

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(e) => {
            eprintln!("dsync: error: {e}");
            ExitCode::from(1)
        }
    }
}

struct Args {
    items: Vec<String>,
    pos: usize,
}

impl Args {
    fn next(&mut self) -> Option<String> {
        let v = self.items.get(self.pos).cloned();
        self.pos += 1;
        v
    }

    fn value(&mut self, flag: &str, inline: Option<String>) -> Result<String> {
        match inline {
            Some(v) => Ok(v),
            None => self.next().ok_or_else(|| err!("{flag} requires a value")),
        }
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

fn parse_cc(s: &str) -> Result<Congestion> {
    match s {
        "cubic" => Ok(Congestion::Cubic),
        "bbr" => Ok(Congestion::Bbr),
        _ => bail!("unknown congestion controller {s}"),
    }
}

fn run() -> Result<ExitCode> {
    let mut args = Args {
        items: std::env::args().skip(1).collect(),
        pos: 0,
    };
    match args.items.first().map(String::as_str) {
        Some("--server") => {
            args.pos = 1;
            return run_server(args);
        }
        Some("--attach") if args.items.len() == 3 => {
            session::run_attach(args.items[1].parse()?, &args.items[2])?;
            return Ok(ExitCode::SUCCESS);
        }
        Some("serve") => {
            args.pos = 1;
            return run_daemon(args);
        }
        _ => {}
    }

    let mut cfg = Config::default();
    let mut json = false;
    let mut quiet = false;
    let mut positional = Vec::new();
    while let Some(arg) = args.next() {
        if arg == "--" {
            positional.extend(args.items[args.pos..].iter().cloned());
            break;
        }
        if let Some(long) = arg.strip_prefix("--") {
            let (name, inline) = match long.split_once('=') {
                Some((n, v)) => (n.to_string(), Some(v.to_string())),
                None => (long.to_string(), None),
            };
            match name.as_str() {
                "dry-run" => cfg.options.dry_run = true,
                "checksum" => cfg.options.checksum = true,
                "delete" => cfg.options.delete = true,
                "whole-file" => cfg.options.whole_file = true,
                "compress-level" => {
                    cfg.options.compress_level = args.value("--compress-level", inline)?.parse()?
                }
                "no-compress" => cfg.options.compress_level = 0,
                "jobs" => cfg.options.jobs = args.value("--jobs", inline)?.parse()?,
                "exclude" => cfg.options.excludes.push(args.value("--exclude", inline)?),
                "no-perms" => cfg.options.preserve_perms = false,
                "fsync" => cfg.options.fsync = true,
                "progress" => cfg.progress = true,
                "verbose" => cfg.verbose = true,
                "quiet" => quiet = true,
                "json" => json = true,
                "ssh" | "rsh" => cfg.ssh = split_command(&args.value("--ssh", inline)?),
                "remote-dsync" => cfg.remote_dsync = args.value("--remote-dsync", inline)?,
                "port" => cfg.ports = Some(parse_ports(&args.value("--port", inline)?)?),
                "cc" => cfg.congestion = parse_cc(&args.value("--cc", inline)?)?,
                "connections" => {
                    cfg.connections = args.value("--connections", inline)?.parse::<usize>()?.clamp(1, 16)
                }
                "transport" => {
                    cfg.transport = match args.value("--transport", inline)?.as_str() {
                        "auto" => session::TransportMode::Auto,
                        "direct" | "udp" | "quic" => session::TransportMode::Direct,
                        "ssh" | "tunnel" => session::TransportMode::Ssh,
                        other => bail!("unknown transport {other}"),
                    }
                }
                "token" => cfg.token = Some(args.value("--token", inline)?),
                "fingerprint" => {
                    cfg.fingerprint = Some(parse_fingerprint(&args.value("--fingerprint", inline)?)?)
                }
                "archive" | "recursive" | "times" | "compress" => {}
                "version" => {
                    println!("dsync {}", env!("CARGO_PKG_VERSION"));
                    return Ok(ExitCode::SUCCESS);
                }
                "help" => {
                    print!("{USAGE}");
                    return Ok(ExitCode::SUCCESS);
                }
                _ => bail!("unknown option --{name} (see --help)"),
            }
        } else if arg.len() > 1 && arg.starts_with('-') {
            let flags: Vec<char> = arg[1..].chars().collect();
            let mut i = 0;
            while i < flags.len() {
                let c = flags[i];
                let rest: String = flags[i + 1..].iter().collect();
                let inline = (!rest.is_empty()).then_some(rest);
                match c {
                    'n' => cfg.options.dry_run = true,
                    'c' => cfg.options.checksum = true,
                    'W' => cfg.options.whole_file = true,
                    'P' => cfg.progress = true,
                    'v' => cfg.verbose = true,
                    'q' => quiet = true,
                    'a' | 'r' | 't' | 'z' => {}
                    'V' => {
                        println!("dsync {}", env!("CARGO_PKG_VERSION"));
                        return Ok(ExitCode::SUCCESS);
                    }
                    'h' => {
                        print!("{USAGE}");
                        return Ok(ExitCode::SUCCESS);
                    }
                    'j' => {
                        cfg.options.jobs = args.value("-j", inline)?.parse()?;
                        break;
                    }
                    'e' => {
                        cfg.ssh = split_command(&args.value("-e", inline)?);
                        break;
                    }
                    _ => bail!("unknown option -{c} (see --help)"),
                }
                i += 1;
            }
        } else {
            positional.push(arg);
        }
    }
    if positional.len() != 2 {
        eprint!("{USAGE}");
        return Ok(ExitCode::from(2));
    }
    cfg.options.jobs = cfg.options.jobs.clamp(1, 64);
    let report = session::sync(&positional[0], &positional[1], &cfg)?;
    let errors = report.receiver.errors + report.sender.errors;
    if json {
        println!("{}", report.to_json());
    } else if !quiet {
        print_summary(&report);
    }
    Ok(if errors > 0 {
        ExitCode::from(23)
    } else {
        ExitCode::SUCCESS
    })
}

fn print_summary(r: &session::Report) {
    let t = &r.receiver;
    let secs = r.elapsed.as_secs_f64().max(1e-9);
    let moved = (t.literal_bytes + t.matched_bytes) as f64;
    eprintln!(
        "{} files ({}), {} updated, {} unchanged{}{}",
        t.files,
        human_bytes(t.bytes as f64),
        t.files_transferred,
        t.files_unchanged,
        if t.files_deleted > 0 {
            format!(", {} deleted", t.files_deleted)
        } else {
            String::new()
        },
        if t.errors + r.sender.errors > 0 {
            format!(", {} errors", t.errors + r.sender.errors)
        } else {
            String::new()
        }
    );
    eprintln!(
        "literal {}, reused {}, on the wire {} (udp {} out / {} in), {:.2}s, {}/s",
        human_bytes(t.literal_bytes as f64),
        human_bytes(t.matched_bytes as f64),
        human_bytes(t.payload_bytes as f64),
        human_bytes(r.udp_tx as f64),
        human_bytes(r.udp_rx as f64),
        secs,
        human_bytes(moved / secs)
    );
}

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

fn run_server(mut args: Args) -> Result<ExitCode> {
    let mut ports = None;
    let mut cc = Congestion::Cubic;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" => ports = Some(parse_ports(&args.value("--port", None)?)?),
            "--cc" => cc = parse_cc(&args.value("--cc", None)?)?,
            other => bail!("unknown server option {other}"),
        }
    }
    session::run_ssh_server(ports, cc)?;
    Ok(ExitCode::SUCCESS)
}

fn run_daemon(mut args: Args) -> Result<ExitCode> {
    let mut root = None;
    let mut listen = format!("0.0.0.0:{}", session::DEFAULT_PORT);
    let mut token = std::env::var("DSYNC_TOKEN").unwrap_or_default();
    let mut read_only = false;
    let mut cert_dir = None;
    let mut cc = Congestion::Cubic;
    let mut verbose = false;
    while let Some(arg) = args.next() {
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n.to_string(), Some(v.to_string())),
            None => (arg.clone(), None),
        };
        match name.as_str() {
            "--root" => root = Some(PathBuf::from(args.value("--root", inline)?)),
            "--listen" => listen = args.value("--listen", inline)?,
            "--token" => token = args.value("--token", inline)?,
            "--read-only" => read_only = true,
            "--cert-dir" => cert_dir = Some(PathBuf::from(args.value("--cert-dir", inline)?)),
            "--cc" => cc = parse_cc(&args.value("--cc", inline)?)?,
            "-v" | "--verbose" => verbose = true,
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(ExitCode::SUCCESS);
            }
            other => bail!("unknown serve option {other}"),
        }
    }
    let root = root.ok_or_else(|| err!("serve requires --root DIR"))?;
    session::serve(ServeConfig {
        root,
        listen: listen.parse()?,
        token,
        read_only,
        cert_dir: cert_dir.unwrap_or_else(|| session::config_dir().join("server")),
        congestion: cc,
        verbose,
    })?;
    Ok(ExitCode::SUCCESS)
}
