//! The `dsync` command.

mod ui;

use dsync::{Config, DEFAULT_PORT, Events, ServeConfig};
use std::process::ExitCode;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const USAGE: &str = "\
dsync: fast, verified file synchronization over QUIC

Usage:
  dsync [OPTIONS] SRC DST
  dsync watch [OPTIONS] A B            keep both the same until Ctrl-C
  dsync probe [OPTIONS] SRC [DST]      measure which way is the fastest
  dsync serve --root DIR [OPTIONS]     (see dsync serve --help)

Locations:
  path                       local file or directory
  [user@]host:path           remote over SSH (dsync must be installed there)
  dsync://host[:port]/path   remote dsync daemon (default port 7444)
  http://... https://...     file on a web server, only as SRC
  s3://bucket/path           S3; settings from AWS_* variables and ~/.aws
  ftp://[user:pass@]host/... file or directory on an FTP server, only as SRC

  As with rsync, `src/` copies the contents of src, `src` copies the
  directory itself into DST.

What to copy:
  -n, --dry-run            show what would be done, change nothing
  -c, --checksum           compare file contents, not size and mtime
      --delete             delete destination files missing from the source
      --exclude PATTERN    skip matching paths (repeatable; *, **, ?)
  -W, --whole-file         never use delta transfer
      --no-perms           do not copy permission bits
      --fsync              flush every file to disk before installing it

Output:
  -P, --progress           show progress
  -v, --verbose            list transferred and deleted files
  -q, --quiet              print nothing but errors
      --json               print the final report as JSON

Transfer:
      --compress-level N   zstd level (default 3, 0 disables)
      --no-compress        same as --compress-level 0
  -j, --jobs N             files transferred in parallel (default 8)
      --connections N      parallel connections per session (default 4)
      --cc cubic|bbr       congestion controller (default cubic)
      --retries N          attempts to reconnect without progress after a
                           connection broke (default 5)

Downloads from web servers:
      --connections N      connections per file (default 10)
      --digest NAME:HEX    fail unless the file has this md5, sha1, sha256, sha512
                           or blake3 checksum
      --header 'NAME: VALUE'  send this, too (repeatable)
      --http VERSION       1.1, 2 or 3; by default, files from 1 GiB on that take
                           long are loaded with whichever is the fastest

S3:
      --s3-endpoint URL    storage other than AWS
      --s3-region REGION   region of the bucket
      --s3-profile NAME    section of the AWS configuration files
      --s3-source-endpoint, --s3-source-region, --s3-source-profile
                           the same for SRC if both are in S3 and it differs

Both directions:
      --two-way            copy changes and deletions in both directions, between
                           two directories or two places in S3; what has changed
                           on both sides is reported and left alone
      --prefer newer|src|dst  copy this version then

  dsync watch does this for every change at once. A and B are directories, of
  which one may be remote, or places in S3.
      --one-way            only from A to B, deletions with --delete

From S3 to S3:
      --ignore-existing    copy only what is missing in DST

Remote over SSH:
  -e, --ssh CMD            ssh command (default \"ssh\")
      --remote-dsync PATH  dsync program on the remote host (default \"dsync\")
      --port N[-M]         UDP and TCP port (range) for the remote side
                           (default: first free of 7444-7459, else any)
      --transport MODE     auto (default): UDP if it connects, else through ssh;
                           long transfers change to TCP or ssh if that is faster
                           direct: UDP only; tcp: TCP only; ssh: always through ssh

Remote daemon:
      --token TOKEN        daemon token (default: $DSYNC_TOKEN)
      --fingerprint HEX    expected daemon certificate fingerprint

  -V, --version            print version
  -h, --help               print this help

-a, -r, -t and -z are accepted for rsync habits: they are always on.

Exit status: 0 success, 1 failure, 2 usage error, 23 some files failed.
";

const SERVE_USAGE: &str = "\
dsync serve: run a daemon for dsync:// clients

Usage:
  dsync serve --root DIR [OPTIONS]

Options:
      --root DIR           directory to serve; clients see nothing else
      --listen ADDR        UDP address to listen on (default 0.0.0.0:7444)
      --token TOKEN        secret clients must present (default: $DSYNC_TOKEN)
      --read-only          refuse uploads
      --cert-dir DIR       where the server certificate is kept
      --cc cubic|bbr       congestion controller (default cubic)
  -v, --verbose            list transferred and deleted files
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
        inline
            .or_else(|| self.next())
            .ok_or_else(|| format!("{flag} requires a value").into())
    }
}

/// Splits `--name=value`.
fn split_inline(arg: &str) -> (&str, Option<String>) {
    match arg.split_once('=') {
        Some((name, value)) => (name, Some(value.to_string())),
        None => (arg, None),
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
        Some("--attach") if args.items.len() == 2 => {
            dsync::internal::run_attach(args.items[1].parse()?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Some("serve") => {
            args.pos = 1;
            return run_daemon(args);
        }
        _ => {}
    }

    let mut cfg = Config::default();
    let mut one_way = false;
    let mut output = ui::Output::default();
    let mut json = false;
    let mut positional = Vec::new();
    while let Some(arg) = args.next() {
        if arg == "--" {
            positional.extend(args.items[args.pos..].iter().cloned());
            break;
        }
        if let Some(long) = arg.strip_prefix("--") {
            let (name, inline) = split_inline(long);
            match name {
                "dry-run" | "checksum" | "delete" | "whole-file" | "fsync" | "two-way"
                | "ignore-existing" => cfg.set(name, "true")?,
                "one-way" => one_way = true,
                "no-perms" => cfg.set("perms", "false")?,
                "no-compress" => cfg.set("compress-level", "0")?,
                "compress-level" | "jobs" | "exclude" | "ssh" | "remote-dsync" | "port" | "cc"
                | "connections" | "transport" | "token" | "fingerprint" | "retries" | "header"
                | "digest" | "http" | "s3-endpoint" | "s3-region" | "s3-profile"
                | "s3-source-endpoint" | "s3-source-region" | "s3-source-profile" | "prefer" => {
                    cfg.set(name, &args.value(&format!("--{name}"), inline)?)?;
                }
                "progress" => output.progress = true,
                "verbose" => output.verbose = true,
                "quiet" => output.quiet = true,
                "json" => json = true,
                "archive" | "recursive" | "times" | "compress" => {}
                "version" => return Ok(print_version()),
                "help" => return Ok(print_help(USAGE)),
                _ => return Err(format!("unknown option --{name} (see --help)").into()),
            }
        } else if arg.len() > 1 && arg.starts_with('-') {
            let mut flags = arg[1..].chars();
            while let Some(c) = flags.next() {
                match c {
                    'n' => cfg.set("dry-run", "true")?,
                    'c' => cfg.set("checksum", "true")?,
                    'W' => cfg.set("whole-file", "true")?,
                    'P' => output.progress = true,
                    'v' => output.verbose = true,
                    'q' => output.quiet = true,
                    'a' | 'r' | 't' | 'z' => {}
                    'V' => return Ok(print_version()),
                    'h' => return Ok(print_help(USAGE)),
                    'j' | 'e' => {
                        // The rest of the word is the value, as in `-j8`.
                        let rest = flags.as_str();
                        let inline = (!rest.is_empty()).then(|| rest.to_string());
                        let name = if c == 'j' { "jobs" } else { "ssh" };
                        cfg.set(name, &args.value(&format!("-{c}"), inline)?)?;
                        break;
                    }
                    _ => return Err(format!("unknown option -{c} (see --help)").into()),
                }
            }
        } else {
            positional.push(arg);
        }
    }
    if positional.len() > 1 && positional[0] == "probe" {
        return probe(&positional[1..], cfg, output, json);
    }
    let watch = positional.len() == 3 && positional[0] == "watch";
    if watch {
        positional.remove(0);
        cfg.two_way = !one_way;
    } else if one_way {
        return Err("--one-way is for dsync watch".into());
    }
    let [src, dst] = &positional[..] else {
        eprint!("{USAGE}");
        return Ok(ExitCode::from(2));
    };
    output.dry_run = cfg.options.dry_run;
    output.json = json;
    let quiet = output.quiet;
    cfg.progress = output.progress;
    let ui = ui::Ui::new(output);
    cfg.events = Events::new({
        let ui = ui.clone();
        move |event| ui.event(event)
    });
    let result = dsync::internal::run(src, dst, &cfg, watch);
    ui.finish();
    let Some(report) = result? else {
        // As if the signal had ended it, but for watching that is the way to end.
        return Ok(ExitCode::from(if watch { 0 } else { 130 }));
    };
    if json {
        println!("{}", report.to_json());
    } else if !quiet {
        ui::print_summary(&report);
    }
    Ok(if report.errors() > 0 {
        ExitCode::from(23)
    } else {
        ExitCode::SUCCESS
    })
}

fn probe(places: &[String], mut cfg: Config, output: ui::Output, json: bool) -> Result<ExitCode> {
    let (src, dst) = match places {
        [src] => (src, None),
        [src, dst] => (src, Some(&dst[..])),
        _ => return Err("dsync probe takes one or two places".into()),
    };
    let ui = ui::Ui::new(output);
    cfg.events = Events::new({
        let ui = ui.clone();
        move |event| ui.event(event)
    });
    let result = dsync::probe(src, dst, &cfg)?;
    match json {
        true => println!("{}", result.to_json()),
        false => ui::print_probe(&result),
    }
    Ok(match result.fastest() {
        Some(_) => ExitCode::SUCCESS,
        None => ExitCode::from(1),
    })
}

fn print_version() -> ExitCode {
    println!("dsync {}", env!("CARGO_PKG_VERSION"));
    ExitCode::SUCCESS
}

fn print_help(text: &str) -> ExitCode {
    print!("{text}");
    ExitCode::SUCCESS
}

/// `dsync --server`: the remote half, started by the client over SSH.
fn run_server(mut args: Args) -> Result<ExitCode> {
    let mut cfg = Config::default();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" => cfg.set("port", &args.value("--port", None)?)?,
            "--cc" => cfg.set("cc", &args.value("--cc", None)?)?,
            other => return Err(format!("unknown server option {other}").into()),
        }
    }
    dsync::internal::run_ssh_server(cfg.ports, cfg.congestion)?;
    Ok(ExitCode::SUCCESS)
}

fn run_daemon(mut args: Args) -> Result<ExitCode> {
    let mut root = None;
    let mut serve = ServeConfig::new("", std::env::var("DSYNC_TOKEN").unwrap_or_default());
    let mut verbose = false;
    while let Some(arg) = args.next() {
        let (name, inline) = split_inline(&arg);
        match name {
            "--root" => root = Some(args.value(name, inline)?),
            "--listen" => {
                let addr = args.value(name, inline)?;
                serve.listen = addr.parse().map_err(|_| {
                    format!(
                        "--listen: expected ADDRESS:PORT such as 0.0.0.0:{DEFAULT_PORT}, got {addr}"
                    )
                })?;
            }
            "--token" => serve.token = args.value(name, inline)?,
            "--read-only" => serve.read_only = true,
            "--cert-dir" => serve.cert_dir = args.value(name, inline)?.into(),
            "--cc" => {
                let mut cfg = Config::default();
                cfg.set("cc", &args.value(name, inline)?)?;
                serve.congestion = cfg.congestion;
            }
            "-v" | "--verbose" => verbose = true,
            "-h" | "--help" => return Ok(print_help(SERVE_USAGE)),
            other => {
                return Err(
                    format!("unknown serve option {other} (see dsync serve --help)").into(),
                );
            }
        }
    }
    serve.root = root.ok_or("serve requires --root DIR")?.into();
    if serve.token.is_empty() {
        return Err("a token is required (--token or DSYNC_TOKEN)".into());
    }
    let ui = ui::Ui::new(ui::Output {
        verbose,
        daemon: true,
        ..Default::default()
    });
    serve.events = Events::new(move |event| ui.event(event));
    dsync::serve(serve)?;
    Ok(ExitCode::SUCCESS)
}
