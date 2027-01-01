//! The `dsync` command.

mod ui;
mod update;

use dsync::{Config, DEFAULT_PORT, ErrorKind, Event, Events, ServeConfig};
use std::process::ExitCode;
use std::time::Duration;

type Result<T> = std::result::Result<T, Failure>;

/// What is shown when nothing can be done.
struct Failure {
    kind: ErrorKind,
    message: String,
    hint: Option<String>,
}

impl From<dsync::Error> for Failure {
    fn from(e: dsync::Error) -> Self {
        Self {
            kind: e.kind(),
            message: e.to_string(),
            hint: e.hint().map(str::to_string),
        }
    }
}

/// All errors of the command itself are about how it was called.
fn usage(message: impl Into<String>, hint: &str) -> Failure {
    Failure {
        kind: ErrorKind::Usage,
        message: message.into(),
        hint: (!hint.is_empty()).then(|| hint.to_string()),
    }
}

const SHORT_USAGE: &str = "\
dsync: fast, verified file synchronization

  dsync SRC DST            copy a file or directory, or only what has changed
  dsync watch A B          keep both the same until Ctrl-C
  dsync probe SRC [DST]    measure which way is the fastest
  dsync clean PLACE        remove what interrupted transfers have left
  dsync update             install the latest version of dsync
  dsync serve --root DIR   run a daemon for dsync:// clients

SRC and DST are local paths, HOST:PATH over SSH, dsync://HOST/PATH or
s3://BUCKET/PATH; SRC may also be an http://, https:// or ftp:// address.
`src/` copies what is in src, `src` the directory itself.

Often used:
  -n, --dry-run            show what would be done, change nothing
  -P, --progress           show progress
  -v, --verbose            list transferred and deleted files
      --delete             delete what is not in the source
      --ignore PATTERN     skip matching paths, such as node_modules or '*.log'
      --since TIME         only files changed since then: 7d, yesterday, 2026-12-31
      --before TIME        only files not changed since then
      --two-way            copy changes in both directions
      --json               one JSON object per line, for scripts and agents

Examples:
  dsync -P photos/ me@nas:backup/photos
  dsync --since 7d --ignore node_modules work/ s3://bucket/work
  dsync watch project/ me@server:project

dsync --help lists all options.
";

const USAGE: &str = "\
dsync: fast, verified file synchronization over QUIC

Usage:
  dsync [OPTIONS] SRC DST
  dsync watch [OPTIONS] A B            keep both the same until Ctrl-C
  dsync probe [OPTIONS] SRC [DST]      measure which way is the fastest
  dsync clean [OPTIONS] PLACE          remove what interrupted transfers have left
  dsync update [-n] [X.Y.Z]            install the latest or another version of dsync
  dsync serve --root DIR [OPTIONS]     (see dsync serve --help)

Places:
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
      --max-delete N       if more files than N would be deleted, delete none
      --backup-dir DIR     move files that are replaced or deleted to DIR at the
                           destination. A relative DIR, such as .old/monday, is
                           inside of it; all of .old is left alone then
      --ignore PATTERN     skip matching paths (repeatable; *, **, ?). A pattern
                           with a / starts at the top, others match at any
                           depth. Also --exclude and --ignore-path
      --ignore-regex REGEX skip paths this regular expression is found in
                           (repeatable; directories end with /)
      --since TIME         only files created or modified since then
      --before TIME        only files neither created nor modified since then
      --files-from FILE    only the files and directories that are listed in FILE,
                           one path in each line, which starts in SRC, or in the
                           standard input with -. SRC is a directory; with or
                           without a / at its end, its contents are meant
      --time WHICH         what these two look at: modified, created or either
                           (default)
                           TIME is 90m, 12h, 7d, 2w, today, yesterday,
                           2026-12-31, 2026-12-31T18:30, with Z or +03:00 for
                           other than local time, or @SECONDS since 1970.
                           What is skipped is not deleted by --delete, either
  -W, --whole-file         never use delta transfer
      --no-resume          leave nothing behind after an error or Ctrl-C. By
                           default, what has arrived of a large file stays, so
                           that the next transfer can go on with it
      --no-perms           do not copy permission bits
      --fsync              flush every file to disk before installing it

Output:
  -P, --progress           show progress
  -v, --verbose            list transferred and deleted files
  -q, --quiet              print nothing but errors
      --json               print JSON to stdout, one object per line: with -v
                           for every file, with -P progress, at last the report
                           or the error

Transfer:
      --bwlimit RATE       send at most this much per second, such as 500K, 20M or
                           1.5G; 0 for no limit
      --compress-level N   zstd level (default 3, or 1 where that is
                           about as good; 0 disables)
      --no-compress        same as --compress-level 0
  -j, --jobs N             files transferred in parallel (default 8)
      --connections N      parallel connections per session (default 4)
      --cc cubic|bbr       congestion controller (default cubic)
      --retries N          attempts to reconnect without progress after a
                           connection broke (default 5)

Downloads from web and FTP servers:
      --user NAME:PASSWORD  log in
      --bearer TOKEN       log in to a web server with a token
      --connections N      connections per file (default 10)
      --digest NAME:HEX    fail unless the file has this md5, sha1, sha256, sha512
                           or blake3 checksum
      --header 'NAME: VALUE'  send this, too (repeatable)
      --http VERSION       1.1, 2 or 3; by default, files from 1 GiB on that take
                           long are loaded with whichever is the fastest

S3:
      --s3-access-key ID, --s3-secret-key KEY
                           default: $AWS_ACCESS_KEY_ID and $AWS_SECRET_ACCESS_KEY,
                           then ~/.aws
      --s3-session-token TOKEN  if the keys are temporary
      --s3-endpoint URL    storage other than AWS
      --s3-region REGION   region of the bucket
      --s3-profile NAME    section of the AWS configuration files
      --s3-source-access-key, --s3-source-secret-key, --s3-source-session-token,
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

Cleaning:
  dsync clean removes hidden temporary files in a directory and those below it,
  or unfinished uploads in S3, which cost money. What a running transfer uses
  stays. -n only shows them, --ignore works, too.
      --older-than TIME    only what was last written to so long ago, such as 2h
                           or 7d (default 1d)

Updating:
  dsync update downloads the latest release, checks its SHA-256 and replaces this
  program, if that is older. -n only tells whether there is a newer one.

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
  -h                       print a short help
      --help               print this help

-a, -r, -t and -z are accepted for rsync habits: they are always on.

Exit status: 0 success, 1 failure, 2 usage error, 23 some files failed,
130 interrupted.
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
            // Also if what is wrong comes before it.
            let json = std::env::args()
                .take_while(|a| a != "--")
                .any(|a| a == "--json");
            ui::print_error(&e, json);
            ExitCode::from(if e.kind == ErrorKind::Usage { 2 } else { 1 })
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
            .ok_or_else(|| usage(format!("{flag} needs a value"), ""))
    }
}

/// Long options that take a value, with the name of the setting.
const WITH_VALUE: &[(&str, &str)] = &[
    ("after", "since"),
    ("backup-dir", "backup-dir"),
    ("bearer", "bearer"),
    ("before", "before"),
    ("bwlimit", "bwlimit"),
    ("cc", "cc"),
    ("compress-level", "compress-level"),
    ("connections", "connections"),
    ("digest", "digest"),
    ("exclude", "exclude"),
    ("exclude-regex", "exclude-regex"),
    ("files-from", "files-from"),
    ("fingerprint", "fingerprint"),
    ("header", "header"),
    ("http", "http"),
    ("ignore", "exclude"),
    ("ignore-path", "exclude"),
    ("ignore-regex", "exclude-regex"),
    ("jobs", "jobs"),
    ("max-delete", "max-delete"),
    ("port", "port"),
    ("prefer", "prefer"),
    ("remote-dsync", "remote-dsync"),
    ("retries", "retries"),
    ("s3-access-key", "s3-access-key"),
    ("s3-endpoint", "s3-endpoint"),
    ("s3-profile", "s3-profile"),
    ("s3-region", "s3-region"),
    ("s3-secret-key", "s3-secret-key"),
    ("s3-session-token", "s3-session-token"),
    ("s3-source-access-key", "s3-source-access-key"),
    ("s3-source-endpoint", "s3-source-endpoint"),
    ("s3-source-profile", "s3-source-profile"),
    ("s3-source-region", "s3-source-region"),
    ("s3-source-secret-key", "s3-source-secret-key"),
    ("s3-source-session-token", "s3-source-session-token"),
    ("since", "since"),
    ("ssh", "ssh"),
    ("time", "time"),
    ("token", "token"),
    ("transport", "transport"),
    ("user", "user"),
];

/// The only one that is not a setting.
const OLDER_THAN: &str = "older-than";

const SWITCHES: &[&str] = &[
    "archive",
    "checksum",
    "compress",
    "delete",
    "dry-run",
    "fsync",
    "help",
    "ignore-existing",
    "json",
    "no-compress",
    "no-perms",
    "no-resume",
    "one-way",
    "progress",
    "quiet",
    "recursive",
    "times",
    "two-way",
    "verbose",
    "version",
    "whole-file",
];

fn unknown_option(arg: &str) -> Failure {
    let given = arg.trim_start_matches('-');
    let known = WITH_VALUE.iter().map(|(name, _)| *name);
    let known = known.chain(SWITCHES.iter().copied()).chain([OLDER_THAN]);
    let closest = known.min_by_key(|name| distance(given, name));
    let close = |name: &&str| distance(given, name) <= 1 + given.len() / 4;
    let hint = match closest.filter(close) {
        Some(name) => format!("did you mean --{name}?"),
        None => "dsync --help lists all options".into(),
    };
    usage(format!("there is no option {arg}"), &hint)
}

/// How many letters have to be changed, added or removed.
fn distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.chars().enumerate() {
        let mut above_left = row[0];
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let changed = above_left + usize::from(x != *y);
            above_left = row[j + 1];
            row[j + 1] = changed.min(above_left + 1).min(row[j] + 1);
        }
    }
    row[b.len()]
}

/// Changes a setting. Errors name the option as it was given.
fn set(cfg: &mut Config, flag: &str, name: &str, value: &str) -> Result<()> {
    cfg.set(name, value).map_err(|e| {
        let text = e.to_string();
        let why = text.strip_prefix(&format!("{name}: ")).unwrap_or(&text);
        usage(format!("{flag}: {why}"), e.hint().unwrap_or_default())
    })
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
            let port = args.items[1].parse();
            dsync::internal::run_attach(port.map_err(|_| usage("--attach needs a port", ""))?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Some("--updated") if args.items.len() == 2 => {
            update::finish(&args.items[1]);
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
    let mut older_than = None;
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
            if let Some((_, setting)) = WITH_VALUE.iter().find(|(n, _)| *n == name) {
                let flag = format!("--{name}");
                let value = args.value(&flag, inline)?;
                set(&mut cfg, &flag, setting, &value)?;
                continue;
            }
            if name == OLDER_THAN {
                let value = args.value("--older-than", inline)?;
                let time = match value.as_str() {
                    "0" => Some(Duration::ZERO),
                    value => dsync::internal::duration(value),
                };
                older_than = Some(time.ok_or_else(|| {
                    let text = format!("--older-than: expected a time like 2h or 7d, got {value}");
                    usage(text, "")
                })?);
                continue;
            }
            if inline.is_some() && SWITCHES.contains(&name) {
                return Err(usage(format!("--{name} does not take a value"), ""));
            }
            match name {
                "dry-run" | "checksum" | "delete" | "whole-file" | "fsync" | "two-way"
                | "ignore-existing" => cfg.set(name, "true")?,
                "one-way" => one_way = true,
                "no-perms" => cfg.set("perms", "false")?,
                "no-resume" => cfg.set("resume", "false")?,
                "no-compress" => cfg.set("compress-level", "0")?,
                "progress" => output.progress = true,
                "verbose" => output.verbose = true,
                "quiet" => output.quiet = true,
                "json" => json = true,
                "archive" | "recursive" | "times" | "compress" => {}
                "version" => return Ok(print_version()),
                "help" => return Ok(print_help(USAGE)),
                _ => return Err(unknown_option(&format!("--{name}"))),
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
                    'h' => return Ok(print_help(SHORT_USAGE)),
                    'j' | 'e' => {
                        // The rest of the word is the value, as in `-j8`.
                        let rest = flags.as_str();
                        let inline = (!rest.is_empty()).then(|| rest.to_string());
                        let name = if c == 'j' { "jobs" } else { "ssh" };
                        let flag = format!("-{c}");
                        let value = args.value(&flag, inline)?;
                        set(&mut cfg, &flag, name, &value)?;
                        break;
                    }
                    // `-delete`, or a letter that means nothing.
                    _ if arg.len() > 3 => return Err(unknown_option(&arg)),
                    _ => return Err(unknown_option(&format!("-{c}"))),
                }
            }
        } else {
            positional.push(arg);
        }
    }
    output.dry_run = cfg.options.dry_run;
    output.json = json;
    // To copy a directory with such a name, write ./watch.
    let first = positional.first().map(String::as_str);
    let is_there = |name: &str| std::path::Path::new(name).exists();
    let is_command = |name: &str| first == Some(name) && (positional.len() != 2 || !is_there(name));
    if is_command("clean") {
        let older_than = older_than.unwrap_or(Duration::from_secs(24 * 3600));
        return clean(&positional[1..], cfg, output, older_than);
    }
    if older_than.is_some() {
        return Err(usage("--older-than is for dsync clean", ""));
    }
    if is_command("update") {
        return update(&positional[1..], output);
    }
    if is_command("probe") {
        return probe(&positional[1..], cfg, output, json);
    }
    let watch = is_command("watch");
    if watch {
        positional.remove(0);
        cfg.two_way = !one_way;
    } else if one_way {
        return Err(usage("--one-way is for dsync watch", ""));
    }
    let [src, dst] = &positional[..] else {
        let form = match watch {
            true => "dsync watch A B",
            false => "dsync SRC DST",
        };
        return Err(match &positional[..] {
            [] if !watch => {
                eprint!("{SHORT_USAGE}");
                return Ok(ExitCode::from(2));
            }
            [] => usage("two places are needed", form),
            [one] => usage(
                format!("where to? Only one place was given: {one}"),
                &format!("the form is {form}"),
            ),
            many => usage(
                format!("two places are needed, but there are {}", many.len()),
                &format!("the form is {form}; names with spaces need quotes"),
            ),
        });
    };
    let (quiet, dry_run) = (output.quiet, output.dry_run);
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
        ui::print_json("report", &report.to_json());
    } else if !quiet {
        ui::print_summary(&report, dry_run);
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
        _ => {
            return Err(usage(
                "one or two places are needed",
                "the form is dsync probe SRC [DST]",
            ));
        }
    };
    let ui = ui::Ui::new(output);
    cfg.events = Events::new({
        let ui = ui.clone();
        move |event| ui.event(event)
    });
    let result = dsync::probe(src, dst, &cfg)?;
    match json {
        true => ui::print_json("probe", &result.to_json()),
        false => ui::print_probe(&result),
    }
    Ok(match result.fastest() {
        Some(_) => ExitCode::SUCCESS,
        None => ExitCode::from(1),
    })
}

fn clean(
    places: &[String],
    mut cfg: Config,
    output: ui::Output,
    older_than: Duration,
) -> Result<ExitCode> {
    let [place] = places else {
        return Err(usage(
            "one place is needed",
            "the form is dsync clean PLACE",
        ));
    };
    let (quiet, dry_run, json) = (output.quiet, output.dry_run, output.json);
    let ui = ui::Ui::new(output);
    cfg.events = Events::new({
        let ui = ui.clone();
        move |event| ui.event(event)
    });
    let result = dsync::clean(place, older_than, &cfg)?;
    if json {
        ui::print_json("cleaned", &result.to_json());
    } else if !quiet {
        ui::print_cleaned(&result, dry_run);
    }
    Ok(match result.failed.is_empty() {
        true => ExitCode::SUCCESS,
        false => ExitCode::from(23),
    })
}

fn update(version: &[String], output: ui::Output) -> Result<ExitCode> {
    if version.len() > 1 {
        let hint = "the form is dsync update [X.Y.Z]";
        return Err(usage("only one version can be installed", hint));
    }
    let (quiet, dry_run, json) = (output.quiet, output.dry_run, output.json);
    let progress = output.progress;
    let ui = ui::Ui::new(output);
    let events = Events::new({
        let ui = ui.clone();
        move |event| {
            // The files it downloads are of no interest.
            if matches!(event, Event::Progress(_) | Event::Warning(_)) {
                ui.event(event);
            }
        }
    });
    let wanted = version.first().map(String::as_str);
    let result = update::update(wanted, dry_run, progress, events);
    ui.finish();
    let Some(result) = result? else {
        return Ok(ExitCode::from(130));
    };
    if json {
        ui::print_json("update", &result.to_json());
    } else if !quiet {
        ui::print_update(&result);
    }
    Ok(ExitCode::SUCCESS)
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
            "--port" => set(&mut cfg, "--port", "port", &args.value("--port", None)?)?,
            "--cc" => set(&mut cfg, "--cc", "cc", &args.value("--cc", None)?)?,
            other => return Err(usage(format!("there is no server option {other}"), "")),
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
                    let expected = format!("expected ADDRESS:PORT such as 0.0.0.0:{DEFAULT_PORT}");
                    usage(format!("--listen: {expected}, got {addr}"), "")
                })?;
            }
            "--token" => serve.token = args.value(name, inline)?,
            "--read-only" => serve.read_only = true,
            "--cert-dir" => serve.cert_dir = args.value(name, inline)?.into(),
            "--cc" => {
                let mut cfg = Config::default();
                set(&mut cfg, name, "cc", &args.value(name, inline)?)?;
                serve.congestion = cfg.congestion;
            }
            "-v" | "--verbose" => verbose = true,
            "-h" | "--help" => return Ok(print_help(SERVE_USAGE)),
            other => {
                return Err(usage(
                    format!("dsync serve has no option {other}"),
                    "dsync serve --help lists all options",
                ));
            }
        }
    }
    serve.root = root
        .ok_or_else(|| usage("which directory to serve?", "add --root DIR"))?
        .into();
    if serve.token.is_empty() {
        return Err(usage(
            "a token is needed, which clients have to know",
            "set DSYNC_TOKEN or add --token TOKEN",
        ));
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suggests_options() {
        let hint = |arg: &str| unknown_option(arg).hint.unwrap();
        assert_eq!(hint("--delte"), "did you mean --delete?");
        assert_eq!(hint("--exlude"), "did you mean --exclude?");
        assert_eq!(hint("-dry-run"), "did you mean --dry-run?");
        assert_eq!(hint("--quite-another"), "dsync --help lists all options");
    }

    #[test]
    fn knows_its_settings() {
        for (name, setting) in WITH_VALUE {
            let e = Config::default().set(setting, "\0").err();
            let unknown = e.is_some_and(|e| e.to_string().contains("unknown option"));
            assert!(!unknown, "{name}");
            assert!(
                USAGE.contains(&format!("--{name}"))
                    || *name == "after"
                    || *name == "exclude-regex"
            );
        }
        assert!(USAGE.contains("--older-than TIME"));
        for name in SWITCHES {
            let always_on = ["archive", "recursive", "times", "compress"].contains(name);
            assert!(always_on || USAGE.contains(&format!("--{name}")), "{name}");
        }
    }
}
