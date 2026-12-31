# Rust library

```sh
cargo add dsync-core
```

The package is `dsync-core`, the crate you import is `dsync`:

```rust
use dsync::{Config, Event, Events};

fn main() -> Result<(), dsync::Error> {
    let mut cfg = Config::default();
    cfg.options.delete = true;
    cfg.set("exclude", "*.tmp")?;
    cfg.set("since", "7d")?;
    cfg.events = Events::new(|event| match event {
        Event::Warning(message) => eprintln!("{message}"),
        Event::File(path) => println!("{path}"),
        _ => {}
    });

    let report = dsync::sync("data/", "backup@host:/srv/data", &cfg)?;
    println!("{} files updated", report.receiver.files_transferred);
    if report.errors() > 0 {
        eprintln!("{} files failed", report.errors());
    }
    Ok(())
}
```

* `sync` blocks and brings its own runtime. In async code use `sync_async` on
  a Tokio runtime with I/O and time enabled. It can be [stopped](#stopping) at any time.
* The library never prints. Install an `Events` handler to see warnings,
  transferred and deleted paths, and progress (`cfg.progress = true`).
* A transfer in which some files failed is `Ok`: check `Report::errors()`, and
  `Report::failed` for [the reasons](#files-that-failed).
* `Error::kind()` tells what sort of error it is, such as `ErrorKind::NotFound`, and
  `Error::hint()` what may help. `ErrorKind::as_str()` gives the
  [names](automation.md#errors) that the command uses.
* `Config::set("jobs", "4")` sets options by the name of the command-line
  flag, for settings that come from a file or a form.
* `watch` and `watch_async` keep two directories [the same](cli.md#both-directions),
  in both directions with `cfg.two_way = true`. They return only if something
  fails for good, or if they are [stopped](#stopping).
* `list` and `remove` (and `list_async`, `remove_async`) look after the files at
  [one place](#files-at-one-place).
* `clean` and `clean_async` remove [what interrupted transfers have left](#leftovers).
* `probe` and `probe_async` measure [which way is the fastest](cli.md#which-way-is-the-fastest).
* `serve` and `serve_async` run the [daemon](cli.md#daemon) in your process.

## Stopping

```rust
let cfg = Config::default();
let cancel = cfg.cancel.clone();
let transfer = tokio::spawn(async move { dsync::sync_async("data/", "host:data", &cfg).await });
// Later, from anywhere:
cancel.cancel();
let result = transfer.await?; // an error of the kind ErrorKind::Cancelled
```

When the call returns, nothing of it is running any more: no task, no thread, no `ssh`,
and its temporary files are gone, except [those that can be continued](#leftovers). That
is usually a matter of milliseconds. If a disk or a server does not answer, it takes up to
80 seconds.

* Dropping the future, as `tokio::time::timeout` and `select!` do, stops the same things
  in the same way. They end in the background then, so you cannot tell when, and the
  runtime has to live on for that long. Prefer `cancel` if you want to start the same
  transfer again or end the program.
* Clones of a `Config` have the same `cancel`. Once used, it stays cancelled, so
  assign a new `Cancel::new()` before the next transfer.
* This is the same for `watch`, `list`, `remove`, `clean` and `probe`.

## Leftovers

What has arrived of a large file stays after an interruption, for the next transfer of this
file. [Where that is](cli.md#after-an-interruption), and that it **costs money in S3**,
matters if there is no next one, as with backups that have a new name each time:

```rust
cfg.options.resume = false;

let day = std::time::Duration::from_secs(24 * 3600);
let cleaned = dsync::clean("s3://bucket/backups", day, &cfg)?;
println!("{} bytes are free again", cleaned.bytes());
```

* Without `options.resume`, nothing stays after an error or when a transfer is stopped.
  After a crash or `kill -9`, something still does.
* `clean` removes that, if nothing was written to it for a day here. It works in
  directories, over SSH, with a daemon and in S3. A transfer that is
  [still running](cli.md#cleaning) is left alone.
* The result lists what was `removed`, or would be with `dry_run`, and what `failed`.
  `in_use` and `newer` count what was left alone.

## Files that failed

```rust
for file in &report.failed {
    match file.kind {
        ErrorKind::DiskFull => return Err("the disk is full".into()),
        ErrorKind::PermissionDenied => eprintln!("no access to {}", file.path),
        _ => eprintln!("{}: {}", file.path, file.message),
    }
}
```

`Report::errors()` counts all of them. `Report::failed` has at most 10,000 from each side,
and none from the other side if that is older than 0.6.

## Some files only

```rust
cfg.options.files = Some(vec!["2026/12/db.tar".into(), "config".into()]);
dsync::sync("s3://bucket/backups", "restored", &cfg)?;
```

This copies only these files and directories, as
[`--files-from`](cli.md#from-a-list) does. One that is not there is in `Report::failed`,
with the kind `NotFound`.

## Files at one place

`options.delete` makes the destination the same as the source. `options.backup_dir` and
`options.max_delete` [protect](cli.md#not-losing-anything) what is there. To keep more there
than here, copy without it, and remove what is too old yourself:

```rust
let place = "s3://bucket/backups";
let mut backups = dsync::list(place, &cfg)?;
backups.sort_by_key(|entry| std::cmp::Reverse(entry.mtime));
let old: Vec<_> = backups.into_iter().skip(30).map(|entry| entry.path).collect();
let report = dsync::remove(place, &old, &cfg)?;
```

* The place is a local directory, `[user@]host:path`, `dsync://host/path` or
  `s3://bucket/path`. On the other side, dsync 0.4.3 or later is needed.
* `list` returns all files, also those in directories below, with `path`, `size` and
  `mtime`. The time is that of the original file, also in S3. Filters such as
  `exclude` and `since` apply.
* `remove` takes paths as `list` returns them. A file that is not there is no error,
  and with `dry-run`, nothing is removed. If some files cannot be removed, the
  others are: check `Report::errors()`.
* Directories stay, even if they are empty.
* If the directory does not exist, that is an error of the kind `NotFound`. S3 has no
  directories, so the list is empty there.

## Locations

Locations may also be in [S3](cli.md#s3) or on a [web or FTP server](cli.md#downloads).

For `[user@]host:path` locations the remote host needs the `dsync` command and
this one an `ssh` client.
