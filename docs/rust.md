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
  a Tokio runtime with I/O and time enabled, and let it run to completion.
* The library never prints. Install an `Events` handler to see warnings,
  transferred and deleted paths, and progress (`cfg.progress = true`).
* A transfer in which some files failed is `Ok`: check `Report::errors()`.
* `Error::kind()` tells what sort of error it is, such as `ErrorKind::NotFound`, and
  `Error::hint()` what may help. `ErrorKind::as_str()` gives the
  [names](automation.md#errors) that the command uses.
* `Config::set("jobs", "4")` sets options by the name of the command-line
  flag, for settings that come from a file or a form.
* `watch` and `watch_async` keep two directories [the same](cli.md#both-directions),
  in both directions with `cfg.two_way = true`. They return only if something
  fails for good; to stop earlier, drop the future of `watch_async`.
* `list` and `remove` (and `list_async`, `remove_async`) look after the files at
  [one place](#files-at-one-place).
* `probe` and `probe_async` measure [which way is the fastest](cli.md#which-way-is-the-fastest).
* `serve` and `serve_async` run the [daemon](cli.md#daemon) in your process.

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
