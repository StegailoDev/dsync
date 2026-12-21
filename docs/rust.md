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
    cfg.options.excludes.push("*.tmp".into());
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
* `Config::set("jobs", "4")` sets options by the name of the command-line
  flag, for settings that come from a file or a form.
* `serve` and `serve_async` run the [daemon](cli.md#daemon) in your process.

For `[user@]host:path` locations the remote host needs the `dsync` command and
this one an `ssh` client.
