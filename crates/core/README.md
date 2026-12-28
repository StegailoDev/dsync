# dsync-core

The library behind [dsync](https://github.com/StegailoDev/dsync): file
synchronization over QUIC that sends only what changed. Works between local
paths, over SSH, with a dsync daemon and with S3, downloads from web and FTP
servers, and can keep two directories the same.

```rust,no_run
let cfg = dsync::Config::default();
let report = dsync::sync("data/", "backup@host:/srv/data", &cfg)?;
println!("{} files updated", report.receiver.files_transferred);
# Ok::<(), dsync::Error>(())
```

The package is `dsync-core`, the crate you import is `dsync`. For SSH
locations the remote host needs the `dsync` command, from the package
[`dsync-cli`](https://crates.io/crates/dsync-cli).

License: MIT
