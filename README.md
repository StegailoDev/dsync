# dsync

[![crates.io](https://img.shields.io/crates/v/dsync-cli.svg)](https://crates.io/crates/dsync-cli)
[![docs.rs](https://img.shields.io/docsrs/dsync-core)](https://docs.rs/dsync-core)

Copies files and directory trees to another machine or to S3, and next time sends
only what changed. Used like rsync, but it runs over several QUIC connections at
once, which makes a large difference on long-distance links.

```sh
dsync -P ./dataset/ user@server:/srv/dataset/   # push
dsync user@server:/srv/logs/ ./logs/            # pull
dsync --delete ./site/ user@server:/www/        # mirror
dsync --since 7d ./photos/ user@nas:photos/     # only what is new this week
dsync watch ./project/ user@server:project/     # keep both the same
dsync ./photos/ s3://bucket/photos/             # to S3, or from it
dsync https://example.com/image.iso .           # download over 10 connections
dsync probe user@server:                        # which way is the fastest?
dsync clean s3://bucket/backups/                # remove unfinished uploads
```

Uploading 1 GiB from a Windows PC to a Linux server over the internet:

| | one video file | the video, changed | 1000 CSV files | the CSVs, changed |
|---|---|---|---|---|
| **dsync** | **15 s** | 3.8 s | **6.8 s** | **2.3 s** |
| rsync | 53 s | 3.9 s | 53 s | 2.9 s |
| rsync `-z` (zstd) | 52 s | 3.8 s | 19 s | 2.7 s |
| rclone (sftp) | 57 s | 55 s | 372 s | 72 s |
| mutagen | 54 s | 13 s | 71 s | 5.2 s |

The same data to an S3 bucket, over a line of 1 Gbit/s:

| | video, new | video, changed | CSV, new | CSV, changed |
|---|---|---|---|---|
| **dsync** | **10.7 s** | **2.6 s** | **9.8 s** | **2.4 s** |
| aws s3 sync | 12.9 s | 12.7 s | 38.7 s | 6.3 s |
| aws s3 sync, CRT | 10.9 s | 11.1 s | 14.7 s | 4.2 s |
| s5cmd | 14.3 s | 13.1 s | 11.1 s | 3.0 s |
| rclone | 36.8 s | 38.0 s | 117.7 s | 22.1 s |

Medians of three runs, on one network each. For small changes rsync is about as good,
and it uses less memory: see [all results](docs/benchmarks.md), including
downloads.

* **No setup.** It starts its other half over SSH. If UDP is blocked or slow,
  it uses TCP or SSH connections instead.
* **Verified.** Every file is checked with BLAKE3 before it replaces the old
  one, in a single step.
* **Continues** after an interruption, and connects again if the connection breaks.
* **Small changes stay small,** even when they shift the rest of a file.
* **Nothing lost by mistake**: `--backup-dir` keeps what is replaced or deleted, and
  `--max-delete` stops a mirror from deleting too much.
* **Native on Windows and Linux,** as one binary of about 6 MB.
* **For scripts and agents**: [JSON events, stable error codes, hints](docs/automation.md).
* **Embeddable**, as a [Rust crate](docs/rust.md) or a [C library](docs/c.md).

## Install

Linux:

```sh
curl -fsSL https://dsync.stegailo.com/install.sh | sh
```

Windows, in PowerShell:

```powershell
irm https://dsync.stegailo.com/install.ps1 | iex
```

Or download any version from the [releases page](https://dsync.stegailo.com/releases/),
or build it with `cargo install dsync-cli`. Later, `dsync update` installs the latest
version.

Install it on the remote machine as well. S3 and downloads do not need that.

## Documentation

* [Getting started](docs/getting-started.md)
* [Command line](docs/cli.md)
* [Scripts and agents](docs/automation.md)
* [Rust library](docs/rust.md)
* [C library](docs/c.md)
* [How it works](docs/how-it-works.md)
* [Benchmarks](docs/benchmarks.md)

The same pages are on the [website](https://dsync.stegailo.com/).

dsync does not preserve owners, ACLs, extended attributes or hard links. Versions
from 0.2 on work together; what only one side knows is refused with a message.

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets
```

| directory | contents |
|---|---|
| `crates/core` | the library, package `dsync-core` |
| `crates/cli` | the `dsync` command, package `dsync-cli` |
| `crates/ffi` | the C library |
| `docs`, `site` | documentation, and the website made from it |
| `bench` | benchmark scripts and raw results |

[RELEASING.md](RELEASING.md) describes how a release is made.

## License

[MIT](LICENSE)
