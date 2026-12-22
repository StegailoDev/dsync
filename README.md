# dsync

[![crates.io](https://img.shields.io/crates/v/dsync-cli.svg)](https://crates.io/crates/dsync-cli)
[![docs.rs](https://img.shields.io/docsrs/dsync-core)](https://docs.rs/dsync-core)

Copies files and directory trees to another machine, and next time sends only
what changed. Used like rsync, but it runs over several QUIC connections at
once, which makes a large difference on long-distance links.

```sh
dsync -P ./dataset/ user@server:/srv/dataset/   # push
dsync user@server:/srv/logs/ ./logs/            # pull
dsync --delete ./site/ user@server:/www/        # mirror
```

Uploading 1 GiB from a Windows PC to a Linux server over the internet:

| | one video file | the video, changed | 1000 CSV files | the CSVs, changed |
|---|---|---|---|---|
| **dsync** | **15 s** | 3.8 s | **6.8 s** | **2.3 s** |
| rsync | 53 s | 3.9 s | 53 s | 2.9 s |
| rsync `-z` (zstd) | 52 s | 3.8 s | 19 s | 2.7 s |
| rclone (sftp) | 57 s | 55 s | 372 s | 72 s |
| mutagen | 54 s | 13 s | 71 s | 5.2 s |

Medians of three runs, on one network. For small changes rsync is about as good,
and it uses less memory: see [all results](docs/benchmarks.md), including
downloads.

* **No setup.** It starts its other half over SSH. If UDP is blocked or slow,
  it uses TCP or SSH connections instead.
* **Verified.** Every file is checked with BLAKE3 before it replaces the old
  one, in a single step.
* **Small changes stay small,** even when they shift the rest of a file.
* **Native on Windows and Linux,** as one binary of 3 to 4 MB.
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
or build it with `cargo install dsync-cli`.

Install it on the remote machine as well.

## Documentation

* [Getting started](docs/getting-started.md)
* [Command line](docs/cli.md)
* [Rust library](docs/rust.md)
* [C library](docs/c.md)
* [How it works](docs/how-it-works.md)
* [Benchmarks](docs/benchmarks.md)

The same pages are on the [website](https://dsync.stegailo.com/).

dsync copies one way, and does not preserve owners, ACLs, extended attributes
or hard links. It is young: until 1.0, use the same version on both ends. If
the versions do not fit together, dsync says so and copies nothing.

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
