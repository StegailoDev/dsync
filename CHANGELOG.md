# Changelog

Versions follow [Semantic Versioning](https://semver.org). Before 1.0, both
ends of a transfer should run the same version.

## 0.1.0

First release.

* One-way sync of files and trees between local paths, over SSH, and with a
  `dsync serve` daemon.
* Several QUIC connections per transfer, over UDP or through SSH.
* Delta transfer with content-defined chunks, zstd compression, BLAKE3
  verification, atomic replacement.
* The `dsync` command, the Rust crate `dsync-core`, and a C library.
