# Changelog

Versions follow [Semantic Versioning](https://semver.org). Before 1.0, both
ends of a transfer should run the same version.

## 0.2.0

Both ends need this version: 0.1.0 does not understand it, and the other way
round. dsync now says so instead of failing in some other way.

* Long transfers over UDP try TCP or SSH connections too and stay on whichever
  is faster. Before, a network that slows UDP down made dsync slow.
* New `--transport tcp`: QUIC in TCP connections to the same port number, for
  networks that block or slow down UDP. Needs less memory than SSH sessions.
* Through SSH, twice as many sessions if the other side is far away.
* Large files that changed: both sides read, compare and write at the same
  time instead of one after the other.
* Less memory, above all on the server.
* If one side disappears, the other one stops at once, and the server removes
  its temporary files. Before, dsync could wait for minutes.
* Transfers no longer wait at the end, up to 10 seconds in bad cases.
* **Security**: additional SSH sessions got the session's token on the command
  line, where other users of the server could see it. It now goes through SSH's
  standard input.

## 0.1.0

First release.

* One-way sync of files and trees between local paths, over SSH, and with a
  `dsync serve` daemon.
* Several QUIC connections per transfer, over UDP or through SSH.
* Delta transfer with content-defined chunks, zstd compression, BLAKE3
  verification, atomic replacement.
* The `dsync` command, the Rust crate `dsync-core`, and a C library.
