# Changelog

Versions follow [Semantic Versioning](https://semver.org). From 0.2.0 on,
different versions work together.

## 0.6.1

Works together with 0.2.0 and later on the other side.

* **`dsync update`** downloads the latest release, checks its SHA-256 and replaces the
  program that runs. `dsync update -n` only tells whether there is a newer one, and
  `dsync update 0.6.1` installs this version. dsync never looks for updates by itself.

## 0.6.0

Works together with 0.2.0 and later on the other side. What is new needs 0.6.0 there, too,
if the other side has to do it.

* **`dsync clean PLACE`** removes what interrupted transfers have left: hidden
  `.dsync-part` files in directories, and unfinished uploads in S3, which cost money but are
  in no listing. It leaves running transfers alone, and by default everything that was
  written to in the last day. In the library, this is `clean`.
* **`--no-resume`** leaves nothing behind after an error or Ctrl-C, for files that have a
  new name each time. In the library, this is `resume` in `Options`.
* **`--files-from FILE`** copies only the files and directories in a list, in every
  direction. In the library, this is `files` in `Options`.
* **The library can be stopped**, with `Config::cancel` or by dropping the future. Nothing
  goes on in the background any more: when a cancelled call returns, all of its work has
  ended and its temporary files are gone.
* **The reason for each file that failed** is in `Report::failed` and in the JSON report,
  with the same codes as other errors. So a full disk can be told from missing
  permissions.
* The documentation tells [what stays after an
  interruption](docs/cli.md#after-an-interruption), and which rule makes S3 remove
  unfinished uploads by itself.
* Warnings about the source were shown twice when copying between two directories or to
  another computer.
* If the source could not be read at all, the reason was sometimes replaced by "expected
  file list from sender".
* Rust: `Config`, `Options` and `Report` have new fields, and `ErrorKind` has `Cancelled`.

## 0.5.1

Works together with 0.2.0 and later on the other side. The gain is largest if both sides
have 0.5.1.

* **Less processor time** between two dsyncs, at the same speed or a higher one: about a
  third less for data that does not compress, half for CSV files, and 60 % for many small
  files, which also arrive sooner. See [the comparison](docs/benchmarks.md#051-and-050).
* **Less memory**: large downloads from S3 take 50 MB instead of 130 MB, and a sender of
  data that does not compress 50 MB instead of 70 MB.
* The usual compression level tries whether level 1 is about as good as 3 for a kind of
  file, and then uses that. For CSV files it is both faster and smaller. Any other
  `--compress-level` is used as given.
* The boundaries of chunks in large files are found faster, and are the same as before.

## 0.5.0

Works together with 0.2.0 and later on the other side. An older dsync that would have to
limit or keep something itself is refused with a message.

* **`--backup-dir DIR`** keeps the old versions of files that are replaced or deleted,
  in a directory inside of the destination or elsewhere. Also for S3, in both directions
  and with `watch`.
* **`--max-delete N`** deletes nothing if it would be more files than that. `--two-way`
  and `watch` stop before they change anything then.
* **`--bwlimit 20M`** leaves something of the line for others. For all kinds of
  transfers, all connections together.
* The library has the same as `backup_dir`, `max_delete` and `bwlimit` in `Options`.

## 0.4.3

Works together with 0.2.0 and later on the other side. `list` and `remove` need 0.4.3
there.

* Rust: **`list`** tells which files there are at a place, with size and modification
  time, and **`remove`** deletes some of them and leaves all others alone. Both work
  with local directories, over SSH, with a daemon and with S3. So backups can be
  thinned out at each place in its own way, which `delete` cannot do: it makes the
  destination the same as the source.

## 0.4.2

Works together with 0.2.0 and later on the other side.

* A changed large file is uploaded to S3 faster again: the storage copies up to 128 of
  the parts that did not change at the same time. 0.4.1 had it copy only 32. A changed
  video of 1 GiB took 2.5 s instead of 3.8 s.

## 0.4.1

Works together with 0.2.0 and later on the other side.

* **S3 is faster**, above all with many small files: up to 256 requests at the same
  time, and connections that are open before they are needed. Long listings are read in
  several places at once.
* From one storage to another, data is passed on as it arrives, instead of part by part.
* A part of an upload that is stuck on a slow connection is sent again over a faster
  one.
* Uploads to S3 read files while sending them, so they need less memory. Downloads are
  no longer read once more to check them.
* Uploads to S3 over very slow lines no longer time out.
* `--connections` goes up to 256 for S3 and downloads.
* A download from the web or from S3 that an older version has begun starts over.

## 0.4.0

Works together with 0.2.0 and 0.3.0 on the other side. The new filters need 0.4.0 on
both.

* **By time**: `--since 7d` copies only files created or modified in the last week,
  `--before 2026-12-31` only those not touched since then. `--time` chooses between
  the two times. Also for S3, web and FTP servers.
* **`--ignore-regex`** leaves out paths by a regular expression. `--ignore` and
  `--ignore-path` are new names for `--exclude`.
* **Logging in with options**: `--s3-access-key` and `--s3-secret-key` for S3,
  `--user` and `--bearer` for web and FTP servers.
* **Errors** say what is wrong, where, and what may help. A mistyped option gets a
  suggestion, and usage errors always end with status 2.
* **For scripts and agents**: with `--json`, everything on stdout is JSON, one event
  per line, including errors with a code that does not change. See
  [Scripts and agents](https://dsync.stegailo.com/docs/automation/).
* A new progress line with the time left, colors for errors and warnings, a short
  `-h` and a complete `--help`.
* A directory in the place of a file no longer stops the whole transfer. With `-n`,
  the summary counts what would be done.
* `--delete` keeps files that are excluded even if the directory around them is gone
  in the source.
* Rust: `Error::kind()` and `Error::hint()`. C: `dsync_last_error_code()`,
  `dsync_last_error_hint()`, and `files_ignored` in `dsync_report`.

## 0.3.0

Works together with 0.2.0 on the other side. `watch`, `probe` and `--two-way`
need 0.3.0 on both.

* **`dsync watch A B`** keeps two directories the same until Ctrl-C, in both
  directions, also with a remote one. Changes arrive within milliseconds, and it
  connects again after the connection broke. `--two-way` does the same once.
* **S3**: `dsync ./photos/ s3://bucket/photos/` and back, with AWS and everything
  that speaks its protocol. Only the changed parts of large files are transferred.
  Also from bucket to bucket, in one direction or both.
* **Downloads** from web and FTP servers over many connections, with `--digest`
  to check them.
* **`dsync probe`** measures every way to a place: UDP, TCP and SSH, or HTTP/1.1, 2
  and 3. Long downloads try the versions of HTTP by themselves and stay with the
  fastest.
* Large files continue after an interruption, and dsync connects again if the
  connection breaks.
* Creation times and the attributes *hidden*, *system* and *read-only* are copied
  between Windows computers.
* After Ctrl-C, temporary files are deleted.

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
