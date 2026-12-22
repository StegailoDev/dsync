# Command line

```
dsync [OPTIONS] SRC DST
dsync serve --root DIR [OPTIONS]
```

## Locations

| location | meaning |
|---|---|
| `path` | local file or directory |
| `[user@]host:path` | remote over SSH, using your SSH configuration |
| `dsync://host[:port]/path` | remote [daemon](#daemon), port 7444 by default |

At most one side may be remote.

## What to copy

| option | effect |
|---|---|
| `-n`, `--dry-run` | list what would be transferred and deleted, change nothing |
| `-c`, `--checksum` | compare contents instead of size and modification time |
| `--delete` | delete destination entries that are missing from the source |
| `--exclude PATTERN` | leave matching paths alone on both sides; repeatable |
| `-W`, `--whole-file` | never use delta transfer |
| `--no-perms` | do not copy permission bits |
| `--fsync` | flush every file to disk before installing it |

`--delete` does nothing if part of the source could not be read: a directory
that dsync cannot list is not a directory that is gone.

`-n` together with `-c` lists every file whose contents would have to be
compared, because the comparison itself is skipped.

### Exclude patterns

* `*` matches anything but `/`, `**` also matches `/`, `?` matches one
  character.
* A pattern without `/` matches names at any depth: `*.tmp`.
* A pattern with `/` matches the path from the top of the tree:
  `docs/**/draft?.md`, `/build`.
* A trailing `/` matches directories only: `node_modules/`.

## Output

| option | effect |
|---|---|
| `-P`, `--progress` | show progress |
| `-v`, `--verbose` | list transferred and deleted files and how it connected |
| `-q`, `--quiet` | print nothing but errors |
| `--json` | print the final report as one line of JSON on stdout |

Exit status: `0` success, `1` failure, `2` usage error, `23` finished but some
files failed.

## Transfer

| option | effect |
|---|---|
| `--compress-level N` | zstd level, default 3; `0` or `--no-compress` disables |
| `-j N`, `--jobs N` | files and segments in flight, default 8 |
| `--connections N` | parallel connections, default 4; [twice as many](how-it-works.md#several-connections) over TCP |
| `--cc cubic\|bbr` | congestion controller of direct connections |

Compression turns itself off for data that does not compress, so there is
rarely a reason to disable it.

## Remote over SSH

| option | effect |
|---|---|
| `-e CMD`, `--ssh CMD` | SSH command, for example `-e "ssh -p 2222"` |
| `--remote-dsync PATH` | the dsync program on the remote host |
| `--port N[-M]` | UDP and TCP port, or range of ports, for the remote side; by default the first free one of 7444–7459 |
| `--transport auto` | UDP if it connects, else through SSH; long transfers [move to TCP or SSH](how-it-works.md#connecting) if that is faster (default) |
| `--transport direct` | UDP only |
| `--transport tcp` | TCP only |
| `--transport ssh` | always through SSH |

Transfers may open additional SSH sessions. These never ask for a password:
without a key or a control master the transfer simply continues on the
connections it has.

## Daemon

A daemon serves one directory without SSH:

```sh
DSYNC_TOKEN=secret dsync serve --root /srv/data
DSYNC_TOKEN=secret dsync dsync://server/reports/ ./reports/
```

| option | effect |
|---|---|
| `--root DIR` | the directory; clients see nothing outside it |
| `--listen ADDR` | UDP address, default `0.0.0.0:7444` |
| `--token TOKEN` | secret that clients must present; prefer `DSYNC_TOKEN` |
| `--read-only` | refuse uploads |
| `--cert-dir DIR` | where the server certificate is kept |

The client trusts a server's certificate the first time it connects and
refuses if it changes later, like SSH does. To check it the first time too,
pass the fingerprint that the daemon prints: `--fingerprint HEX`.

## What is preserved

Contents, modification times, creation times (on Windows), permission bits and
symlinks (on Unix), empty directories.

Not preserved: owners, ACLs, extended attributes, hard links, and names that
are not valid UTF-8. On Windows, symlinks and junctions are skipped with a
warning.
