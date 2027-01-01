# Command line

```
dsync [OPTIONS] SRC DST              copy
dsync watch [OPTIONS] A B            keep both the same until Ctrl-C
dsync probe [OPTIONS] SRC [DST]      measure which way is the fastest
dsync clean [OPTIONS] PLACE          remove what interrupted transfers have left
dsync update [-n] [X.Y.Z]            install the latest or another version of dsync
dsync serve --root DIR [OPTIONS]     run a daemon
```

`dsync -h` shows what is often used, `dsync --help` everything.

## Places

| place | meaning |
|---|---|
| `path` | local file or directory |
| `[user@]host:path` | remote over SSH, using your SSH configuration |
| `dsync://host[:port]/path` | remote [daemon](#daemon), port 7444 by default |
| `s3://bucket/path` | [S3](#s3) and everything that speaks its protocol |
| `http://…`, `https://…` | [a file on a web server](#downloads), only as `SRC` |
| `ftp://[user:password@]host/path` | a file or directory on an FTP server, only as `SRC` |

One of the two must be local, except from S3 to S3.

## What to copy

| option | effect |
|---|---|
| `-n`, `--dry-run` | list what would be transferred and deleted, change nothing |
| `-c`, `--checksum` | compare contents instead of size and modification time |
| `--delete` | delete destination entries that are missing from the source |
| `--max-delete N` | if more files than `N` [would be deleted](#not-losing-anything), delete none |
| `--backup-dir DIR` | keep [what is replaced or deleted](#not-losing-anything) in `DIR` |
| `--files-from FILE` | only the files and directories [in this list](#from-a-list) |
| `--ignore PATTERN` | leave [matching paths](#which-files) alone; repeatable |
| `--ignore-regex REGEX` | the same with a regular expression; repeatable |
| `--since TIME` | only files created or modified [since then](#by-time) |
| `--before TIME` | only files neither created nor modified since then |
| `--time modified\|created\|either` | what `--since` and `--before` look at; default `either` |
| `-W`, `--whole-file` | never use delta transfer |
| `--no-perms` | do not copy permission bits |
| `--fsync` | flush every file to disk before installing it |

`--delete` does nothing if part of the source could not be read: a directory
that dsync cannot list is not a directory that is gone.

`-n` together with `-c` lists every file whose contents would have to be
compared, because the comparison itself is skipped.

## Not losing anything

```sh
# Old versions go to .old in the destination, by day
dsync --delete --backup-dir .old/$(date +%F) ./work/ user@server:work/

# An empty or wrong source does no harm
dsync --delete --max-delete 100 ./work/ user@server:work/
```

`--backup-dir DIR` moves files that are replaced or deleted to `DIR`, where they have
the same path as before. If a file cannot be kept, it is not replaced or deleted
either, and reported.

* `DIR` is on the side of the destination. A name such as `.old` is inside of it, and
  dsync leaves this directory alone: it is not copied from the source, and nothing in it
  is deleted. With `.old/monday`, that is true for all of `.old`, because its name begins
  with a dot. With `old/monday`, it is only true for `old/monday`.
* **This only holds for runs with `--backup-dir`.** Without it, `.old` is a directory like
  any other: `--delete` removes it with all old versions, because the source has no such
  directory, and copying the destination back copies them, too. Add `--ignore /.old/` to
  these runs, or keep the old versions outside of the destination.
* A path such as `/srv/old` or `../old` is somewhere else and must not overlap with the
  destination. With a [daemon](#daemon), `/old` starts at its root, and in S3 at the
  bucket. On another disk, or without hard links, files are copied there.
* An older version with the same path in `DIR` is overwritten, so use another name for
  every run whose versions you want to keep. dsync never cleans up there.
* With `--two-way` and `watch`, each side keeps its own old files. In both directions,
  `DIR` has to be inside. Files that are only moved are not kept.

`--max-delete N` counts files, also those in directories that would be deleted. If there
are more than `N`, everything is copied, but nothing is deleted, and the exit status is
`23`. That is also what `-n` reports; without `--max-delete`, it lists the files. With
`--two-way` and `watch`, dsync stops before it changes anything if more than `N` files
would be deleted on one side at once. Files that have to make way for a directory count as
well, and so does what is in a directory that has to make way for a file.

## Which files

```sh
dsync --ignore node_modules/ --ignore '*.log' ./work/ user@server:work/
dsync --ignore-regex '\.(tmp|bak)$' ./work/ user@server:work/

# What is new this week
dsync --since 7d ./photos/ s3://bucket/photos/

# What nobody has touched since December
dsync --before 2026-12-01 ./photos/ user@nas:photos/
```

What is left out is never deleted at the destination, not even with `--delete`. A file
has to pass all of these options.

### From a list

```sh
printf '%s\n' 2026/12/db.tar config/ | dsync --files-from - user@server:backups ./restored/
```

`--files-from FILE` copies only what is listed in `FILE`, or in the standard input with
`-`. Each line is one path, which starts in `SRC`: a file, or a directory with everything
in it. Empty lines are skipped.

* The files keep their paths, so `2026/12/db.tar` becomes `restored/2026/12/db.tar`.
* `SRC` has to be a directory. Its own name is never added, with or without a `/` at its
  end.
* For a path that does not exist there is a warning, and the exit status is `23`. All
  others are copied.
* Only the directories in the list are read. In S3, a few files out of very many are
  asked for one by one instead of listing the bucket.
* `--ignore`, `--since` and the like apply as well. `--delete`, `--two-way` and `watch`
  do not go together with it, and web servers have no directories.

### By name

`--ignore PATTERN`, also spelled `--ignore-path` or `--exclude`:

* `*` matches anything but `/`, `**` also matches `/`, `?` matches one
  character.
* A pattern without `/` matches names at any depth: `*.tmp`.
* A pattern with `/` matches the path from the top of the tree:
  `docs/**/draft?.md`, `/build`.
* A trailing `/` matches directories only: `node_modules/`.

`--ignore-regex REGEX`, also spelled `--exclude-regex`, looks for a regular
expression anywhere in the path from the top of the tree, such as
`docs/old/draft.md`. The path of a directory ends with `/`. Use `^` and `$` for the
whole path, and `(?i)` to ignore case.

If a directory is ignored, so is everything in it.

### By time

`TIME` is one of these:

| | |
|---|---|
| `30m`, `12h`, `7d`, `2w`, `1d12h` | so long ago |
| `today`, `yesterday`, `now` | the beginning of the day, or this moment |
| `2026-12-31`, `2026-12-31T18:30` | local time |
| `2026-12-31T18:30Z`, `…+03:00` | UTC or another time zone |
| `@1798675200` | seconds since 1970 |

`--since` and `--before` together choose a period. By default, they look at both the
time of the last modification and that of the creation: a file that was copied here
yesterday counts as new, even if it was modified years ago. `--time modified` looks at
the modification only. Where creation times are not known, as on web and FTP servers
or some file systems, only the modification counts.

Directories are created even if all files in them are left out. `watch` and
`--two-way` do not know these two options.

## Output

| option | effect |
|---|---|
| `-P`, `--progress` | show progress |
| `-v`, `--verbose` | list transferred and deleted files and how it connected |
| `-q`, `--quiet` | print nothing but errors |
| `--json` | print nothing but JSON on stdout, see [Scripts and agents](automation.md) |

Exit status: `0` success, `1` failure, `2` usage error, `23` finished but some
files failed, `130` interrupted.

Errors say what went wrong and, if possible, what may help. They are colored in a
terminal, unless `NO_COLOR` is set.

## Transfer

| option | effect |
|---|---|
| `--bwlimit RATE` | send at most this much [per second](#using-only-a-part-of-the-line) |
| `--compress-level N` | zstd level, default 3, or 1 where that is about as good; `0` or `--no-compress` disables |
| `-j N`, `--jobs N` | files and segments in flight, default 8 |
| `--connections N` | parallel connections, default 4; [twice as many](how-it-works.md#several-connections) over TCP |
| `--cc cubic\|bbr` | congestion controller of direct connections |
| `--no-resume` | [leave nothing behind](#after-an-interruption) after an error or Ctrl-C |
| `--retries N` | attempts to connect again, without any progress in between, after a connection broke; default 5 |

Compression turns itself off for data that does not compress, so there is
rarely a reason to disable it.

If a connection breaks, dsync connects again and goes on.

### Using only a part of the line

```sh
dsync --bwlimit 5M ./videos/ s3://bucket/videos/
```

`--bwlimit` limits the contents of files to so many bytes per second, for all connections
together. `K`, `M` and `G` are the KiB, MiB and GiB that dsync shows; `KB`, `MB` and `GB`
are powers of 1000. `0` means no limit. Lines are often sold in Mbit/s: divide by 8, so
that `--bwlimit 5M` is about 42 Mbit/s.

It applies to everything that is copied, also between two directories on one computer.
In both directions, it applies to each of them. File lists, hashes and the overhead of the
connections come on top, and so does what the storage copies itself from S3 to S3.
`dsync probe` ignores it.

## After an interruption

If dsync is stopped, what has arrived of large files stays, and the same command goes on
with it. Usually that is all there is to know. But **if the file never comes again**, such
as a backup with the date in its name, **nothing removes what is left of it**:

| where | what stays | |
|---|---|---|
| directories, also remote ones | `.NAME.dsync-part` and `.NAME.dsync-log` next to where the file would be, up to the size of the file | hidden on Linux, because of the dot |
| directories, after a crash or `kill -9` | `.NAME.….dsync-tmp`, usually small | the same |
| S3 | an unfinished multipart upload | **costs money** like any other data, but is in no list of files |

This helps:

* `--no-resume` removes everything at once after an error or Ctrl-C, on both sides. The
  next transfer begins again, and so does a large file if the connection to another dsync
  breaks. It does not help if dsync itself has no chance to do anything, as with
  `kill -9` or a power failure.
* `dsync clean` removes what is there already.
* In S3, a [rule for the bucket](#a-rule-for-the-bucket) does the same without dsync.

### Cleaning

```sh
dsync clean -n --older-than 0 s3://bucket/backups/   # what is there?
dsync clean s3://bucket/backups/                     # if older than a day
dsync clean --older-than 7d user@server:/srv/backups
```

`dsync clean PLACE` looks in a directory and all below it, or at everything in S3 whose
name begins with the path. It removes only what the table above lists, never complete
files.

| option | effect |
|---|---|
| `--older-than TIME` | only if nothing was written to it for so long, such as `2h` or `7d`; default `1d`, and `0` for everything |
| `-n`, `--dry-run` | only list it |
| `--ignore PATTERN` | leave files with matching names alone, as [above](#by-name) |
| `-v`, `-q`, `--json` | as [above](#output) |

What a running transfer needs is not touched, and counted as *in use*:

* In directories, dsync sees that on the computer where they are, if the transfer is by
  version 0.6 or later. On network drives, and with older versions, only the time tells:
  do not go below the default there.
* In S3, dsync sees it for uploads that you have started on the same computer. An upload
  from elsewhere counts as in use until an hour after its last part has arrived,
  whatever `--older-than` says. This includes uploads by other programs, which are
  removed as well if they are older. dsync also forgets what it had noted about the
  uploads it removes.

The other side needs dsync 0.6 or later.

### A rule for the bucket

S3 can remove unfinished uploads by itself. That is worth having in every bucket, whatever
program writes to it:

```json
{
  "Rules": [{
    "ID": "remove-unfinished-uploads",
    "Status": "Enabled",
    "Filter": {"Prefix": ""},
    "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}
  }]
}
```

```sh
aws s3api get-bucket-lifecycle-configuration --bucket BUCKET   # are there rules already?
aws s3api put-bucket-lifecycle-configuration --bucket BUCKET \
  --lifecycle-configuration file://rule.json
```

The second command **replaces all rules** of the bucket, so add this one to those that the
first command shows. The days count from the beginning of an upload, so choose more than
the longest one takes. Most other storages know this rule, too, but not all of them.

## Both directions

```sh
dsync --two-way ./notes/ user@server:notes/     # once
dsync watch ./project/ user@server:project/     # until Ctrl-C
```

`--two-way` copies changes and deletions in both directions. dsync remembers
what was the same on both sides, so that it can tell a new file from one that
was deleted on the other side.

`dsync watch` does the same for as long as it runs: both sides watch their
directory, and a change usually arrives a few milliseconds after it was made,
plus the time over the network. If the connection breaks, dsync waits until it
is back and goes on. Files that were moved or renamed are moved on the other
side, too, instead of being copied again.

| option | effect |
|---|---|
| `--one-way` | with `watch`: copy only from `A` to `B`; deletions only with `--delete` |
| `--prefer newer\|src\|dst` | if a file has changed on both sides, copy this version |

Without `--prefer`, a file that has changed on both sides is reported and left
alone. Nothing else is held up by it.

If one side is suddenly empty, dsync stops instead of emptying the other one.
`--delete` says that this is what you want.

Between S3 and a directory only `--one-way` is possible. S3 does not tell what
changes, so `watch` lists it every 30 seconds.

## S3

```sh
dsync ./photos/ s3://bucket/photos/              # upload
dsync --delete s3://bucket/photos/ ./photos/     # download, as a mirror
dsync s3://bucket-a/x/ s3://bucket-b/x/          # from bucket to bucket
```

Every file is one ordinary object with the same path, which other tools can read.
Times, permission bits and a BLAKE3 hash are kept in the object's metadata.

Of a large file that has changed, only the parts that are new are transferred, in
both directions. That works for objects that dsync 0.3 or later has uploaded:
their metadata says what they consist of.

| option | effect |
|---|---|
| `--s3-access-key ID`, `--s3-secret-key KEY` | [keys](#logging-in) |
| `--s3-session-token TOKEN` | goes with temporary keys |
| `--s3-endpoint URL` | storage other than AWS |
| `--s3-region REGION` | region of the bucket |
| `--s3-profile NAME` | section of the AWS configuration files |
| `--s3-source-…` | each of these for `SRC`, if both are in S3 and it differs, such as `--s3-source-access-key` |
| `--ignore-existing` | from S3 to S3: copy only what is missing |
| `--connections N` | requests at the same time, default 64, and 256 for small files |

Without these options, keys and settings come from the same places as those of the
AWS tools: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
`AWS_REGION`, `AWS_ENDPOINT_URL`, `AWS_PROFILE` and the files in `~/.aws`.

From S3 to S3, the storage copies the objects itself if it can. If both sides are
in different storages, the contents go through your computer. `--two-way` works
between buckets as well. Tags, ACLs and storage classes are not copied.

## Downloads

```sh
dsync https://example.com/image.iso .
dsync --digest sha256:9f86d0… https://example.com/image.iso ~/Downloads/
```

A file is loaded over several connections at once, and an interrupted download
continues where it was. Run the command again, and nothing is loaded if the file
has not changed.

| option | effect |
|---|---|
| `--digest NAME:HEX` | fail unless the file has this checksum: `md5`, `sha1`, `sha256`, `sha512` or `blake3` |
| `--user NAME:PASSWORD` | [log in](#logging-in), also to FTP servers |
| `--bearer TOKEN` | log in with a token |
| `--header 'NAME: VALUE'` | send this header, too; repeatable |
| `--connections N` | connections for one file, default 10 |
| `--http VERSION` | `1.1`, `2` or `3` |

Without `--http`, dsync starts with HTTP/1.1. If a file has at least 1 GiB and
still needs 20 seconds or more, it [tries the others](how-it-works.md#choosing-a-route)
and stays with the fastest.

## Logging in

| place | options | instead |
|---|---|---|
| `s3://` | `--s3-access-key ID --s3-secret-key KEY` | `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, or `~/.aws` |
| `https://` | `--user NAME:PASSWORD` or `--bearer TOKEN` | `https://NAME:PASSWORD@host/…` |
| `ftp://` | `--user NAME:PASSWORD` | `ftp://NAME:PASSWORD@host/…` |
| `dsync://` | `--token TOKEN` | `DSYNC_TOKEN` |
| `host:path` | what your `ssh` does, see `--ssh` | |

```sh
dsync --s3-endpoint https://s3.example.com \
  --s3-access-key "$ID" --s3-secret-key "$KEY" ./photos/ s3://bucket/
dsync --bearer "$TOKEN" https://example.com/private/image.iso .
```

Other users of the computer may see the options of a running command, and the shell
remembers them. Where that matters, use the environment variables or `~/.aws`.
A login is only sent to the server you name, not to others that it redirects to.
Nothing protects it on the way with `http://` and `ftp://`.

## Which way is the fastest?

```sh
dsync probe ./dataset/ user@server:             # as for this upload
dsync probe user@server:                        # both directions
dsync probe https://example.com/image.iso
```

`dsync probe` sends data for a few seconds in every way it knows and prints a
table: UDP, TCP and SSH for another machine, HTTP/1.1, 2 and 3 for web servers,
different numbers of connections for S3 and FTP. If the source is local, it
also tells how well a sample of it can be compressed. Nothing is written anywhere.
Use `--json` in scripts.

dsync chooses by itself, so this is for finding out why something is slow, and for
options such as `--transport` and `--connections`.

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
| `--read-only` | refuse uploads and deletions |
| `--cert-dir DIR` | where the server certificate is kept |

The client trusts a server's certificate the first time it connects and
refuses if it changes later, like SSH does. To check it the first time too,
pass the fingerprint that the daemon prints: `--fingerprint HEX`.

## Updating

```sh
dsync update            # install the latest version
dsync update -n         # is there a newer one?
dsync update 0.6.1      # exactly this one, which may also be older
```

It downloads the release from dsync.stegailo.com, checks its SHA-256, tries whether it
runs here, and only then replaces the program you have called, in one step. If anything
fails, the old one stays. Where you may not write, such as in `/usr/local/bin`, use `sudo`.

* Transfers, `dsync watch` and daemons that are running go on with the old version until
  you start them again. On Windows, a hidden directory `.dsync-update-…` with the old
  program stays next to the new one that long, and a later `dsync update` removes it.
* Other computers have their own dsync: `ssh root@server dsync update`.
* There are releases for Linux and Windows, on x86-64 and ARM64. Elsewhere, use
  `cargo install dsync-cli --locked`.

dsync never looks for updates by itself. To stay up to date, let cron do it once a week:

```
0 4 * * 1  /usr/local/bin/dsync update -q
```

## What is preserved

Contents, modification times, permission bits and symlinks (on Unix), creation
times and the attributes *hidden*, *system* and *read-only* (on Windows), empty
directories. S3 has no symlinks, so they are skipped there with a warning.

Not preserved: owners, ACLs, extended attributes, hard links, and names that
are not valid UTF-8. On Windows, symlinks and junctions are skipped with a
warning.
