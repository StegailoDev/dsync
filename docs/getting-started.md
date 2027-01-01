# Getting started

## Install

On Linux:

```sh
curl -fsSL https://dsync.stegailo.com/install.sh | sh
```

On Windows, in PowerShell:

```powershell
irm https://dsync.stegailo.com/install.ps1 | iex
```

The installer downloads the latest release, checks its SHA-256 and puts `dsync`
in `/usr/local/bin` (for root), `~/.local/bin` or `%LOCALAPPDATA%\Programs\dsync`.
`DSYNC_VERSION` and `DSYNC_INSTALL_DIR` in the environment choose another version
or directory:

```sh
curl -fsSL https://dsync.stegailo.com/install.sh | DSYNC_VERSION=0.6.1 sh
```

Later, `dsync update` replaces it with the [latest version](cli.md#updating).

You can also download an archive from the
[releases page](https://dsync.stegailo.com/releases/), or build dsync with
Rust 1.85 or newer and a C compiler:

```sh
cargo install dsync-cli
```

The crate is called `dsync-cli` because `dsync` on crates.io is an unrelated
project. The command is `dsync`.

To sync with another machine over SSH, install dsync there too:

```sh
ssh root@server 'curl -fsSL https://dsync.stegailo.com/install.sh | sh'
```

If it is not in the remote `PATH`, name it with `--remote-dsync /path/to/dsync`.

## First transfers

```sh
dsync -P ./dataset/ user@server:/srv/dataset/   # push, with progress
dsync user@server:/srv/logs/ ./logs/            # pull
dsync -n --delete ./site/ user@server:/www/     # what would a mirror change?
dsync --delete ./site/ user@server:/www/        # mirror
```

As with rsync, a trailing slash matters: `src/` copies the *contents* of
`src`, while `src` copies the directory itself into the destination.

Leave out what you do not need, by name or by time:

```sh
dsync --ignore node_modules/ --ignore '*.log' ./work/ user@server:work/
dsync --since 7d ./photos/ user@nas:photos/       # only what is new this week
```

[Which files](cli.md#which-files) has all the ways to choose.

Run the same command again and only changes are sent. If a transfer was
interrupted, it continues.

## More than copying once

```sh
dsync watch ./project/ user@server:project/       # keep both the same until Ctrl-C
dsync ./photos/ s3://bucket/photos/               # to S3, or from it
dsync https://example.com/image.iso .             # download, over 10 connections
dsync probe user@server:                          # which way is the fastest?
```

All of this is described in [Command line](cli.md#both-directions), and how to use it
from programs in [Scripts and agents](automation.md). S3 and
downloads need no dsync on the other side.

## Firewall

Nothing has to be opened. If one of the UDP ports 7444–7459 is reachable on
the server, dsync uses it directly, otherwise it goes through the SSH
connection. Some networks slow UDP down; there long transfers move to TCP on the
same port number if it is reachable, otherwise to several SSH sessions. To
allow the direct paths with ufw:

```sh
ufw allow 7444
```

That opens the port for both UDP and TCP. TCP needs less memory than SSH
sessions, and nothing listens on the port while dsync is not running. `-v`
prints which path was taken.
