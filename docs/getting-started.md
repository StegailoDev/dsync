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
curl -fsSL https://dsync.stegailo.com/install.sh | DSYNC_VERSION=0.1.0 sh
```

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

Run the same command again and only changes are sent.

## Firewall

Nothing has to be opened. If one of the UDP ports 7444–7459 is reachable on
the server, dsync uses it directly, otherwise it goes through the SSH
connection. To allow the direct path with ufw:

```sh
ufw allow 7444/udp
```

`-v` prints which path was taken. Neither is faster everywhere: some networks
throttle UDP, some throttle each TCP connection. Try `--transport ssh` if a
transfer is slower than you expect.
