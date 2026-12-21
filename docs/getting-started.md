# Getting started

## Install

Download an archive for Linux or Windows from the
[releases page](https://github.com/StegailoDev/dsync/releases) and put `dsync` in
your `PATH`, or build it with Rust 1.85 or newer and a C compiler:

```sh
cargo install dsync-cli
```

The crate is called `dsync-cli` because `dsync` on crates.io is an unrelated
project. The command is `dsync`.

To sync with another machine over SSH, install dsync there too. The Linux
binaries are static, so copying one file is enough:

```sh
scp dsync user@server:/usr/local/bin/
ssh user@server chmod +x /usr/local/bin/dsync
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
