#!/bin/sh
# Builds the Linux binary inside WSL and copies it to target/dsync-linux.
set -e
wsl -d Debian -- bash -lc 'source ~/.cargo/env; cd /mnt/e/projects/dsync && CARGO_TARGET_DIR=~/dsync-target cargo build --release -q && cp ~/dsync-target/release/dsync /mnt/e/projects/dsync/target/dsync-linux'
