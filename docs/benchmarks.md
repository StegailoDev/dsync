# Benchmarks

Measured on 21 December 2026 between a Windows 11 PC and a small Linux server
over the internet. Two datasets of 5 GiB each:

* **video**: one file that does not compress;
* **CSV**: 1000 files of very different sizes in a deep directory tree.

*New* means that the destination was empty. *Changed* means that the
destination had a slightly older version. After every run the destination was
compared with the source by hash; all runs below passed.

## Upload, client to server

| | video, new | video, changed | CSV, new | CSV, changed |
|---|---|---|---|---|
| dsync | **57.9 s** | **32.9 s** | **20.2 s** | **3.7 s** |
| dsync `--transport ssh` | 73.9 s | 33.2 s | 25.7 s | 3.7 s |
| rsync | 312.7 s | 39.6 s | 258.1 s | 6.2 s |
| rsync `-z` (zstd) | – | – | 88.4 s | 5.9 s |
| rclone (sftp) | 278.2 s | 278.0 s | 450.4 s | 70.7 s |
| mutagen | 261.4 s | 96.0 s | 246.3 s | 29.7 s |

## Download, server to client

| | video, new | video, changed | CSV, new | CSV, changed |
|---|---|---|---|---|
| dsync | 200.7 s | 25.5 s | 69.2 s | 4.0 s |
| dsync `--transport ssh` | – | – | **38.1 s** | **3.9 s** |
| rsync | 258.9 s | **18.2 s** | 268.3 s | 4.7 s |
| rsync `-z` (zstd) | – | – | 90.0 s | 4.7 s |
| rclone (sftp) | **133.3 s** | 133.0 s | 328.9 s | 68.6 s |
| mutagen | 298.2 s | 64.1 s | 121.4 s | 32.1 s |

The server had other work to do during the download runs (it was idle for the
uploads), so compare the tools with each other rather than downloads with
uploads. In this set dsync was not run through SSH with the video file; in a
separate run on the idle server that took 81.4 s, against 201 s for direct UDP
the same day.

## What to make of it

* **dsync is well ahead for new data** when one connection cannot fill the
  link, and that is the usual case over the internet. rsync and mutagen use one
  connection.
* **This server sends UDP at no more than about 27 MB/s**, whatever the number
  of connections. That is why downloading the video is faster with rclone, or
  with dsync through SSH, than with dsync over UDP. dsync does not detect this
  by itself yet: use `--transport ssh` on such a network.
* **For small changes rsync is as good.** It was faster at downloading the
  changed video, and the differences on CSV files are within a few seconds.

## Memory

Peak of all processes of the tool on that side, including `ssh` and `sshd`,
for transfers of new data.

Upload:

| | video, client | video, server | CSV, client | CSV, server |
|---|---|---|---|---|
| dsync | 86 MB | 52 MB | 80 MB | 80 MB |
| dsync `--transport ssh` | 148 MB | 128 MB | 140 MB | 145 MB |
| rsync | 20 MB | 61 MB | 21 MB | 66 MB |
| rsync `-z` (zstd) | – | – | 24 MB | 62 MB |
| rclone (sftp) | 85 MB | 53 MB | 149 MB | 189 MB |
| mutagen | 56 MB | 66 MB | 58 MB | 56 MB |

Download:

| | video, client | video, server | CSV, client | CSV, server |
|---|---|---|---|---|
| dsync | 30 MB | 138 MB | 56 MB | 126 MB |
| dsync `--transport ssh` | – | – | 69 MB | 161 MB |
| rsync | 20 MB | 58 MB | 29 MB | 68 MB |
| rsync `-z` (zstd) | – | – | 30 MB | 53 MB |
| rclone (sftp) | 66 MB | 118 MB | 86 MB | 337 MB |
| mutagen | 55 MB | 74 MB | 59 MB | 70 MB |

rsync needs the least. dsync holds more because several connections and files
are in flight at once; lower `--connections` and `-j` trade speed for memory.

## Method

| | client | server |
|---|---|---|
| system | Windows 11, rsync in WSL 2 (Debian) | Debian 13 |
| processor | Intel Core i9-14900K | 2 virtual cores |
| memory | 64 GB | 2 GB |

The round trip took about 100 ms. The server used CUBIC for TCP. Versions: dsync
0.1.0 before its release, rsync 3.5.0, rclone 1.76.1 with its `sftp` backend,
mutagen 0.18.1. All had their default settings apart from what the table says.

These are single runs on one network: expect other numbers on yours. How time,
memory and traffic are measured is described in
[bench/README.md](https://github.com/StegailoDev/dsync/blob/master/bench/README.md).

## Run it yourself

With a Linux server you can reach over SSH, and Python and Rust on your
computer:

```sh
git clone https://github.com/StegailoDev/dsync
cd dsync/bench
export BENCH_HOST=user@server
python3 setup.py
python3 run.py --runs=3
python3 report.py
```

`setup.py` builds dsync, downloads the other tools and generates the same data
as ours, byte for byte. The full set moves about 100 GB; `setup.py --size=200M`
makes a quick trial. Requirements and options are in
[bench/README.md](https://github.com/StegailoDev/dsync/blob/master/bench/README.md).
