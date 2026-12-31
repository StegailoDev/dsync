# Benchmarks

Between two machines, dsync was compared with rsync, rclone and mutagen; for
[S3](#s3) with the AWS CLI, s5cmd and rclone; for [downloads](#downloads-from-the-web)
with curl, wget and aria2. Two datasets of 1 GiB each:

* **video**: one file that does not compress;
* **CSV**: 1000 files of very different sizes in a deep directory tree.

*New* means that the destination was empty. *Changed* means that the
destination had a slightly older version. After every run the destination was
compared with the source by hash; all runs passed. The tables show the median of
three runs, unless it says otherwise.

Upload and download were measured on 21 December 2026 with dsync 0.2.0, between a
Windows 11 PC and a small Linux server over the internet.

## Upload, client to server

| | video, new | video, changed | CSV, new | CSV, changed |
|---|---|---|---|---|
| dsync | **15.5 s** | 3.8 s | **6.8 s** | **2.3 s** |
| dsync `--transport ssh` | 18.8 s | **3.7 s** | 7.5 s | 3.2 s |
| rsync | 52.7 s | 3.9 s | 52.8 s | 2.9 s |
| rsync `-z` (zstd) | 51.8 s | 3.8 s | 19.1 s | 2.7 s |
| rclone (sftp) | 56.8 s | 54.5 s | 372.3 s | 72.4 s |
| mutagen | 54.1 s | 13.4 s | 70.8 s | 5.2 s |

## Download, server to client

| | video, new | video, changed | CSV, new | CSV, changed |
|---|---|---|---|---|
| dsync | 21.1 s | **3.3 s** | **9.7 s** | **2.3 s** |
| dsync `--transport ssh` | **16.8 s** | 3.4 s | 10.2 s | 2.9 s |
| rsync | 52.2 s | 3.5 s | 53.4 s | 2.9 s |
| rsync `-z` (zstd) | 54.0 s | 3.7 s | 18.9 s | 2.9 s |
| rclone (sftp) | 29.6 s | 28.7 s | 235.9 s | 67.6 s |
| mutagen | 59.0 s | 8.2 s | 26.7 s | 6.2 s |

## S3

Measured on 28 December 2026 with dsync 0.4.2, and on the day before with 0.3.0.
The same data and the bucket of an S3-compatible storage, over a line of 1 Gbit/s.
1 GiB takes at least 9 seconds there. All runs passed the comparison with the source.

Upload:

| | video, new | video, changed | CSV, new | CSV, changed |
|---|---|---|---|---|
| dsync 0.4.2 | **10.7 s** | **2.6 s** | **9.8 s** | **2.4 s** |
| dsync 0.3.0 | 11.1 s | 2.8 s | 10.3 s | 3.4 s |
| aws s3 sync | 12.9 s | 12.7 s | 38.7 s | 6.3 s |
| aws s3 sync, CRT | 10.9 s | 11.1 s | 14.7 s | 4.2 s |
| aws s3 cp | 12.3 s | 11.7 s | 36.9 s | 56.8 s |
| s5cmd | 14.3 s | 13.1 s | 11.1 s | 3.0 s |
| rclone | 36.8 s | 38.0 s | 117.7 s | 22.1 s |

Download:

| | video, new | video, changed | CSV, new | CSV, changed |
|---|---|---|---|---|
| dsync 0.4.2 | **10.1 s** | **2.2 s** | **10.8 s** | **2.3 s** |
| dsync 0.3.0 | **10.1 s** | 2.4 s | 11.7 s | 2.6 s |
| aws s3 sync | 12.5 s | 11.3 s | 32.9 s | 4.4 s |
| aws s3 sync, CRT | 10.7 s | 10.4 s | 14.7 s | 2.8 s |
| aws s3 cp | 12.7 s | 11.3 s | 31.7 s | 25.3 s |
| s5cmd | 10.4 s | 10.4 s | 11.7 s | 3.4 s |
| rclone | 15.9 s | 11.9 s | 100.4 s | 14.1 s |

A stress test: 1 GiB of pure noise, and another version that has nothing in
common with it. Nothing can be compressed or reused, so what dsync does to save time
is in vain:

| | upload, new | upload, another version | download, new | download, another version |
|---|---|---|---|---|
| dsync 0.4.2 | **10.8 s** | 11.1 s | 10.1 s | **10.1 s** |
| dsync 0.3.0 | 11.1 s | **10.9 s** | **9.9 s** | 10.3 s |
| aws s3 sync | 11.8 s | 12.1 s | 11.7 s | 11.5 s |
| aws s3 sync, CRT | 11.3 s | 11.1 s | 10.8 s | 10.8 s |
| aws s3 cp | 12.7 s | 11.5 s | 11.9 s | 11.4 s |
| s5cmd | 11.8 s | 12.3 s | 10.8 s | 10.8 s |
| rclone | 33.5 s | 35.1 s | 16.7 s | 12.9 s |

Memory at the peak, for new data:

| | video, upload | CSV, upload | video, download | CSV, download |
|---|---|---|---|---|
| dsync 0.4.2 | 94 MB | 146 MB | 177 MB | 267 MB |
| dsync 0.3.0 | 268 MB | 359 MB | 121 MB | 271 MB |
| aws s3 sync | 220 MB | 248 MB | 171 MB | 216 MB |
| aws s3 sync, CRT | 495 MB | 323 MB | 293 MB | 177 MB |
| aws s3 cp | 219 MB | 256 MB | 171 MB | 231 MB |
| s5cmd | 25 MB | 109 MB | 24 MB | 129 MB |
| rclone | 85 MB | 99 MB | 77 MB | 97 MB |

## 0.5.1 and 0.5.0

Measured on 31 December 2026 on one Linux machine, between two network namespaces with a
simulated line of 1 Gbit/s and a round trip of 20 ms, over UDP. The video and the CSV files
had 256 MB here; *small* are 10,000 files of up to 9 KB. CPU time is that of both sides
together.

| | video, new | CSV, new | CSV, changed | small, new |
|---|---|---|---|---|
| time, 0.5.1 | 2.55 s | **0.95 s** | **0.33 s** | **0.69 s** |
| time, 0.5.0 | 2.54 s | 0.99 s | 0.46 s | 0.98 s |
| CPU time, 0.5.1 | **1.3 s** | **1.7 s** | **1.3 s** | **2.1 s** |
| CPU time, 0.5.0 | 1.9 s | 3.3 s | 2.4 s | 5.6 s |

Downloading the video from S3 took 2.5 s with both, with 50 MB of memory instead of 131 MB.
The other tables on this page are from older versions.

## Downloads from the web

The video through an HTTPS link of the same storage:

| dsync 0.4.2 | dsync 0.3.0 | aria2 `-x10` | aria2 | wget | curl |
|---|---|---|---|---|---|
| 10.4 s | 10.3 s | 10.1 s | 15.1 s | 15.5 s | 17.9 s |

## What to make of it

* **dsync is well ahead for new data** when one connection cannot fill the
  link, and that is the usual case over the internet. It needed a third of the
  time of the next best tool for uploads, and half to three quarters of it for
  downloads. rsync and mutagen use one connection.
* **For small changes rsync is about as good.** The changed video took both the
  same time to upload; elsewhere dsync was ahead by a fraction of a second.
  There most of the time goes into connecting and reading the files.
* **rsync needs less memory and processor time.** For new data dsync used 1.3 to
  1.9 times the CPU time of rsync without compression, for small changes two to
  three times as much.
* **This server sends UDP at no more than about 28 MB/s**, whatever the number of
  connections. dsync notices that and moves to TCP, which costs it a few
  seconds: when downloading the video, `--transport ssh` was faster because it
  does not try UDP first.
* **For S3, dsync is the fastest or as fast as the fastest.** Of a changed large
  file it moves only the changed parts, and is four to five times as fast as
  the AWS CLI and s5cmd. New CSV files take it a quarter to a third of the time of
  `aws s3 sync`. s5cmd is almost as fast for the CSV files and needs less memory, but
  always sends whole files.
* **Several connections matter for downloads, too.** curl and wget use one, and took
  1.5 to 1.7 times as long. aria2 with ten connections is about as fast as dsync.
* **Noise costs dsync nothing.** It notices that compression does not help.

## Memory

Peak of all processes of the tool on that side, including `ssh` and `sshd`,
for transfers of new data.

Upload:

| | video, client | video, server | CSV, client | CSV, server |
|---|---|---|---|---|
| dsync | 127 MB | 66 MB | 78 MB | 76 MB |
| dsync `--transport ssh` | 208 MB | 224 MB | 198 MB | 257 MB |
| rsync | 20 MB | 50 MB | 20 MB | 38 MB |
| rsync `-z` (zstd) | 23 MB | 52 MB | 24 MB | 60 MB |
| rclone (sftp) | 73 MB | 23 MB | 84 MB | 175 MB |
| mutagen | 57 MB | 39 MB | 60 MB | 55 MB |

Download:

| | video, client | video, server | CSV, client | CSV, server |
|---|---|---|---|---|
| dsync | 39 MB | 147 MB | 69 MB | 96 MB |
| dsync `--transport ssh` | 141 MB | 229 MB | 135 MB | 207 MB |
| rsync | 20 MB | 28 MB | 28 MB | 29 MB |
| rsync `-z` (zstd) | 23 MB | 31 MB | 30 MB | 32 MB |
| rclone (sftp) | 65 MB | 87 MB | 81 MB | 276 MB |
| mutagen | 55 MB | 34 MB | 61 MB | 35 MB |

rsync needs the least. dsync holds more because several connections and files
are in flight at once; lower `--connections` and `-j` trade speed for memory.
Every additional SSH session also costs a process on both sides, which is why
dsync needs least where TCP can reach its port. For transfers of changes, dsync
and rsync are close.

## Method

| | client | server |
|---|---|---|
| system | Windows 11, rsync in WSL 2 (Debian) | Debian 13 |
| processor | Intel Core i9-14900K | 2 virtual cores |
| memory | 64 GB | 2 GB |

The round trip to the server took about 100 ms. The server used CUBIC for TCP, and its port
7444 was open for UDP and TCP. Versions: dsync 0.2.0, rsync 3.5.0, rclone 1.76.1
with its `sftp` backend, mutagen 0.18.1. All had their default settings apart from
what the table says.

For S3, the client was the same PC with WSL 2 (Debian). Versions: dsync 0.4.2 and 0.3.0, AWS CLI
2.44.8, s5cmd 2.3.0, rclone 1.76.1. *CRT* is the AWS CLI with
`preferred_transfer_client = crt`. The PC was also used for other things during these
runs, so single runs vary more than usual; the medians are from three rounds in which
the tools took turns. dsync, s5cmd and the AWS CLI with CRT were measured in the
afternoon, the other tools in the morning of the same day, when the PC was restarted
during the second round. dsync 0.3.0 was measured the day before, so differences of a few
tenths of a second between the two versions mean nothing. For the download of the changed
video, three runs varied more than the versions differed, so its time and CPU time come
from ten more runs of each version on 28 December, in turns: 1.9 to 3.3 s with 0.3.0 and
2.0 to 3.4 s with 0.4.2. They are equally fast, but 0.4.2 needs about twice the CPU time.

This is one network: expect other numbers on yours. The runs of dsync were made
right after those of the other tools. How time,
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
as ours, byte for byte. Three runs move about 75 GB; `setup.py --size=200M`
makes a quick trial. Requirements and options are in
[bench/README.md](https://github.com/StegailoDev/dsync/blob/master/bench/README.md).
