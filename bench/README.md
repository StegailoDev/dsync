# Benchmarks

Compares dsync with rsync, rclone and mutagen between your computer and a Linux
server. The published results and what they mean are on
[dsync.stegailo.com/benchmarks](https://dsync.stegailo.com/benchmarks/).

## Run it yourself

You need:

* a client with Linux, or Windows with WSL (for rsync), on x64;
* Python 3.8 or newer, Rust, a C compiler and `ssh` on the client;
* a Linux server you can log in to with `ssh SERVER` without a password
  prompt, with `python3`, `rsync` and `curl`, and port 7444 open for UDP
  and TCP (otherwise dsync goes through SSH in both of its rows);
* 6 GB of free disk space on the client and 3 GB on the server.

Three runs of everything move about 75 GB and took an hour and a half of transfer
time between our machines. `--size=200M` makes a quick trial.

```sh
git clone https://github.com/StegailoDev/dsync
cd dsync/bench
export BENCH_HOST=user@server        # PowerShell: $env:BENCH_HOST = 'user@server'
python3 setup.py                     # builds dsync, downloads the others, generates the data
python3 run.py --runs=3
python3 report.py
```

`setup.py` prints the digest of the generated data and whether it is the same as
in the published runs. `run.py` can be interrupted and started again.

The published results were measured from Windows. From a Linux client the scripts
have been tried with 64 MB: all passed except mutagen's downloads, most of which
did not finish. Please [report](https://github.com/StegailoDev/dsync/issues) what
does not work.

On Windows, the default WSL distribution must be able to log in to the server
too, or rsync is left out.

| variable | meaning | default |
|---|---|---|
| `BENCH_HOST` | the server, as for `ssh` | required |
| `BENCH_DIR` | data and tools on the client | `~/dsync-bench` |
| `BENCH_SERVER_DIR` | directory on the server | `dsync-bench` in the home directory |
| `BENCH_WSL_DISTRO` | WSL distribution for rsync | the default one |
| `BENCH_WSL_DIR` | directory in WSL | `/root/dsync-bench` |

To clean up, delete those directories, and `~/.mutagen` on the server if you do
not use mutagen otherwise.

## Method

* **New**: the destination is empty.
* **Changed**: right after that, `mutate.py` makes the destination slightly
  older than the source, and the same command runs again. In the video, 64 KiB
  are missing at one fifth of the file, 1 MiB differs at three fifths, and the
  last 4 MiB are cut off. Of the CSV files, every 10th lacks its last rows
  (up to 64 KiB) and every 50th has 4 KiB overwritten.
* **Time** is measured around the command; for mutagen, from creating a session
  to the end of its first cycle.
* **Memory** is the peak of the resident memory of all processes of a tool on
  that side added up, sampled every 200 ms, including `ssh` and `sshd`.
* **CPU** is the user and system time of the same processes.
* **On the wire** is what the server's network interface received (upload) or
  sent (download) in that time. Other traffic of the server is included.
* Before every run, both machines finish writing earlier data to disk (`sync`).
* After every run, the destination is compared with the source by SHA-1.
* On Windows, rsync runs in WSL 2 with its data on WSL's own disk; the other
  tools run natively.

## Files

| file | purpose |
|---|---|
| `setup.py` | prepares both machines |
| `run.py` | runs every tool, dataset and direction |
| `report.py` | makes tables of the results: medians if there are several runs |
| `procmon.py`, `measure.py` | record memory and CPU |
| `mutate.py`, `treehash.py` | change and compare directories |
| `results/` | the published results, one JSON object per run |

The data comes from
[`gen_dataset`](../crates/core/examples/gen_dataset.rs), which writes the same
bytes on every system.
