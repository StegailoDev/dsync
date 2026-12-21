# Benchmarks

Scripts used to compare dsync with rsync, rclone and mutagen between a
Windows client and a Linux server over the internet.

| file | what it does |
|---|---|
| `run.py` | driver (runs on the Windows client): every tool × dataset × direction, from scratch and delta |
| `procmon.py` | samples memory and CPU of new processes on Linux (server, WSL) until stdin closes |
| `treehash.py` | digest of a tree (paths, sizes, SHA-1) to check that a destination equals the source |
| `mutate.py` | makes a destination slightly older than the source, in place, for delta runs |
| `report.py` | turns `results/results.jsonl` into Markdown tables |

Datasets come from `cargo run --release --example gen_dataset`:

```sh
gen_dataset video E:/dsync-bench/video/movie.mp4 5368709120   # 5 GiB, incompressible
gen_dataset csv   E:/dsync-bench/csv 5368709120 1000          # 1000 CSV files, depth 1-6
```

## Method

* **From scratch**: the destination directory does not exist.
* **Delta**: right after the full run, `mutate.py` makes the destination
  older than the source (video: 64 KiB removed at 1 GiB, 1 MiB overwritten
  at 3 GiB, last 4 MiB cut; csv: every 10th file loses its last 64 KiB of
  rows, every 50th gets 4 KiB overwritten), then the same command runs again.
* **push** = client → server, **pull** = server → client.
* Wall time is measured around the command (for mutagen: from session
  creation until its first sync cycle completed).
* Memory: peak of the *summed* resident memory (Linux RSS, Windows working
  set) of all the tool's processes on that side, sampled every 200 ms,
  including the SSH processes the tool uses (`ssh`, `sshd-session`).
* CPU: user + system seconds of those processes.
* Wire bytes: bytes on the server's network interface during the run.
* Every run is verified with `treehash.py` against the source.
* rsync runs in WSL 2 (Debian) on the same machine, with its data on WSL's
  ext4 disk; the other tools are native Windows programs.
