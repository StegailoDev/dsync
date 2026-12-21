#!/usr/bin/env python3
"""Linux process monitor for benchmarks.

Samples every process started after the monitor (optionally only some
command names) until stdin closes, then prints one JSON line:
peak summed RSS, CPU seconds, and network bytes of the interface.

usage: procmon.py [name,name,...]
"""
import json
import os
import sys
import threading
import time

NAMES = set(sys.argv[1].split(",")) if len(sys.argv) > 1 and sys.argv[1] else None
HZ = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")


def pids():
    return [int(p) for p in os.listdir("/proc") if p.isdigit()]


def netdev():
    rx = tx = 0
    with open("/proc/net/dev") as f:
        for line in f.readlines()[2:]:
            name, data = line.split(":", 1)
            if name.strip() in ("lo",) or name.strip().startswith(("tun", "docker", "veth", "br-")):
                continue
            fields = data.split()
            rx += int(fields[0])
            tx += int(fields[8])
    return rx, tx


def main():
    me = os.getpid()
    baseline = set(pids())
    stop = threading.Event()

    def wait_stdin():
        sys.stdin.read()
        stop.set()

    threading.Thread(target=wait_stdin, daemon=True).start()
    rx0, tx0 = netdev()
    t0 = time.time()
    peak = 0
    cpu = {}
    names = set()
    while True:
        total = 0
        for pid in pids():
            if pid in baseline or pid == me:
                continue
            try:
                with open(f"/proc/{pid}/comm") as f:
                    comm = f.read().strip()
                if NAMES and comm not in NAMES:
                    continue
                with open(f"/proc/{pid}/statm") as f:
                    rss = int(f.read().split()[1]) * PAGE
                with open(f"/proc/{pid}/stat") as f:
                    fields = f.read().rsplit(")", 1)[1].split()
                ticks = int(fields[11]) + int(fields[12])
            except (OSError, ValueError, IndexError):
                continue
            total += rss
            cpu[pid] = ticks / HZ
            names.add(comm)
        peak = max(peak, total)
        if stop.wait(0.2):
            break
    rx1, tx1 = netdev()
    print(
        json.dumps(
            {
                "peak_rss_mb": round(peak / 2**20, 1),
                "cpu_s": round(sum(cpu.values()), 2),
                "net_rx": rx1 - rx0,
                "net_tx": tx1 - tx0,
                "seconds": round(time.time() - t0, 2),
                "names": sorted(names),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
