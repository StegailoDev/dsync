#!/usr/bin/env python3
"""Runs a command and samples the summed RSS and CPU time of it and all its
descendants (every 200 ms). Prints `MEASURE {json}` on stderr at the end.

usage: measure.py -- COMMAND [ARGS...]
"""
import json
import os
import subprocess
import sys
import time

HZ = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")


def tree(root):
    children = {}
    for p in os.listdir("/proc"):
        if not p.isdigit():
            continue
        try:
            with open(f"/proc/{p}/stat") as f:
                ppid = int(f.read().rsplit(")", 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            continue
        children.setdefault(ppid, []).append(int(p))
    out, todo = [], [root]
    while todo:
        pid = todo.pop()
        out.append(pid)
        todo.extend(children.get(pid, []))
    return out


def main():
    cmd = sys.argv[sys.argv.index("--") + 1:]
    t0 = time.time()
    p = subprocess.Popen(cmd)
    peak, cpu, names = 0, {}, set()
    while True:
        total = 0
        for pid in tree(p.pid):
            try:
                with open(f"/proc/{pid}/statm") as f:
                    rss = int(f.read().split()[1]) * PAGE
                with open(f"/proc/{pid}/stat") as f:
                    head, rest = f.read().rsplit(")", 1)
                fields = rest.split()
                cpu[pid] = (int(fields[11]) + int(fields[12])) / HZ
                names.add(head.split("(", 1)[1])
            except (OSError, ValueError, IndexError):
                continue
            total += rss
        peak = max(peak, total)
        if p.poll() is not None:
            break
        time.sleep(0.2)
    stats = {"peak_rss_mb": round(peak / 2**20, 1), "cpu_s": round(sum(cpu.values()), 2),
             "seconds": round(time.time() - t0, 2), "names": sorted(names)}
    print("MEASURE " + json.dumps(stats), file=sys.stderr, flush=True)
    sys.exit(p.returncode)


if __name__ == "__main__":
    main()
