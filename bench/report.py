#!/usr/bin/env python3
"""Turns results/results.jsonl into Markdown tables (latest run per key)."""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SIZES = {"video": 5368709120, "csv": 5368740520}


def load(path):
    rows = {}
    with open(path) as f:
        for line in f:
            if line.strip():
                r = json.loads(line)
                rows[r["key"]] = r
    return list(rows.values())


def cell(r):
    if r is None:
        return "—"
    if not r["ok"] or r["exit"] != 0:
        return f"FAILED ({r['wall_s']:.0f} s)"
    return f"{r['wall_s']:.1f} s"


def mem(r, side):
    if r is None or not r.get(side):
        return "—"
    m = r[side].get("peak_ws_mb", r[side].get("peak_rss_mb"))
    return f"{m:.0f} MB" if m is not None else "—"


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "results", "results.jsonl")
    rows = load(path)
    tools = []
    for r in rows:
        if r["tool"] not in tools:
            tools.append(r["tool"])
    index = {(r["tool"], r["dataset"], r["direction"], r["phase"]): r for r in rows}
    for ds in ("video", "csv"):
        for direction in ("push", "pull"):
            print(f"\n### {ds}, {direction} ({'client → server' if direction == 'push' else 'server → client'})\n")
            print("| tool | from scratch | MB/s | delta re-sync | client peak RAM | server peak RAM | client CPU | server CPU | wire bytes (full) |")
            print("|---|---|---|---|---|---|---|---|---|")
            for t in tools:
                full = index.get((t, ds, direction, "full"))
                delta = index.get((t, ds, direction, "delta"))
                if full is None and delta is None:
                    continue
                rate = "—"
                wire = "—"
                if full and full["ok"] and full["exit"] == 0:
                    rate = f"{SIZES[ds] / full['wall_s'] / 1e6:.1f}"
                    s = full.get("server", {})
                    b = s.get("net_rx" if direction == "push" else "net_tx")
                    wire = f"{b / 1e9:.2f} GB" if b else "—"
                cpu_c = f"{full['client'].get('cpu_s', 0):.0f} s" if full and full.get("client") else "—"
                cpu_s = f"{full['server'].get('cpu_s', 0):.0f} s" if full and full.get("server") else "—"
                print(f"| {t} | {cell(full)} | {rate} | {cell(delta)} | {mem(full, 'client')} | "
                      f"{mem(full, 'server')} | {cpu_c} | {cpu_s} | {wire} |")


if __name__ == "__main__":
    main()
