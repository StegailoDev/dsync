#!/usr/bin/env python3
"""Turns results into Markdown tables: the median of the runs of each case.

usage: python report.py [FILE.jsonl ...]     (default: results/results.jsonl)
"""
import json
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ARROWS = {"push": "upload", "pull": "download"}


def main():
    paths = sys.argv[1:] or [os.path.join(HERE, "results", "results.jsonl")]
    cases, tools = {}, []
    for path in paths:
        with open(path) as f:
            for line in filter(str.strip, f):
                r = json.loads(line)
                cases.setdefault((r["dataset"], r["direction"], r["phase"], r["tool"]), []).append(r)
                if r["tool"] not in tools:
                    tools.append(r["tool"])

    def median(rows, value):
        values = [v for v in map(value, rows) if v is not None]
        return statistics.median(values) if values else None

    def show(value, unit, digits=0):
        return "–" if value is None else f"{value:.{digits}f} {unit}"

    def memory(side):
        def value(r):
            stats = r.get(side, {})
            return stats.get("peak_ws_mb", stats.get("peak_rss_mb"))
        return value

    for dataset, direction, phase in dict.fromkeys(k[:3] for k in cases):
        print(f"\n### {dataset}, {ARROWS[direction]}, {'new' if phase == 'full' else 'changed'}\n")
        print("| tool | time | client memory | server memory | client CPU | server CPU | on the wire | runs |")
        print("|---|---|---|---|---|---|---|---|")
        for tool in tools:
            rows = cases.get((dataset, direction, phase, tool))
            if not rows:
                continue
            good = [r for r in rows if r["ok"] and r["exit"] == 0]
            if not good:
                print(f"| {tool} | failed | | | | | | {len(rows)} |")
                continue
            wire = "net_rx" if direction == "push" else "net_tx"

            def on_the_wire(r):
                return r["wire_mb"] if "wire_mb" in r else r["server"].get(wire, 0) / 1e6

            count = str(len(good)) + (f", {len(rows) - len(good)} failed" if len(good) < len(rows) else "")
            print("| " + " | ".join([
                tool,
                show(median(good, lambda r: r["wall_s"]), "s", 1),
                show(median(good, memory("client")), "MB"),
                show(median(good, memory("server")), "MB"),
                show(median(good, lambda r: r["client"].get("cpu_s")), "s", 1),
                show(median(good, lambda r: r.get("server", {}).get("cpu_s")), "s", 1),
                show(median(good, on_the_wire), "MB"),
                count,
            ]) + " |")


if __name__ == "__main__":
    main()
