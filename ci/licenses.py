#!/usr/bin/env python3
"""Prints the licenses of all crates linked into the binaries for a target."""
import json
import pathlib
import subprocess
import sys

sys.stdout.reconfigure(encoding="utf-8", newline="\n")

meta = json.loads(
    subprocess.run(
        ["cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", sys.argv[1]],
        check=True,
        stdout=subprocess.PIPE,
    ).stdout
)
packages = {p["id"]: p for p in meta["packages"]}
nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}

# Everything reachable through normal (not build or dev) dependencies.
seen, todo = set(), list(meta["workspace_members"])
while todo:
    node = todo.pop()
    if node in seen:
        continue
    seen.add(node)
    for dep in nodes[node]["deps"]:
        if any(k["kind"] is None for k in dep["dep_kinds"]):
            todo.append(dep["pkg"])

print("dsync contains the following third-party software.\n")
for package in sorted((packages[i] for i in seen), key=lambda p: p["name"]):
    if package["source"] is None:
        continue
    root = pathlib.Path(package["manifest_path"]).parent
    files = sorted(
        f
        for pattern in ("LICEN[CS]E*", "COPYING*", "NOTICE*")
        for f in root.glob(pattern)
        if f.is_file()
    )
    if package["name"] == "zstd-sys":  # the bundled C library
        files.append(root / "zstd" / "LICENSE")
    print("=" * 78)
    print(f"{package['name']} {package['version']} ({package['license']})")
    print(f"{package['repository'] or 'https://crates.io/crates/' + package['name']}\n")
    for f in files:
        print(f"--- {f.name}\n\n{f.read_text(encoding='utf-8', errors='replace').strip()}\n")
