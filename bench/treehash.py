#!/usr/bin/env python3
"""Prints a digest of a directory tree (relative paths, sizes, SHA-1 of
contents) so results of different tools can be compared for equality.

usage: treehash.py DIR
"""
import hashlib
import os
import sys


def main():
    root = sys.argv[1]
    entries = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if not d.startswith(".mutagen")]
        for name in filenames:
            path = os.path.join(dirpath, name)
            rel = os.path.relpath(path, root).replace(os.sep, "/")
            h = hashlib.sha1()
            with open(path, "rb") as f:
                while True:
                    block = f.read(1 << 20)
                    if not block:
                        break
                    h.update(block)
            entries.append(f"{rel}\0{os.path.getsize(path)}\0{h.hexdigest()}\n")
    entries.sort()
    total = hashlib.sha1("".join(entries).encode()).hexdigest()
    print(f"{total} {len(entries)}")


if __name__ == "__main__":
    main()
