#!/usr/bin/env python3
"""Makes a destination tree slightly older than its source, in place, so a
re-sync has a small delta to move. Deterministic; needs no free space.

video: drops 64 KiB at one fifth of the file (the source then has an insertion
       there), overwrites 1 MiB at three fifths, cuts the last 4 MiB.
csv:   every 10th file loses its last 64 KiB (appended rows in the source),
       every 50th file gets 4 KiB overwritten in the middle.

usage: mutate.py video|csv DIR
"""
import os
import sys


def drop_range(path, offset, length):
    """Removes [offset, offset+length) by shifting the tail left in place."""
    size = os.path.getsize(path)
    with open(path, "r+b") as f:
        src = offset + length
        dst = offset
        while src < size:
            f.seek(src)
            block = f.read(8 << 20)
            f.seek(dst)
            f.write(block)
            src += len(block)
            dst += len(block)
        f.truncate(size - length)


def overwrite(path, offset, length, byte):
    with open(path, "r+b") as f:
        f.seek(offset)
        f.write(bytes([byte]) * length)


def main():
    kind, root = sys.argv[1], sys.argv[2]
    if kind == "video":
        path = os.path.join(root, "movie.mp4")
        fifth = os.path.getsize(path) // 5
        drop_range(path, fifth, 64 << 10)
        overwrite(path, 3 * fifth, 1 << 20, 0x5A)
        size = os.path.getsize(path)
        with open(path, "r+b") as f:
            f.truncate(size - (4 << 20))
        changed = 1
    else:
        files = []
        for dirpath, _, names in os.walk(root):
            files += [os.path.join(dirpath, n) for n in names]
        files.sort(key=lambda p: os.path.relpath(p, root).replace(os.sep, "/"))
        changed = 0
        for i, path in enumerate(files):
            size = os.path.getsize(path)
            if i % 10 == 0:
                with open(path, "r+b") as f:
                    f.truncate(max(0, size - min(64 << 10, size // 4)))
                changed += 1
            elif i % 50 == 5:
                overwrite(path, size // 2, 4096, 0x5A)
                changed += 1
    print(f"mutated {changed} files")


if __name__ == "__main__":
    main()
