#!/usr/bin/env python3
"""Compares dsync with other tools for S3 and for downloads from the web.

Runs on Linux, or in WSL. For every tool and dataset it uploads a slightly
older version into an empty prefix, then the current one over it, then
downloads that into an empty directory and once more over the older version.
Every result is compared with the source. Then a file is downloaded through a
plain HTTPS link.

usage: BENCH_S3=s3://bucket/prefix python3 s3.py [OPTIONS] [TOOL ...]

  --setup                 only download the tools and generate the data
  --size=1G               size of each dataset
  --runs=N                repeat everything N times (default 1)
  --datasets=video,csv    only these datasets; `link` is the HTTPS link, and
                          `noise` is not measured unless it is named here
  --out=FILE              results (default: results/s3.jsonl)

The bucket's keys, region and endpoint come from AWS_ACCESS_KEY_ID,
AWS_SECRET_ACCESS_KEY, AWS_REGION and AWS_ENDPOINT_URL. Everything below the
prefix is deleted. Results are appended; finished runs are skipped.
"""
import io
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
import zipfile

import common as c
import mutate
import setup

S5CMD_VERSION = "2.3.0"
AWS_VERSION = "2.44.8"
AWS = os.path.join(c.TOOLS, "aws", "dist", "aws")
S5CMD = os.path.join(c.TOOLS, "s5cmd", "s5cmd")
TREES = os.path.join(c.WORK, "s3")
SOURCE = os.path.join(TREES, "source")
DEST = os.path.join(TREES, "dest")
KEEP = ("exit", "wall_s", "client", "wire_mb", "output")


def tool_setup():
    if not os.path.exists(AWS):
        name = f"awscli-exe-linux-x86_64-{AWS_VERSION}.zip"
        setup.step(f"downloading {name}")
        z = zipfile.ZipFile(io.BytesIO(setup.get(f"https://awscli.amazonaws.com/{name}")))
        z.extractall(c.TOOLS)
        os.chmod(AWS, 0o755)
    if not os.path.exists(S5CMD):
        base = f"https://github.com/peak/s5cmd/releases/download/v{S5CMD_VERSION}"
        name = f"s5cmd_{S5CMD_VERSION}_Linux-64bit.tar.gz"
        setup.download((base, name), os.path.dirname(S5CMD), ["s5cmd"], "s5cmd_checksums.txt")
    setup.download(setup.RCLONE, os.path.dirname(c.RCLONE), ["rclone"])
    subprocess.run(["cargo", "build", "--release", "-p", "dsync-cli"], cwd=c.ROOT, check=True)
    subprocess.run(["cargo", "build", "--release", "-p", "dsync-core", "--example", "gen_dataset"],
                   cwd=c.ROOT, check=True)


def write(path, text):
    with open(path, "w") as f:
        f.write(text)
    return path


def commands(remote, link):
    """How each tool copies a directory to and from S3, and a file from a link."""
    endpoint = os.environ["AWS_ENDPOINT_URL"]
    config = os.path.join(TREES, "aws-config")
    aws = {"AWS_CONFIG_FILE": write(config, "[default]\n")}
    crt = {"AWS_CONFIG_FILE": write(config + "-crt", "[default]\ns3 =\n  preferred_transfer_client = crt\n")}
    rclone = {"RCLONE_CONFIG": "/dev/null", "RCLONE_CONFIG_B_TYPE": "s3", "RCLONE_CONFIG_B_PROVIDER": "Other",
              "RCLONE_CONFIG_B_ENV_AUTH": "true", "RCLONE_CONFIG_B_ENDPOINT": endpoint,
              "RCLONE_CONFIG_B_REGION": os.environ.get("AWS_REGION", ""), "RCLONE_S3_NO_CHECK_BUCKET": "true"}
    path = remote.removeprefix("s3://")

    def sync(a, b):
        # Without this, downloads leave out changed files of the same size.
        exact = ["--exact-timestamps"] if a.startswith("s3:") else []
        return [AWS, "s3", "sync", a, b, "--only-show-errors", *exact]

    s3 = {
        "dsync": (lambda a, b: [c.DSYNC, a + "/", b + "/", "--json"], {}),
        "aws": (sync, aws),
        "aws-cp": (lambda a, b: [AWS, "s3", "cp", "--recursive", a, b, "--only-show-errors"], aws),
        "aws-crt": (sync, crt),
        "rclone": (lambda a, b: [c.RCLONE, "sync", a.replace(remote, "b:" + path), b.replace(remote, "b:" + path)],
                   rclone),
        "s5cmd": (lambda a, b: [S5CMD, "--log", "error", "sync", a + ("/*" if a.startswith("s3:") else "/"), b + "/"],
                  {"S3_ENDPOINT_URL": endpoint}),
    }
    file = os.path.join(DEST, "movie.mp4")
    web = {
        "dsync": [c.DSYNC, link, file, "--json"],
        "curl": ["curl", "-sSf", "-o", file, link],
        "wget": ["wget", "-q", "-O", file, link],
        "aria2": ["aria2c", "-q", "-d", DEST, "-o", "movie.mp4", link],
        "aria2-x10": ["aria2c", "-q", "-x10", "-s10", "-d", DEST, "-o", "movie.mp4", link],
    }
    return s3, web


def network():
    total = 0
    for name in os.listdir("/sys/class/net"):
        if name.startswith(("e", "w")):
            for way in ("rx", "tx"):
                with open(f"/sys/class/net/{name}/statistics/{way}_bytes") as f:
                    total += int(f.read())
    return total


def run(argv, env):
    before, t0 = network(), time.time()
    p = subprocess.run([sys.executable, os.path.join(c.HERE, "measure.py"), "--", *argv],
                       env={**os.environ, **env}, text=True, capture_output=True, timeout=900)
    wall = time.time() - t0
    lines = (p.stdout + p.stderr).splitlines()
    stats = next((l for l in lines if l.startswith("MEASURE ")), "MEASURE {}")
    text = "\n".join(l for l in lines if not l.startswith("MEASURE "))
    # Links are signed, and results are published.
    for secret in [a for a in argv if a.startswith("https:")] + [
            os.environ[k] for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY") if os.environ.get(k)]:
        text = text.replace(secret, "***")
    return {"exit": p.returncode, "wall_s": round(wall, 2), "client": json.loads(stats[8:]),
            "wire_mb": round((network() - before) / 1e6, 1), "output": text[-600:]}


def noise(path, size, seed):
    """Writes random bytes: nothing repeats, and nothing can be compressed."""
    marker = f"{path}.size"
    if os.path.exists(marker) and open(marker).read() == str(size):
        return
    fresh(path)
    c.sh([c.GEN_DATASET, "video", os.path.join(path, "noise.bin"), str(size), str(seed)])
    write(marker, str(size))


def older(dataset, size):
    """An older version of a dataset, and the paths that differ."""
    path = os.path.join(TREES, f"{dataset}-old")
    new = os.path.join(c.DATA, dataset)
    if dataset == "noise":
        # Two files of the same size that have nothing in common.
        noise(new, size, 1001)
        noise(path, size, 1002)
        return path, ["noise.bin"]
    if not os.path.exists(path + ".done"):
        shutil.rmtree(path, ignore_errors=True)
        shutil.copytree(new, path)
        sys.argv = ["mutate.py", dataset, path]
        mutate.main()
        write(path + ".done", "")
    changed = []
    for folder, _, names in os.walk(new):
        for name in names:
            rel = os.path.relpath(os.path.join(folder, name), new)
            with open(os.path.join(new, rel), "rb") as a, open(os.path.join(path, rel), "rb") as b:
                while (x := a.read(1 << 20)) == (y := b.read(1 << 20)) and x:
                    pass
                if x != y:
                    changed.append(rel)
    return path, changed


def replace(changed, origin, into):
    """Puts one version of the changed files into a tree, as just written."""
    for rel in changed:
        shutil.copyfile(os.path.join(origin, rel), os.path.join(into, rel))


def fresh(path):
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path)


def settle():
    os.sync()
    time.sleep(2)


def clear(remote):
    """Deletes what the benchmark has put into the bucket."""
    empty = os.path.join(TREES, "empty")
    fresh(empty)
    c.sh([c.DSYNC, empty + "/", remote + "/", "--delete"])


def main():
    options = dict(a[2:].partition("=")[::2] for a in sys.argv[1:] if a.startswith("--"))
    wanted = [a for a in sys.argv[1:] if not a.startswith("--")]
    size = c.parse_size(options.get("size", "1G"))
    datasets = options.get("datasets", "video,csv,link").split(",")
    os.makedirs(TREES, exist_ok=True)
    os.environ["DSYNC_CACHE_DIR"] = os.path.join(TREES, "cache")
    if "setup" in options:
        tool_setup()
        for dataset in c.DATASETS:
            setup.generate(dataset, size)
        return
    remote = os.environ.get("BENCH_S3", "").rstrip("/")
    if remote.count("/") < 3:
        sys.exit("set BENCH_S3 to s3://BUCKET/PREFIX")
    out = options.get("out") or os.path.join(c.HERE, "results", "s3.jsonl")
    done = set()
    if os.path.exists(out):
        with open(out) as f:
            done = {(r["key"], r["run"]) for r in map(json.loads, f)}

    def record(n, tool, dataset, direction, phase, result, ok):
        key = f"{tool}/{dataset}/{direction}/{phase}"
        row = {"key": key, "tool": tool, "dataset": dataset, "direction": direction, "phase": phase, "run": n,
               "ok": ok, **{k: result[k] for k in KEEP}}
        with open(out, "a") as f:
            f.write(json.dumps(row) + "\n")
        note = "" if ok and result["exit"] == 0 else f"  FAILED {result['output'][-300:]}"
        print(f"{n} {key:28} {result['wall_s']:7.2f} s  {result['client'].get('peak_rss_mb')} MB  "
              f"cpu {result['client'].get('cpu_s')} s  wire {result['wire_mb']} MB{note}", flush=True)

    s3, _ = commands(remote, "")
    versions = {d: older(d, size) for d in datasets if d != "link"}
    digests = {d: c.treehash(os.path.join(c.DATA, d)) for d in {*versions, "video"}}
    for n in range(1, int(options.get("runs", 1)) + 1):
        for dataset, (old, changed) in versions.items():
            new = os.path.join(c.DATA, dataset)
            for tool, (argv, env) in s3.items():
                if wanted and tool not in wanted or (f"{tool}/{dataset}/pull/delta", n) in done:
                    continue
                at = f"{remote}/{tool}-{dataset}"
                clear(at)
                shutil.rmtree(os.path.join(TREES, "cache"), ignore_errors=True)
                shutil.rmtree(SOURCE, ignore_errors=True)
                shutil.copytree(old, SOURCE)
                settle()
                pushed = run(argv(SOURCE, at), env)
                # Some tools compare the times of the file and the object.
                time.sleep(2)
                replace(changed, new, SOURCE)
                settle()
                updated = run(argv(SOURCE, at), env)
                # Another computer would know nothing of the uploads.
                shutil.rmtree(os.path.join(TREES, "cache"), ignore_errors=True)
                fresh(DEST)
                settle()
                pulled = run(argv(at, DEST), env)
                ok = c.treehash(DEST) == digests[dataset]
                record(n, tool, dataset, "push", "full", pushed, ok)
                record(n, tool, dataset, "push", "delta", updated, ok)
                record(n, tool, dataset, "pull", "full", pulled, ok)
                replace(changed, old, DEST)
                for rel in changed:
                    os.utime(os.path.join(DEST, rel), (1e9, 1e9))
                settle()
                result = run(argv(at, DEST), env)
                record(n, tool, dataset, "pull", "delta", result, c.treehash(DEST) == digests[dataset])
                clear(at)
        if "link" not in datasets:
            continue
        at = f"{remote}/link"
        c.sh([c.DSYNC, os.path.join(c.DATA, "video") + "/", at + "/"])
        link = c.sh([AWS, "s3", "presign", at + "/movie.mp4", "--expires-in", "3600"]).strip()
        for tool, argv in commands(remote, link)[1].items():
            if wanted and tool not in wanted or (f"{tool}/link/pull/full", n) in done:
                continue
            fresh(DEST)
            settle()
            result = run(argv, {})
            record(n, tool, "link", "pull", "full", result, c.treehash(DEST) == digests["video"])
        clear(at)
    fresh(DEST)


if __name__ == "__main__":
    main()
