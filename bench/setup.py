#!/usr/bin/env python3
"""Prepares a benchmark: builds dsync, downloads the other tools, generates
the data and puts the helper scripts on the server.

usage: BENCH_HOST=server python setup.py [--size=1G]

Safe to repeat: finished steps are skipped. See README.md.
"""
import hashlib
import io
import os
import shutil
import subprocess
import sys
import tarfile
import urllib.request
import zipfile

import common as c

PLATFORM = "windows" if c.WINDOWS else "linux"
MUTAGEN = (
    f"https://github.com/mutagen-io/mutagen/releases/download/v{c.MUTAGEN_VERSION}",
    f"mutagen_{PLATFORM}_amd64_v{c.MUTAGEN_VERSION}.{'zip' if c.WINDOWS else 'tar.gz'}",
)
RCLONE = (
    f"https://github.com/rclone/rclone/releases/download/v{c.RCLONE_VERSION}",
    f"rclone-v{c.RCLONE_VERSION}-{PLATFORM}-amd64.zip",
)


def step(text):
    print(f"* {text}", flush=True)


def get(url):
    with urllib.request.urlopen(url, timeout=120) as r:
        return r.read()


def download(source, into, wanted, checksums="SHA256SUMS"):
    """Unpacks the wanted files of a release archive after checking its SHA-256."""
    base, name = source
    if all(os.path.exists(os.path.join(into, w)) for w in wanted):
        return
    step(f"downloading {name}")
    sums = dict(reversed(line.split()) for line in get(f"{base}/{checksums}").decode().splitlines()
                if len(line.split()) == 2)
    archive = get(f"{base}/{name}")
    if hashlib.sha256(archive).hexdigest() != sums.get(name):
        sys.exit(f"{name}: the checksum does not match")
    os.makedirs(into, exist_ok=True)
    if name.endswith(".zip"):
        z = zipfile.ZipFile(io.BytesIO(archive))
        files = {os.path.basename(n): (lambda n=n: z.open(n)) for n in z.namelist()}
    else:
        t = tarfile.open(fileobj=io.BytesIO(archive))
        files = {os.path.basename(m.name): (lambda m=m: t.extractfile(m)) for m in t if m.isfile()}
    for w in wanted:
        path = os.path.join(into, w)
        with files[w]() as src, open(path, "wb") as dst:
            shutil.copyfileobj(src, dst)
        os.chmod(path, 0o755)


def generate(dataset, size):
    path = os.path.join(c.DATA, dataset)
    marker = os.path.join(c.DATA, f"{dataset}.size")
    if os.path.exists(marker) and open(marker).read() == str(size):
        return
    step(f"generating {dataset}")
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path)
    if dataset == "video":
        c.sh([c.GEN_DATASET, "video", os.path.join(path, "movie.mp4"), str(size)])
    else:
        c.sh([c.GEN_DATASET, "csv", path, str(size), str(c.CSV_FILES)])
    with open(marker, "w") as f:
        f.write(str(size))


def prepare_wsl():
    c.wsl(f"mkdir -p {c.WSL_DIR}/data")
    source = c.sh(c.wsl_argv("wslpath", "-a", c.HERE.replace("\\", "/"))).strip()
    c.wsl(f"cp '{source}'/measure.py '{source}'/treehash.py '{source}'/mutate.py {c.WSL_DIR}/")
    source = c.sh(c.wsl_argv("wslpath", "-a", c.DATA.replace("\\", "/"))).strip()
    c.wsl(f"rsync -a --delete '{source}/' {c.WSL_DIR}/data/")
    c.wsl(f"ssh -o BatchMode=yes {c.host()} true")


def main():
    size = c.FULL_SIZE
    for arg in sys.argv[1:]:
        if not arg.startswith("--size="):
            sys.exit(__doc__)
        size = c.parse_size(arg[7:])
    if size < 32 << 20:
        sys.exit("the size must be at least 32M")

    step(f"checking {c.host()}")
    missing = c.ssh("for p in python3 rsync curl tar; do command -v $p >/dev/null || echo $p; done").split()
    if missing:
        sys.exit(f"install these on the server first: {', '.join(missing)}")

    step("building dsync")
    subprocess.run(["cargo", "build", "--release", "--locked", "-p", "dsync-cli"], cwd=c.ROOT, check=True)
    subprocess.run(["cargo", "build", "--release", "--locked", "-p", "dsync-core", "--example", "gen_dataset"],
                   cwd=c.ROOT, check=True)
    download(MUTAGEN, os.path.dirname(c.MUTAGEN), [os.path.basename(c.MUTAGEN), "mutagen-agents.tar.gz"])
    download(RCLONE, os.path.dirname(c.RCLONE), [os.path.basename(c.RCLONE)])
    for dataset in c.DATASETS:
        generate(dataset, size)

    step(f"preparing {c.host()}")
    server = c.server_dir()
    scripts = [os.path.join(c.HERE, s) for s in ("procmon.py", "treehash.py", "mutate.py")]
    c.sh(["scp", "-q", *scripts, f"{c.host()}:{server}/"])
    version = c.sh([c.DSYNC, "--version"]).split()[1]
    c.ssh(f"[ \"$({server}/bin/dsync --version 2>/dev/null)\" = 'dsync {version}' ] || "
          f"curl -fsSL https://dsync.stegailo.com/install.sh | DSYNC_VERSION={version} DSYNC_INSTALL_DIR={server}/bin sh")

    if c.WINDOWS:
        step("copying the data into WSL, for rsync")
        try:
            prepare_wsl()
        except (OSError, RuntimeError) as e:
            print(f"    this failed, so rsync cannot be measured: {e}")

    step("checking the data")
    for dataset in c.DATASETS:
        digest, files = c.treehash(os.path.join(c.DATA, dataset))
        note = ""
        if size == c.FULL_SIZE:
            note = ", same as published" if digest == c.PUBLISHED[dataset] else ", DIFFERENT from the published data"
        print(f"    {dataset}: {files} files, {digest}{note}")
    print("ready: python run.py")


if __name__ == "__main__":
    main()
