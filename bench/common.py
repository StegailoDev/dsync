"""Settings and helpers shared by setup.py, run.py and report.py."""
import os
import re
import subprocess
import sys

WINDOWS = os.name == "nt"
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
EXE = ".exe" if WINDOWS else ""

DATASETS = ["video", "csv"]
CSV_FILES = 1000
FULL_SIZE = 1 << 30
# treehash.py digests of the 1 GiB datasets used for the published results.
PUBLISHED = {
    "video": "c7deb108653228b21cdff57040affef03bb900e4",
    "csv": "63e8fd2bec07a9abb4954556f28c7652aee65142",
}

MUTAGEN_VERSION = "0.18.1"
RCLONE_VERSION = "1.76.1"

WORK = os.path.abspath(os.path.expanduser(os.environ.get("BENCH_DIR", "~/dsync-bench")))
DATA = os.path.join(WORK, "data")
TOOLS = os.path.join(WORK, "tools")
# Where rsync finds its copy of the data when it runs in WSL.
WSL_DIR = os.environ.get("BENCH_WSL_DIR", "/root/dsync-bench")

RELEASE = os.path.join(ROOT, os.environ.get("CARGO_TARGET_DIR", "target"), "release")
DSYNC = os.path.join(RELEASE, "dsync" + EXE)
GEN_DATASET = os.path.join(RELEASE, "examples", "gen_dataset" + EXE)
MUTAGEN = os.path.join(TOOLS, "mutagen", "mutagen" + EXE)
RCLONE = os.path.join(TOOLS, "rclone", "rclone" + EXE)

# A daemon of its own, so that existing mutagen sessions are left alone.
os.environ["MUTAGEN_DATA_DIRECTORY"] = os.path.join(WORK, "mutagen")


def host():
    name = os.environ.get("BENCH_HOST")
    if not name:
        sys.exit("set BENCH_HOST to the server, as you would write it after `ssh`")
    return name


def sh(argv, **kw):
    p = subprocess.run(argv, text=True, capture_output=True, **kw)
    if p.returncode != 0:
        raise RuntimeError(f"{' '.join(map(str, argv))}: exit {p.returncode}\n{p.stdout}{p.stderr}".strip())
    return p.stdout


def ssh(command):
    return sh(["ssh", host(), command])


def wsl_argv(*argv):
    distro = os.environ.get("BENCH_WSL_DISTRO")
    return ["wsl", *(["-d", distro] if distro else []), "--", *argv]


def wsl(command):
    return sh(wsl_argv("bash", "-lc", command))


def server_dir():
    """The absolute path of the benchmark's directory on the server."""
    path = os.environ.get("BENCH_SERVER_DIR", "dsync-bench")
    path = ssh(f"mkdir -p {path} && cd {path} && pwd").strip()
    if not re.fullmatch(r"/[\w./-]+", path):
        sys.exit(f"the server's directory has characters the scripts do not quote: {path}")
    return path


def treehash(path):
    """Digest and number of files of a local directory."""
    return sh([sys.executable, "-I", os.path.join(HERE, "treehash.py"), path]).split()


def parse_size(text):
    m = re.fullmatch(r"(\d+)([MG]?)", text.upper())
    if not m:
        sys.exit(f"not a size: {text} (examples: 1G, 200M)")
    return int(m[1]) << {"": 0, "M": 20, "G": 30}[m[2]]
