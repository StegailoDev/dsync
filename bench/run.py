#!/usr/bin/env python3
"""Benchmark driver (Windows client <-> Linux server over SSH).

For every tool, dataset and direction it runs a sync from scratch, then makes
the destination slightly older (mutate.py) and syncs again (delta). Each run
records wall time, peak memory and CPU of the tool's processes on both ends,
bytes on the server's network interface, and checks that the destination
tree is identical to the source (treehash.py).

Results are appended to results/results.jsonl; finished runs are skipped,
so the driver can be restarted.

usage: BENCH_HOST=... BENCH_HOST_IP=... BENCH_KEY=... python run.py [tool ...]
"""
import ctypes
import ctypes.wintypes as wt
import json
import os
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results", "results.jsonl")

HOST = os.environ["BENCH_HOST"]  # name of the server in ~/.ssh/config
HOST_IP = os.environ["BENCH_HOST_IP"]  # its address, for rclone
KEY = os.environ["BENCH_KEY"]  # its private key file, for rclone
LOCAL = os.environ.get("BENCH_DIR", "E:/dsync-bench")  # datasets: video/, csv/
WSL_LOCAL = "/root/bench"  # copies for rsync, on WSL ext4
SERVER = "/root/bench"  # src/{video,csv} (pull sources), dst/<tool>/... (push)
DSYNC = os.path.join(HERE, "..", "target", "release", "dsync.exe")
MUTAGEN = os.path.join(LOCAL, "tools", "mutagen", "mutagen.exe")
RCLONE = os.path.join(LOCAL, "tools", "rclone", "rclone-v1.76.1-windows-amd64", "rclone.exe")
DATASETS = ["video", "csv"]
# treehash.py digests of the datasets (checked against the local copies).
EXPECTED = {
    "video": ["f282f7593af02f2e132ac48ff211b9cb2e92bc26", "1"],
    "csv": ["41da99788b5b985013e177ceb29bbd816bed4a01", "1000"],
}
SERVER_NAMES = "sshd,sshd-session,sshd-auth,bash,sh,dsync,rsync,mutagen-agent,sftp-server,md5sum,sha1sum"


# ---------------------------------------------------------------- Windows monitor

class PROCESSENTRY32W(ctypes.Structure):
    _fields_ = [
        ("dwSize", wt.DWORD), ("cntUsage", wt.DWORD), ("th32ProcessID", wt.DWORD),
        ("th32DefaultHeapID", ctypes.c_size_t), ("th32ModuleID", wt.DWORD),
        ("cntThreads", wt.DWORD), ("th32ParentProcessID", wt.DWORD),
        ("pcPriClassBase", ctypes.c_long), ("dwFlags", wt.DWORD), ("szExeFile", wt.WCHAR * 260),
    ]


class PMC(ctypes.Structure):
    _fields_ = [
        ("cb", wt.DWORD), ("PageFaultCount", wt.DWORD), ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t), ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t), ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t), ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t), ("PrivateUsage", ctypes.c_size_t),
    ]


k32 = ctypes.WinDLL("kernel32", use_last_error=True)
k32.OpenProcess.restype = wt.HANDLE
k32.CreateToolhelp32Snapshot.restype = wt.HANDLE


def win_processes():
    snap = k32.CreateToolhelp32Snapshot(2, 0)
    entry = PROCESSENTRY32W()
    entry.dwSize = ctypes.sizeof(entry)
    out = []
    ok = k32.Process32FirstW(snap, ctypes.byref(entry))
    while ok:
        out.append((entry.th32ProcessID, entry.szExeFile.lower()))
        ok = k32.Process32NextW(snap, ctypes.byref(entry))
    k32.CloseHandle(snap)
    return out


def win_sample(pid):
    h = k32.OpenProcess(0x1000 | 0x0010, False, pid)
    if not h:
        return None
    try:
        pmc = PMC()
        pmc.cb = ctypes.sizeof(pmc)
        if not k32.K32GetProcessMemoryInfo(h, ctypes.byref(pmc), pmc.cb):
            return None
        c, e, kt, ut = wt.FILETIME(), wt.FILETIME(), wt.FILETIME(), wt.FILETIME()
        k32.GetProcessTimes(h, ctypes.byref(c), ctypes.byref(e), ctypes.byref(kt), ctypes.byref(ut))
        ticks = lambda ft: (ft.dwHighDateTime << 32 | ft.dwLowDateTime) / 1e7
        return pmc.WorkingSetSize, pmc.PeakWorkingSetSize, ticks(kt) + ticks(ut)
    finally:
        k32.CloseHandle(h)


class WinMonitor:
    """Sums working sets of processes with the given exe names."""

    def __init__(self, names, exclude=()):
        self.names = {n.lower() for n in names}
        self.exclude = set(exclude)
        self.stop = threading.Event()
        self.peak = 0
        self.peaks = {}
        self.cpu = {}
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def loop(self):
        while True:
            total = 0
            for pid, name in win_processes():
                if name not in self.names or pid in self.exclude:
                    continue
                s = win_sample(pid)
                if s:
                    total += s[0]
                    self.peaks[pid] = max(self.peaks.get(pid, 0), s[1])
                    self.cpu[pid] = s[2]
            self.peak = max(self.peak, total)
            if self.stop.wait(0.2):
                return

    def finish(self):
        self.stop.set()
        self.thread.join()
        return {"peak_ws_mb": round(self.peak / 2**20, 1), "cpu_s": round(sum(self.cpu.values()), 2)}


class RemoteMonitor:
    """procmon.py on the server or in WSL; stopped by closing its stdin."""

    def __init__(self, argv):
        self.p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        time.sleep(1.5)  # let it take its baseline

    def finish(self):
        out, _ = self.p.communicate("", timeout=60)
        lines = [l for l in out.splitlines() if l.startswith("{")]
        return json.loads(lines[-1]) if lines else {}


def server_monitor(names=SERVER_NAMES):
    return RemoteMonitor(["ssh", HOST, f"python3 {SERVER}/procmon.py {names}"])


def wsl_monitor(names):
    return RemoteMonitor(["wsl", "-d", "Debian", "--", "python3", f"{WSL_LOCAL}/procmon.py", names])


# ---------------------------------------------------------------- helpers

def sh(argv, **kw):
    return subprocess.run(argv, check=True, text=True, capture_output=True, **kw).stdout


def ssh(cmd):
    return sh(["ssh", HOST, cmd])


def wsl(cmd):
    return sh(["wsl", "-d", "Debian", "--", "bash", "-lc", cmd])


def local_hash(path):
    return sh([sys.executable, "-I", os.path.join(HERE, "treehash.py"), path]).split()


def server_hash(path):
    return ssh(f"python3 {SERVER}/treehash.py {path}").split()


def wsl_hash(path):
    return wsl(f"python3 {WSL_LOCAL}/treehash.py {path}").split()


def rm_local(path):
    if os.path.exists(path):
        subprocess.run(["cmd", "/c", "rmdir", "/s", "/q", path.replace("/", "\\")], check=False)


# ---------------------------------------------------------------- tools
#
# Each tool returns a runner: run(dataset, direction) -> (argv | callable,
# local destination path or None). Paths are directories; every tool syncs
# the *contents* of source/ into destination/.

class Dsync:
    name = "dsync"
    client_names = ["dsync.exe", "ssh.exe"]
    local_kind = "win"

    def __init__(self, extra=(), name="dsync"):
        self.extra = list(extra)
        self.name = name

    def push(self, ds):
        return [DSYNC, "--json", *self.extra, f"{LOCAL}/{ds}/", f"{HOST}:{SERVER}/dst/{self.name}/{ds}/"]

    def pull(self, ds, dst):
        return [DSYNC, "--json", *self.extra, f"{HOST}:{SERVER}/src/{ds}/", f"{dst}/"]


class Rsync:
    client_names = "rsync,ssh"
    local_kind = "wsl"

    def __init__(self, extra=(), name="rsync"):
        self.extra = " ".join(extra)
        self.name = name

    # Measured from inside WSL (each wsl.exe gets its own PID namespace).
    def wrap(self, cmd):
        return ["wsl", "-d", "Debian", "--", "python3", f"{WSL_LOCAL}/measure.py", "--",
                "bash", "-lc", cmd]

    def push(self, ds):
        return self.wrap(f"rsync -a --mkpath {self.extra} {WSL_LOCAL}/{ds}/ {HOST}:{SERVER}/dst/{self.name}/{ds}/")

    def pull(self, ds, dst):
        return self.wrap(f"rsync -a --mkpath {self.extra} {HOST}:{SERVER}/src/{ds}/ {dst}/")


class Rclone:
    name = "rclone"
    client_names = ["rclone.exe"]
    local_kind = "win"
    flags = [f"--sftp-host={HOST_IP}", "--sftp-user=root", f"--sftp-key-file={KEY}", "-q"]

    def push(self, ds):
        return [RCLONE, "copy", *self.flags, f"{LOCAL}/{ds}", f":sftp:{SERVER}/dst/rclone/{ds}"]

    def pull(self, ds, dst):
        return [RCLONE, "copy", *self.flags, f":sftp:{SERVER}/src/{ds}", dst]


class Mutagen:
    """One-way-replica session; done when the first sync cycle completed."""

    name = "mutagen"
    client_names = ["mutagen.exe", "ssh.exe"]
    local_kind = "win"

    def _session(self, alpha, beta):
        def run():
            subprocess.run([MUTAGEN, "sync", "terminate", "bench"], capture_output=True)
            sh([MUTAGEN, "sync", "create", "--name=bench", "--mode=one-way-replica",
                "--no-ignore-vcs", alpha, beta])
            while True:
                out = sh([MUTAGEN, "sync", "list", "bench", "--template", "{{json .}}"])
                state = json.loads(out)[0]
                if state.get("successfulCycles", 0) >= 1:
                    break
                problems = state.get("alphaState", {}).get("scanProblems") or state.get("lastError")
                if state.get("lastError"):
                    raise RuntimeError(f"mutagen: {state['lastError']}")
                time.sleep(0.25)
            subprocess.run([MUTAGEN, "sync", "terminate", "bench"], capture_output=True)
        return run

    def push(self, ds):
        return self._session(f"{LOCAL}/{ds}", f"{HOST}:{SERVER}/dst/mutagen/{ds}")

    def pull(self, ds, dst):
        return self._session(f"{HOST}:{SERVER}/src/{ds}", dst)


TOOLS = {
    "dsync": Dsync(),
    "dsync-ssh": Dsync(["--transport", "ssh"], name="dsync-ssh"),
    "rsync": Rsync(),
    "rsync-z": Rsync(["-z", "--zc=zstd", "--zl=3"], name="rsync-z"),
    "rclone": Rclone(),
    "mutagen": Mutagen(),
}


# ---------------------------------------------------------------- driver

def done_keys():
    if not os.path.exists(RESULTS):
        return set()
    with open(RESULTS) as f:
        return {json.loads(l)["key"] for l in f if l.strip()}


def record(row):
    os.makedirs(os.path.dirname(RESULTS), exist_ok=True)
    with open(RESULTS, "a") as f:
        f.write(json.dumps(row) + "\n")
    print(json.dumps(row), flush=True)


def measure(tool, cmd, key):
    client_exclude = ()
    srv = server_monitor()
    client_exclude = (srv.p.pid,)
    if tool.local_kind == "wsl":
        cli = None  # measure.py inside the command
    else:
        if isinstance(tool, Mutagen):
            subprocess.run([MUTAGEN, "daemon", "start"], capture_output=True)
        cli = WinMonitor(tool.client_names, exclude=client_exclude)
    t0 = time.time()
    if callable(cmd):
        cmd()
        out, code = "", 0
    else:
        p = subprocess.run(cmd, capture_output=True, text=True)
        out, code = p.stdout + p.stderr, p.returncode
    wall = time.time() - t0
    if cli is None:
        lines = [l for l in out.splitlines() if l.startswith("MEASURE ")]
        client = json.loads(lines[-1][8:]) if lines else {}
    else:
        client = cli.finish()
    server = srv.finish()
    if isinstance(tool, Mutagen):
        subprocess.run([MUTAGEN, "daemon", "stop"], capture_output=True)
    if code != 0:
        print(f"{key}: exit {code}\n{out[-2000:]}", flush=True)
    return {"wall_s": round(wall, 2), "exit": code, "client": client, "server": server,
            "output": out[-600:]}


def run_tool(tool, datasets, directions):
    done = done_keys()
    for ds in datasets:
        expect = EXPECTED[ds]
        # push: from scratch, then delta against a slightly older destination
        dst = f"{SERVER}/dst/{tool.name}/{ds}"
        if "push" in directions and not {f"{tool.name}/{ds}/push/full", f"{tool.name}/{ds}/push/delta"} <= done:
            ssh(f"rm -rf {SERVER}/dst/{tool.name} && mkdir -p {SERVER}/dst/{tool.name}")
            for phase in ("full", "delta"):
                key = f"{tool.name}/{ds}/push/{phase}"
                if phase == "delta":
                    ssh(f"python3 {SERVER}/mutate.py {ds} {dst}")
                    time.sleep(1)
                row = measure(tool, tool.push(ds), key)
                got = server_hash(dst)
                record({"key": key, "tool": tool.name, "dataset": ds, "direction": "push",
                        "phase": phase, "ok": got == expect, **row})
            ssh(f"rm -rf {SERVER}/dst/{tool.name}")
        # pull
        if "pull" in directions and not {f"{tool.name}/{ds}/pull/full", f"{tool.name}/{ds}/pull/delta"} <= done:
            if tool.local_kind == "wsl":
                local = f"{WSL_LOCAL}/pull/{tool.name}/{ds}"
                wsl(f"rm -rf {WSL_LOCAL}/pull/{tool.name}")
                hasher, mutate = wsl_hash, lambda: wsl(f"python3 {WSL_LOCAL}/mutate.py {ds} {local}")
            else:
                local = f"{LOCAL}/pull/{tool.name}/{ds}"
                rm_local(f"{LOCAL}/pull/{tool.name}")
                os.makedirs(local, exist_ok=True)
                hasher = local_hash
                mutate = lambda: sh([sys.executable, "-I", os.path.join(HERE, "mutate.py"), ds, local])
            for phase in ("full", "delta"):
                key = f"{tool.name}/{ds}/pull/{phase}"
                if phase == "delta":
                    mutate()
                    time.sleep(1)
                row = measure(tool, tool.pull(ds, local), key)
                got = hasher(local)
                record({"key": key, "tool": tool.name, "dataset": ds, "direction": "pull",
                        "phase": phase, "ok": got == expect, **row})
            if tool.local_kind == "wsl":
                wsl(f"rm -rf {WSL_LOCAL}/pull/{tool.name}")
            else:
                rm_local(f"{LOCAL}/pull/{tool.name}")


def sources(present, datasets):
    """The server's disk cannot hold the pull sources and a push destination
    with its delta temp copy at once: push runs without them."""
    if not present:
        ssh(f"rm -rf {SERVER}/src")
        return
    for ds in datasets:
        if server_hash(f"{SERVER}/src/{ds}") != EXPECTED[ds]:
            sh([DSYNC, "-q", f"{LOCAL}/{ds}/", f"{HOST}:{SERVER}/src/{ds}/"])
            assert server_hash(f"{SERVER}/src/{ds}") == EXPECTED[ds]


def main():
    args = sys.argv[1:]
    datasets, directions = DATASETS, ["push", "pull"]
    while args and args[0].startswith("--"):
        opt, value = args.pop(0)[2:].split("=", 1)
        if opt == "datasets":
            datasets = value.split(",")
        elif opt == "directions":
            directions = value.split(",")
    names = args or list(TOOLS)
    for direction in directions:
        sources(direction == "pull", datasets)
        for name in names:
            print(f"=== {name} {direction}", flush=True)
            try:
                run_tool(TOOLS[name], datasets, [direction])
            except Exception as e:  # keep going with the next tool
                print(f"{name} failed: {e}", flush=True)


if __name__ == "__main__":
    main()
