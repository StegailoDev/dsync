#!/usr/bin/env python3
"""Benchmark driver: a Windows or Linux client against a Linux server over SSH.

For every tool, dataset and direction it runs a sync from scratch, then makes
the destination slightly older (mutate.py) and syncs again (delta). Each run
records wall time, peak memory and CPU of the tool's processes on both ends,
bytes on the server's network interface, and checks that the destination
tree is identical to the source (treehash.py).

usage: BENCH_HOST=server python run.py [OPTIONS] [TOOL ...]

  --runs=N                repeat everything N times (default 1)
  --datasets=video,csv    only these datasets
  --directions=push,pull  only these directions
  --out=FILE              results (default: results/results.jsonl)

Results are appended; finished runs are skipped, so it can be restarted.
Run setup.py first, see README.md.
"""
import json
import os
import shutil
import subprocess
import sys
import threading
import time

import common as c
from common import DATA, DATASETS, DSYNC, HERE, MUTAGEN, RCLONE, WINDOWS, WORK, WSL_DIR, sh, ssh, wsl

HOST = c.host()
SERVER = None  # set in main()
SERVER_DSYNC = None
SERVER_NAMES = "sshd,sshd-session,sshd-auth,bash,sh,dsync,rsync,mutagen-agent,sftp-server"


# ---------------------------------------------------------------- Windows monitor

if WINDOWS:
    import ctypes
    import ctypes.wintypes as wt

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
    k32.OpenProcess.argtypes = [wt.DWORD, wt.BOOL, wt.DWORD]
    k32.CreateToolhelp32Snapshot.restype = wt.HANDLE
    for f in (k32.CloseHandle, k32.Process32FirstW, k32.Process32NextW, k32.K32GetProcessMemoryInfo):
        f.argtypes = [wt.HANDLE] + [ctypes.c_void_p] * (0 if f is k32.CloseHandle else 1)
    k32.K32GetProcessMemoryInfo.argtypes = [wt.HANDLE, ctypes.c_void_p, wt.DWORD]
    k32.GetProcessTimes.argtypes = [wt.HANDLE] + [ctypes.c_void_p] * 4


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
    """procmon.py here or on the server; stopped by closing its stdin."""

    def __init__(self, argv):
        self.p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        time.sleep(1.5)  # let it take its baseline

    def finish(self):
        out, _ = self.p.communicate("", timeout=60)
        lines = [l for l in out.splitlines() if l.startswith("{")]
        return json.loads(lines[-1]) if lines else {}


def server_monitor():
    return RemoteMonitor(["ssh", HOST, f"python3 {SERVER}/procmon.py {SERVER_NAMES}"])


# ---------------------------------------------------------------- helpers

def server_hash(path):
    return ssh(f"python3 {SERVER}/treehash.py {path}").split()


def ssh_settings():
    """Address, port, user and key of the server, for rclone's own SSH client."""
    found = {}
    for line in sh(["ssh", "-G", HOST]).splitlines():
        key, _, value = line.partition(" ")
        value = os.path.expanduser(value)
        if key == "identityfile" and not os.path.exists(value):
            continue
        found.setdefault(key, value)
    return found


# ---------------------------------------------------------------- tools
#
# Every tool syncs the *contents* of a source directory into a destination
# directory. push() and pull() return a command line or a function.

class Dsync:
    name = "dsync"
    client_names = ["dsync", "ssh"]

    def __init__(self, extra=(), name="dsync"):
        self.extra = list(extra)
        self.name = name

    def push(self, ds):
        return [DSYNC, "--json", "--remote-dsync", SERVER_DSYNC, *self.extra, f"{DATA}/{ds}/", f"{HOST}:{SERVER}/dst/{self.name}/{ds}/"]

    def pull(self, ds, dst):
        return [DSYNC, "--json", "--remote-dsync", SERVER_DSYNC, *self.extra, f"{HOST}:{SERVER}/src/{ds}/", f"{dst}/"]


class Rsync:
    """Native on Linux. There is none for Windows, so there it runs in WSL, with
    its data on WSL's own disk."""

    client_names = ["rsync", "ssh"]
    in_wsl = WINDOWS

    def __init__(self, extra=(), name="rsync"):
        self.extra = list(extra)
        self.name = name

    def command(self, source, destination):
        argv = ["rsync", "-a", *self.extra, source, destination]
        if self.in_wsl:
            # Every wsl.exe has its own process namespace: measure from inside.
            return c.wsl_argv("python3", f"{WSL_DIR}/measure.py", "--", *argv)
        return argv

    def push(self, ds):
        source = f"{WSL_DIR}/data" if self.in_wsl else DATA
        return self.command(f"{source}/{ds}/", f"{HOST}:{SERVER}/dst/{self.name}/{ds}/")

    def pull(self, ds, dst):
        return self.command(f"{HOST}:{SERVER}/src/{ds}/", f"{dst}/")


class Rclone:
    name = "rclone"
    client_names = ["rclone"]

    @property
    def flags(self):
        s = ssh_settings()
        flags = [f"--sftp-host={s['hostname']}", f"--sftp-port={s['port']}", f"--sftp-user={s['user']}", "-q"]
        return flags + ([f"--sftp-key-file={s['identityfile']}"] if "identityfile" in s else [])

    def push(self, ds):
        return [RCLONE, "copy", *self.flags, f"{DATA}/{ds}", f":sftp:{SERVER}/dst/rclone/{ds}"]

    def pull(self, ds, dst):
        return [RCLONE, "copy", *self.flags, f":sftp:{SERVER}/src/{ds}", dst]


class Mutagen:
    """One-way-replica session; done when the first sync cycle completed."""

    name = "mutagen"
    client_names = ["mutagen", "ssh"]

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
                if state.get("lastError"):
                    raise RuntimeError(f"mutagen: {state['lastError']}")
                time.sleep(0.25)
            subprocess.run([MUTAGEN, "sync", "terminate", "bench"], capture_output=True)
        return run

    def push(self, ds):
        return self._session(f"{DATA}/{ds}", f"{HOST}:{SERVER}/dst/mutagen/{ds}")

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

def done_keys(results):
    if not os.path.exists(results):
        return set()
    with open(results) as f:
        return {json.loads(line)["key"] for line in f if line.strip()}


def record(results, row):
    os.makedirs(os.path.dirname(results), exist_ok=True)
    with open(results, "a", newline="\n") as f:
        f.write(json.dumps(row) + "\n")
    print(json.dumps({k: row[k] for k in ("key", "ok", "wall_s", "client", "server")}), flush=True)


def measure(tool, cmd, key):
    srv = server_monitor()
    if getattr(tool, "in_wsl", False):
        cli = None  # measure.py inside the command
    elif WINDOWS:
        cli = WinMonitor([n + ".exe" for n in tool.client_names], exclude=(srv.p.pid,))
    else:
        cli = RemoteMonitor([sys.executable, os.path.join(HERE, "procmon.py"), ",".join(tool.client_names)])
    if isinstance(tool, Mutagen):
        subprocess.run([MUTAGEN, "daemon", "start"], capture_output=True)
    out, code, client = "", 0, {}
    try:
        t0 = time.time()
        if callable(cmd):
            cmd()
        else:
            p = subprocess.run(cmd, capture_output=True, text=True)
            out, code = p.stdout + p.stderr, p.returncode
        wall = time.time() - t0
    finally:
        # Also when the tool failed, so that no monitor is left behind.
        if cli:
            client = cli.finish()
        server = srv.finish()
        if isinstance(tool, Mutagen):
            subprocess.run([MUTAGEN, "daemon", "stop"], capture_output=True)
    if not cli:
        lines = [line for line in out.splitlines() if line.startswith("MEASURE ")]
        client = json.loads(lines[-1][8:]) if lines else {}
    if code != 0:
        print(f"{key}: exit {code}\n{out[-2000:]}", flush=True)
    return {"wall_s": round(wall, 2), "exit": code, "client": client, "server": server,
            "output": out[-600:]}


def settle(tool):
    """Writes what the preparation left in memory to the disks."""
    ssh("sync")
    if getattr(tool, "in_wsl", False):
        wsl("sync")
    elif not WINDOWS:
        os.sync()
    time.sleep(1)


def pull_place(tool, ds):
    """Where a tool downloads to: (directory, clear, treehash, mutate)."""
    if getattr(tool, "in_wsl", False):
        base = f"{WSL_DIR}/pull"
        path = f"{base}/{ds}"
        return (path,
                lambda: wsl(f"rm -rf {base} && mkdir -p {path}"),
                lambda: wsl(f"python3 {WSL_DIR}/treehash.py {path}").split(),
                lambda: wsl(f"python3 {WSL_DIR}/mutate.py {ds} {path}"))
    base = os.path.join(WORK, "pull")
    path = os.path.join(base, ds)

    def clear():
        shutil.rmtree(base, ignore_errors=True)
        os.makedirs(path)

    return (path, clear, lambda: c.treehash(path),
            lambda: sh([sys.executable, "-I", os.path.join(HERE, "mutate.py"), ds, path]))


def run_tool(tool, ds, direction, run, expect, results):
    """One sync from scratch and one with small changes."""
    suffix = "" if run == 1 else f"/{run}"
    keys = {phase: f"{tool.name}/{ds}/{direction}/{phase}{suffix}" for phase in ("full", "delta")}
    if set(keys.values()) <= done_keys(results):
        return
    if direction == "push":
        path = f"{SERVER}/dst/{tool.name}/{ds}"

        def clear():
            ssh(f"rm -rf {SERVER}/dst && mkdir -p {path}")

        digest, mutate = lambda: server_hash(path), lambda: ssh(f"python3 {SERVER}/mutate.py {ds} {path}")
        cmd = tool.push(ds)
    else:
        path, clear, digest, mutate = pull_place(tool, ds)
        cmd = tool.pull(ds, path)
    clear()
    for phase, key in keys.items():
        if phase == "delta":
            mutate()
        settle(tool)
        row = measure(tool, cmd, key)
        record(results, {"key": key, "tool": tool.name, "dataset": ds, "direction": direction, "phase": phase,
                         "run": run, "ok": row["exit"] == 0 and digest() == expect["tree"],
                         "bytes": expect["bytes"], **row})
    clear()


def sources(present, datasets, expect):
    """Pull runs need the data on the server. Push runs do without, because a
    small server's disk may not hold the data twice."""
    if not present:
        ssh(f"rm -rf {SERVER}/src")
        return
    ssh(f"rm -rf {SERVER}/dst")
    for ds in datasets:
        path = f"{SERVER}/src/{ds}"
        ssh(f"mkdir -p {path}")
        if server_hash(path) != expect[ds]["tree"]:
            sh([DSYNC, "-q", "--remote-dsync", SERVER_DSYNC, f"{DATA}/{ds}/", f"{HOST}:{path}/"])
            if server_hash(path) != expect[ds]["tree"]:
                sys.exit(f"could not copy {ds} to the server")


def tree_size(path):
    return sum(os.path.getsize(os.path.join(d, n)) for d, _, names in os.walk(path) for n in names)


def main():
    global SERVER, SERVER_DSYNC
    datasets, directions, runs = DATASETS, ["push", "pull"], 1
    results = os.path.join(HERE, "results", "results.jsonl")
    names = []
    for arg in sys.argv[1:]:
        option, _, value = arg.partition("=")
        if option == "--datasets":
            datasets = value.split(",")
        elif option == "--directions":
            directions = value.split(",")
        elif option == "--runs":
            runs = int(value)
        elif option == "--out":
            results = os.path.abspath(value)
        elif arg in TOOLS:
            names.append(arg)
        else:
            sys.exit(f"{__doc__}\ntools: {', '.join(TOOLS)}")
    SERVER = c.server_dir()
    SERVER_DSYNC = f"{SERVER}/bin/dsync"
    expect = {}
    for ds in datasets:
        path = os.path.join(DATA, ds)
        expect[ds] = {"tree": c.treehash(path), "bytes": tree_size(path)}
    failed = 0
    for direction in directions:
        sources(direction == "pull", datasets, expect)
        for run in range(1, runs + 1):
            for name in names or TOOLS:
                for ds in datasets:
                    print(f"=== {name} {ds} {direction} {run}/{runs}", flush=True)
                    try:
                        run_tool(TOOLS[name], ds, direction, run, expect[ds], results)
                    except Exception as e:  # keep going with the next tool
                        failed += 1
                        print(f"{name} failed: {e}", flush=True)
    print(f"done; now: python report.py {results}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
