"""Verify effective Linux confinement before importing any installed handler code."""

from __future__ import annotations

import ctypes
import errno
import json
import os
import resource
import runpy
import sys
from pathlib import Path


def verify_confinement() -> None:
    """Fail closed on missing/ignored cgroups, namespaces, mount or syscall controls."""
    if sys.platform != "linux" or os.getuid() != 65532 or os.getgid() != 65532:
        raise RuntimeError("worker_confinement_unavailable")
    status = dict(
        line.split(":", 1)
        for line in Path("/proc/self/status").read_text().splitlines()
        if ":" in line
    )
    if (
        int(status["CapEff"].strip(), 16) != 0
        or int(status["CapBnd"].strip(), 16) != 0
        or status["NoNewPrivs"].strip() != "1"
        or status["Seccomp"].strip() != "2"
    ):
        raise RuntimeError("worker_confinement_unavailable")
    cgroup = Path("/sys/fs/cgroup")
    memory = int((cgroup / "memory.max").read_text())
    pids = int((cgroup / "pids.max").read_text())
    quota, period = map(int, (cgroup / "cpu.max").read_text().split())
    if not (
        0 < memory <= 268435456
        and 0 < pids <= 64
        and 0 < quota <= period
        and int((cgroup / "memory.swap.max").read_text()) == 0
    ):
        raise RuntimeError("worker_confinement_unavailable")
    mounts: dict[str, tuple[set[str], set[str]]] = {}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, right = line.split(" - ")
        fields = left.split()
        mounts[fields[4]] = (set(fields[5].split(",")), set(right.split()[2].split(",")))
    if "ro" not in mounts["/"][0] or "ro" not in mounts["/input"][0]:
        raise RuntimeError("worker_confinement_unavailable")
    for path, maximum in (("/tmp", 67108864), ("/output", 16777216)):  # noqa: S108 - verified private tmpfs
        options, _ = mounts[path]
        filesystem = os.statvfs(path)
        if not {"noexec", "nosuid", "nodev"} <= options or (
            filesystem.f_blocks * filesystem.f_frsize > maximum
        ):
            raise RuntimeError("worker_confinement_unavailable")
    if {entry.name for entry in Path("/sys/class/net").iterdir()} != {"lo"}:
        raise RuntimeError("worker_confinement_unavailable")
    # Seccomp mode alone could describe an allow-all filter. Exercise an operation
    # denied by the pinned profile before letting untrusted code run.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.unshare(0x10000000) != -1 or ctypes.get_errno() != errno.EPERM:
        raise RuntimeError("worker_confinement_unavailable")


def main() -> int:
    """Probe the exact image or execute its fixed script after confinement verification."""
    try:
        verify_confinement()
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        resource.setrlimit(resource.RLIMIT_FSIZE, (16777216, 16777216))
        resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
        if sys.argv[1:] == ["--probe"]:
            print(json.dumps({"confinement": "verified"}), flush=True)
        else:
            script = sys.argv[1]
            if sys.argv[2:] == ["--decision"]:
                from mycelial.worker_channel import prepare_decision_channel

                prepare_decision_channel()
            elif len(sys.argv) != 2:
                return 2
            runpy.run_path(script, run_name="__main__")
        return 0
    except OSError, ValueError, KeyError, RuntimeError:
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
