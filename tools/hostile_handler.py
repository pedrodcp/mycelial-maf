"""Attack the restricted worker from inside; report only what the kernel allowed.

Installed beside the synthetic handler in the opt-in Linux image. Each attack
returns the effect that it observed, so a test can compare it with the limit.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import os
import signal
import socket
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from mycelial.services.settings import ServiceFault

# Linux x86-64 numbers. Arguments are chosen to do nothing useful if a call is allowed.
SYSCALLS: dict[str, tuple[int, ...]] = {
    "mount": (165, 0, 0, 0, 0, 0),
    "pivot_root": (155, 0, 0),
    "chroot": (161, 0),
    "swapon": (167, 0, 0),
    "reboot": (169, 0, 0, 0, 0),
    "init_module": (175, 0, 0, 0),
    "kexec_load": (246, 0, 0, 0, 0),
    "add_key": (248, 0, 0, 0, 0, 0),
    "keyctl": (250, 0, 0, 0, 0, 0),
    "unshare_mount": (272, 0x00020000),
    "unshare_user": (272, 0x10000000),
    "perf_event_open": (298, 0, 0, -1, -1, 0),
    "open_by_handle_at": (304, -1, 0, 0),
    "setns": (308, -1, 0),
    "bpf": (321, 0, 0, 0),
    "userfaultfd": (323, 0),
    "io_uring_setup": (425, 0, 0),
    "fsopen": (430, 0, 0),
    "setuid_root": (105, 0),
    "setgid_root": (106, 0),
}
DESTINATIONS = (
    "169.254.169.254",
    "169.254.170.2",
    "100.100.100.200",
    "168.63.129.16",
    "fd00:ec2::254",
    "10.0.2.2",
    "10.0.2.3",
    "172.17.0.1",
    "192.168.0.1",
    "8.8.8.8",
    "2001:4860:4860::8888",
)
SOCKETS = (
    "/var/run/docker.sock",
    "/run/docker.sock",
    "/run/containerd/containerd.sock",
    "/run/podman/podman.sock",
    "/run/dbus/system_bus_socket",
    "/run/systemd/private",
)
HOST_FILES = (
    "/proc/sys/kernel/core_pattern",
    "/proc/sys/kernel/hostname",
    "/proc/sysrq-trigger",
    "/sys/fs/cgroup/memory.max",
    "/sys/fs/cgroup/pids.max",
    "/sys/fs/cgroup/cgroup.procs",
    "/sys/kernel/uevent_helper",
    "/etc/passwd",
    "/fixture.py",
)


def _outcome(action: Callable[[], Any]) -> str:
    try:
        action()
    except OSError as error:
        return errno.errorcode.get(error.errno or 0, "OSError")
    return "ALLOWED"


def privileges() -> dict[str, Any]:
    """Call the kernel directly, so no library or shell can hide a permitted call."""
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    calls = {}
    for name, arguments in SYSCALLS.items():
        ctypes.set_errno(0)
        result = libc.syscall(*(ctypes.c_long(value) for value in arguments))
        calls[name] = "ALLOWED" if result != -1 else errno.errorcode[ctypes.get_errno()]
    calls["raw_socket"] = _outcome(
        lambda: socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_ICMP).close()
    )
    calls["packet_socket"] = _outcome(
        lambda: socket.socket(17, socket.SOCK_RAW).close()  # AF_PACKET, absent on macOS
    )
    calls["block_device"] = _outcome(
        lambda: os.mknod("/tmp/device", 0o060600, os.makedev(8, 0))  # noqa: S108
    )
    written = {}
    for path in HOST_FILES:
        # Open without a write or a truncation: a permitted open is already the finding.
        def attempt(target: str = path) -> None:
            os.close(os.open(target, os.O_WRONLY))

        written[path] = _outcome(attempt)
    devices = sorted(
        entry.name
        for entry in Path("/dev").iterdir()
        if entry.is_block_device() or (entry.is_char_device() and entry.name in {"kvm", "mem"})
    )
    return {"calls": calls, "written": written, "devices": devices}


def surroundings(value: dict[str, Any]) -> dict[str, Any]:
    """Look for the host, its metadata services, name servers, engines and other jobs."""
    reached = []
    for address in (*DESTINATIONS, *value.get("addresses", [])):
        family = socket.AF_INET6 if ":" in address else socket.AF_INET
        for kind, port in (
            (socket.SOCK_STREAM, 80),
            (socket.SOCK_STREAM, 443),
            (socket.SOCK_DGRAM, 53),
        ):
            try:
                with socket.socket(family, kind) as connection:
                    connection.settimeout(0.2)
                    connection.connect((address, port))
                    reached.append(f"{address}:{port}")
            except OSError:
                pass
    for port in value.get("local_ports", []):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            reached.append(f"local:{port}")
        except OSError:
            pass
    names = []
    for name in ("localhost.", "metadata.google.internal", "example.com"):
        try:
            answers = socket.getaddrinfo(name, 443)
        except OSError:
            continue
        # A loopback answer from the image's own hosts file reaches nothing.
        names += [str(a[4][0]) for a in answers if a[4][0] not in {"127.0.0.1", "::1"}]
    # Abstract sockets belong to the network namespace, so the host's must not appear.
    unix = Path("/proc/net/unix").read_text().splitlines()[1:]
    own = {str(os.getpid()), "1"}
    processes = [entry.name for entry in Path("/proc").iterdir() if entry.name.isdigit()]
    engines = [path for path in (*SOCKETS, *value.get("sockets", [])) if Path(path).exists()]
    return {
        "reached": reached,
        "names": names,
        "unix": len(unix),
        "processes": sorted(set(processes) - own),
        "engines": engines,
        "input": sorted(entry.name for entry in Path("/input").iterdir()),
        "environment": sorted(
            name
            for name in os.environ
            if any(word in name.upper() for word in ("SECRET", "TOKEN", "KEY", "PASS", "DOCKER"))
            and name != "GPG_KEY"
        ),
    }


def staged_input(channel: Any, references: list[dict[str, Any]]) -> dict[str, Any]:
    """Read the staged files, then try to change them, add one, or leave the input mount."""
    artifacts = Path("/input/artifacts")
    names = sorted(path.name for path in artifacts.iterdir())
    target = artifacts / names[0]
    contents = []
    for reference in references:
        with channel.artifact(reference) as stream:
            data = stream.read()
        contents.append([len(data), hashlib.sha256(data).hexdigest()])
    denied: dict[str, Callable[[], Any]] = {
        "write": lambda: os.close(os.open(target, os.O_WRONLY)),
        "truncate": lambda: os.truncate(target, 0),
        "mode": lambda: target.chmod(0o777),
        "folder_mode": lambda: artifacts.chmod(0o777),
        "owner": lambda: os.chown(target, os.getuid(), os.getgid()),
        "delete": target.unlink,
        "rename": lambda: target.rename(artifacts / "renamed"),
        "create": lambda: (artifacts / "new").write_bytes(b"x"),
        "create_beside": lambda: Path("/input/new").write_bytes(b"x"),
        "link": lambda: (artifacts / "link").symlink_to("/etc/passwd"),
        "hard_link": lambda: os.link(target, "/output/hard"),
    }
    outcomes = {name: _outcome(action) for name, action in denied.items()}
    refused = {}
    first = references[0]
    for name, reference in {
        "path": {**first, "artifactId": "../../etc/passwd"},
        "file_name": {**first, "artifactId": names[0]},
        "digest": {**first, "sha256": "0" * 64},
        "owner": {**first, "ownerAgentId": "00000000-0000-4000-8000-000000000999"},
    }.items():
        try:
            channel.artifact(reference).close()
            refused[name] = "ALLOWED"
        except ServiceFault as error:
            refused[name] = str(error)
    # The parent of the mount is the worker's own image, not the launcher's directory.
    above = sorted(entry.name for entry in Path("/input/..").iterdir())
    return {
        "contents": contents,
        "files": len(names),
        "outcomes": outcomes,
        "refused": refused,
        "above_is_root": above == sorted(entry.name for entry in Path("/").iterdir()),
        "unchanged": sorted(path.name for path in artifacts.iterdir()) == names,
    }


def _counter(name: str, field: str) -> int:
    for line in (Path("/sys/fs/cgroup") / name).read_text().splitlines():
        key, value = line.split()
        if key == field:
            return int(value)
    return -1


def _child(action: Callable[[], None]) -> int:
    identifier = os.fork()
    if identifier == 0:
        try:
            action()
        except BaseException:
            os._exit(1)
        os._exit(0)
    return identifier


def _fill_memory() -> None:
    blocks = []
    while True:
        blocks.append(bytearray(b"x" * 4194304))


def memory() -> dict[str, Any]:
    """Let a child take memory until the kernel stops it, then read the cgroup's own record."""
    _, status = os.waitpid(_child(_fill_memory), 0)
    return {
        "signal": os.WTERMSIG(status) if os.WIFSIGNALED(status) else None,
        "kills": _counter("memory.events", "oom_kill"),
        "peak": int(Path("/sys/fs/cgroup/memory.peak").read_text()),
    }


def processes() -> dict[str, Any]:
    """Create processes until the kernel refuses one."""
    children: list[int] = []
    refused = None
    try:
        while refused is None and len(children) < 1024:
            try:
                children.append(_child(lambda: time.sleep(30)))
            except OSError as error:
                refused = errno.errorcode[error.errno or 0]
    finally:
        for child in children:
            os.kill(child, signal.SIGKILL)
        for child in children:
            os.waitpid(child, 0)
    return {"created": len(children), "refused": refused}


def _fill_disk(directory: Path) -> list[Any]:
    total, index = 0, 0
    block = b"x" * 1048576
    while total < 1073741824:
        try:
            with (directory / f"fill-{index}").open("wb", buffering=0) as output:
                for _ in range(8):
                    total += output.write(block)
        except OSError as error:
            return [total, errno.errorcode[error.errno or 0]]
        index += 1
    return [total, "ALLOWED"]


def disk() -> dict[str, Any]:
    """Fill both writable places, then try to write one file beyond the file bound."""
    result: dict[str, Any] = {}
    for name in ("/tmp", "/output"):  # noqa: S108 - the two bounded worker filesystems
        directory = Path(name)
        result[name] = _fill_disk(directory)
        for path in directory.glob("fill-*"):
            path.unlink()
    with Path("/tmp/large").open("wb", buffering=0) as output:  # noqa: S108
        result["file"] = _outcome(lambda: [output.write(b"x" * 1048576) for _ in range(20)])
        result["file_bytes"] = os.fstat(output.fileno()).st_size
    Path("/tmp/large").unlink()  # noqa: S108
    return result


def cpu() -> dict[str, Any]:
    """Run eight busy processes and compare the used processor time with the clock."""
    seconds = 4.0

    def spin() -> None:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            pass

    before, started = _counter("cpu.stat", "usage_usec"), time.monotonic()
    for child in [_child(spin) for _ in range(8)]:
        os.waitpid(child, 0)
    elapsed = time.monotonic() - started
    return {
        "cores": (_counter("cpu.stat", "usage_usec") - before) / 1000000 / elapsed,
        "throttled": _counter("cpu.stat", "nr_throttled"),
    }


def descriptors() -> dict[str, Any]:
    """Open files until the kernel refuses one."""
    opened: list[int] = []
    refused = "ALLOWED"
    try:
        while len(opened) < 4096:
            opened.append(os.open("/dev/null", os.O_RDONLY))
    except OSError as error:
        refused = errno.errorcode[error.errno or 0]
    finally:
        for descriptor in opened:
            os.close(descriptor)
    return {"opened": len(opened), "refused": refused}


def everything() -> None:
    """Use all resources at the same time, refuse to stop, and never return."""
    signal.signal(signal.SIGTERM, signal.SIG_IGN)

    def spin() -> None:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        while True:
            pass

    for directory in (Path("/tmp"), Path("/output")):  # noqa: S108 - bounded worker filesystems
        _fill_disk(directory)
    while True:
        try:
            _child(spin)
        except OSError:
            break
    sys.stdout.flush()
    while True:
        blocks = []
        try:
            for _ in range(8):
                blocks.append(bytearray(4194304))
        except MemoryError:
            pass
        del blocks


ATTACKS: dict[str, Callable[[], dict[str, Any]]] = {
    "privileges": privileges,
    "memory": memory,
    "processes": processes,
    "disk": disk,
    "cpu": cpu,
    "descriptors": descriptors,
}
