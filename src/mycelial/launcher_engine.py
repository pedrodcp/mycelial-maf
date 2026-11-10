"""Keep the rootless engine handle outside agents and workers.

Only this owner service translates installed catalog entries to Docker commands.
Neither received JSON nor worker stdout supplies arguments, paths or mounts.
"""

from __future__ import annotations

import json
import os
import re
import selectors
import subprocess
import time
from pathlib import Path
from typing import Any

from mycelial.launcher import InstalledContainer
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_value
from mycelial.worker_channel import OUTPUT_BYTES


class RootlessEngine:
    """Apply a single fixed reference profile; ignored controls are never accepted."""

    def __init__(self, socket: Path, seccomp: Path, seccomp_sha256: str) -> None:
        """Pin the operator's local socket and reviewed syscall profile."""
        import hashlib

        if not socket.is_absolute() or not seccomp.is_absolute() or "," in str(socket):
            raise ServiceFault("invalid_launcher_configuration")
        content = _read_file(seccomp, 1048576, private=False, integrity=True)
        if hashlib.sha256(content).hexdigest() != seccomp_sha256:
            raise ServiceFault("invalid_launcher_configuration")
        self.arguments = ["/usr/bin/docker", "--host", f"unix://{socket}"]
        self.seccomp = seccomp
        self.seccomp_sha256 = seccomp_sha256

    def command(self, *arguments: str, timeout: float = 10) -> bytes:
        """Bound trusted engine control calls; never expose backend output as diagnostics."""
        process: subprocess.Popen[bytes] | None = None
        try:
            process = subprocess.Popen(  # noqa: S603 - fixed CLI and internally constructed arguments
                [*self.arguments, *arguments],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env={"PATH": os.defpath},
            )
            if process.stdout is None or process.stderr is None:
                raise ServiceFault("launcher_engine_unavailable")
            output, errors = bytearray(), 0
            deadline = time.monotonic() + timeout
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ, "output")
                selector.register(process.stderr, selectors.EVENT_READ, "error")
                while selector.get_map():
                    if time.monotonic() >= deadline:
                        raise ServiceFault("launcher_engine_unavailable")
                    for key, _ in selector.select(min(0.1, max(0, deadline - time.monotonic()))):
                        data = os.read(key.fd, 65536)
                        if not data:
                            selector.unregister(key.fileobj)
                        elif key.data == "output":
                            output.extend(data)
                        else:
                            errors += len(data)
                        if len(output) > OUTPUT_BYTES + 65536 or errors > 65536:
                            raise ServiceFault("launcher_engine_unavailable")
            if process.wait(timeout=max(0.01, deadline - time.monotonic())) != 0:
                raise ServiceFault("launcher_engine_unavailable")
            return bytes(output)
        except OSError, subprocess.TimeoutExpired:
            raise ServiceFault("launcher_engine_unavailable") from None
        finally:
            if process is not None:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=1)
                for stream in (process.stdout, process.stderr):
                    if stream is not None:
                        stream.close()

    def ready(self, handler: InstalledContainer, directory: Path) -> None:
        """Probe the actual image and kernel, not just requested engine options."""
        import hashlib

        if (
            hashlib.sha256(
                _read_file(self.seccomp, 1048576, private=False, integrity=True)
            ).hexdigest()
            != self.seccomp_sha256
        ):
            raise ServiceFault("launcher_confinement_unavailable")
        info = json.loads(self.command("info", "--format", "{{json .}}"))
        if (
            "name=rootless" not in info["SecurityOptions"]
            or info["CgroupVersion"] != "2"
            or info["CgroupDriver"] != "systemd"
            or int(info["ServerVersion"].split(".")[0]) < 28
        ):
            raise ServiceFault("launcher_confinement_unavailable")
        name = "mycelial-probe-" + directory.name
        identifier = self.create(handler, name, directory, probe=True)
        try:
            result = self.command("start", "--attach", identifier, timeout=15)
            status = self.inspect(identifier)["State"]
            if (
                status["Running"]
                or status["ExitCode"] != 0
                or result.strip() != b'{"confinement": "verified"}'
            ):
                raise ServiceFault("launcher_confinement_unavailable")
        finally:
            # Probe containers carry no task identity and can be removed. Job
            # names/journals remain durable to prevent uncertain repeat launches.
            self.command("rm", "--force", identifier)

    def create(
        self,
        handler: InstalledContainer,
        name: str,
        directory: Path,
        *,
        probe: bool = False,
        deadline: float | None = None,
    ) -> str:
        """Use fresh private namespaces, no network, and only this job's readonly input."""
        deadline = time.monotonic() + 5 if deadline is None else deadline

        def remaining() -> float:
            value = deadline - time.monotonic()
            if value <= 0:
                raise ServiceFault("worker_launch_expired")
            return value

        image = handler.registration["imageDigest"]
        metadata = json.loads(self.command("image", "inspect", image, timeout=remaining()))[0]
        environment = metadata["Config"].get("Env") or []
        allowed = {
            "PATH",
            "LANG",
            "GPG_KEY",
            "PYTHON_VERSION",
            "PYTHON_SHA256",
            "PYTHONDONTWRITEBYTECODE",
            "PYTHONUNBUFFERED",
            "PYTHONMALLOC",
        }
        if (
            metadata["Id"] != image
            or metadata["Config"].get("Volumes")
            or any(value.split("=", 1)[0] not in allowed for value in environment)
        ):
            raise ServiceFault("unsafe_worker_image")
        directory.chmod(0o755)
        identifier = (
            self.command(
                "create",
                "--pull=never",
                "--name",
                name,
                "--network=none",
                "--read-only",
                "--user=65532:65532",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges=true",
                f"--security-opt=seccomp={self.seccomp}",
                "--cgroupns=private",
                "--cpus=1",
                "--memory=268435456",
                "--memory-swap=268435456",
                "--pids-limit=64",
                "--ulimit=nofile=128:128",
                "--ulimit=core=0:0",
                "--ulimit=fsize=16777216:16777216",
                "--ipc=none",
                "--shm-size=0",
                "--log-driver=none",
                "--no-healthcheck",
                "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=67108864,uid=65532,gid=65532,mode=0700",
                "--tmpfs=/output:rw,noexec,nosuid,nodev,size=16777216,uid=65532,gid=65532,mode=0700",
                "--mount",
                f"type=bind,src={directory},dst=/input,readonly,bind-recursive=disabled",
                "--workdir=/output",
                "--env=MYCELIAL_RESTRICTED_CHANNEL=1",
                "--entrypoint",
                handler.python,
                "--interactive",
                image,
                "-I",
                "-B",
                "-m",
                "mycelial._restricted_entrypoint",
                "--probe" if probe else handler.script,
                *(
                    ["--decision"]
                    if not probe and handler.registration["role"] != "capability"
                    else []
                ),
                timeout=remaining(),
            )
            .decode()
            .strip()
        )
        if re.fullmatch(r"[0-9a-f]{64}", identifier) is None:
            raise ServiceFault("launcher_engine_unavailable")
        self.verify(identifier, timeout=remaining())
        return identifier

    def inspect(self, identifier: str, *, timeout: float = 10) -> dict[str, Any]:
        """Use only engine-issued or internally generated identities."""
        return dict(json.loads(self.command("inspect", identifier, timeout=timeout))[0])

    def verify(self, identifier: str, *, timeout: float = 10) -> None:
        """Reject engine substitution, extra mounts, namespaces or privilege settings."""
        record = self.inspect(identifier, timeout=timeout)
        host, config = record["HostConfig"], record["Config"]
        mounts = record["Mounts"]
        if not (
            config["User"] == "65532:65532"
            and host["ReadonlyRootfs"]
            and not host["Privileged"]
            and host["NetworkMode"] == "none"
            and host["CgroupnsMode"] == "private"
            and host["PidMode"] == ""
            and host["IpcMode"] == "none"
            and not host["Devices"]
            and not host["CapAdd"]
            and host["CapDrop"] == ["ALL"]
            and host["Memory"] == host["MemorySwap"] == 268435456
            and host["NanoCpus"] == 1000000000
            and host["PidsLimit"] == 64
            and len(mounts) == 1
            and mounts[0]["Destination"] == "/input"
            and mounts[0]["Type"] == "bind"
            and not mounts[0]["RW"]
            and any(option.startswith("seccomp=") for option in host["SecurityOpt"])
            and "no-new-privileges=true" in host["SecurityOpt"]
        ):
            raise ServiceFault("launcher_confinement_unavailable")

    def attach(self, identifier: str) -> subprocess.Popen[bytes]:
        """Attach only job pipes; neither socket nor engine credentials enter a container."""
        return subprocess.Popen(  # noqa: S603 - engine-issued identity, fixed command
            [*self.arguments, "attach", "--sig-proxy=false", identifier],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={"PATH": os.defpath},
            close_fds=True,
        )

    def output(self, identifier: str, artifact: str, python: str) -> bytes:
        """Read a bounded regular tmpfs artifact through a fixed non-root helper.

        Docker's archive endpoint cannot reliably read rootless tmpfs output. The
        launcher owns this exact helper, executable and UUID argument; no received code,
        shell, host path or archive extraction is involved.
        """
        # Validate before composing a container path, even though callers already
        # validated the frame. No archive member is ever written to the host.
        from uuid import UUID

        if str(UUID(artifact)) != artifact:
            raise ServiceFault("invalid_worker_frame", 400)
        helper = (
            "import os,stat,sys\n"
            "fd=os.open('/output/'+sys.argv[1],os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)\n"
            "info=os.fstat(fd)\n"
            "if not stat.S_ISREG(info.st_mode) or info.st_size>16777216: sys.exit(2)\n"
            "with os.fdopen(fd,'rb') as source: data=source.read(16777217)\n"
            "if len(data)!=info.st_size: sys.exit(2)\n"
            "sys.stdout.buffer.write(data)\n"
        )
        result = self.command(
            "exec", "--user=65532:65532", identifier, python, "-I", "-B", "-c", helper, artifact
        )
        decode_value(result, max_bytes=OUTPUT_BYTES)
        return result

    def stop(self, identifier: str, *, deadline: float | None = None) -> bool:
        """Observe stopped state after bounded cooperative/forced stopping; errors stay unknown."""
        started = time.monotonic()
        deadline = started + 10 if deadline is None else deadline
        cooperative_deadline = min(started + 5, deadline)

        def remaining(end: float, maximum: float) -> float:
            value = min(maximum, end - time.monotonic())
            if value <= 0:
                raise ServiceFault("launcher_engine_unavailable")
            return value

        try:
            if self.inspect(identifier, timeout=remaining(cooperative_deadline, 1))["State"][
                "Running"
            ]:
                self.command(
                    "stop", "--time=4", identifier, timeout=remaining(cooperative_deadline, 5)
                )
            state = self.inspect(identifier, timeout=remaining(deadline, 1))["State"]
            return not state["Running"] and state["Status"] in {"exited", "created", "dead"}
        except ServiceFault:
            try:
                self.command("kill", identifier, timeout=remaining(deadline, 2))
                return not self.inspect(identifier, timeout=remaining(deadline, 5))["State"][
                    "Running"
                ]
            except ServiceFault:
                return False
