"""Run the fixture's database, issuer and services as normal host processes.

This is the Python process mode for trusted development. It has no container, so it
proves no isolation, resource limit or service image. The names and verbs are those of
the container fixture, so the same flow tests run in both modes. A verb that only a
container engine can do fails explicitly.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

PROCESSES_VARIABLE = "MYCELIAL_FIXTURE_PROCESSES"
POSTGRES_VARIABLE = "MYCELIAL_FIXTURE_POSTGRES"
KEYCLOAK_VARIABLE = "MYCELIAL_FIXTURE_KEYCLOAK"
BUILT_IMAGE = "native-keycloak"


def process_mode() -> bool:
    """Tell if an operator selected host processes instead of containers."""
    return os.environ.get(PROCESSES_VARIABLE) == "1"


def installed_directory(variable: str) -> Path:
    """Return the unpacked program directory that the operator names."""
    value = os.environ.get(variable)
    if value is None or not Path(value).is_dir():
        raise RuntimeError("native_fixture_program_missing")
    return Path(value).resolve()


@dataclass
class HostProcess:
    """Keep what is necessary to start one owned program again."""

    command: list[str]
    directory: Path
    environment: dict[str, str] = field(repr=False)
    stop_signal: signal.Signals = signal.SIGTERM
    # A start script and the program that it starts must end together.
    whole_group: bool = False
    running: subprocess.Popen[bytes] | None = None


@dataclass
class NativeHost:
    """Own only the processes and files of one fixture."""

    directory: Path
    processes: dict[str, HostProcess] = field(default_factory=dict, repr=False)

    @property
    def data(self) -> Path:
        """Return the private directory of the disposable database."""
        return self.directory / "postgres-data"

    def launch(
        self,
        name: str,
        command: list[str],
        *,
        directory: Path,
        environment: dict[str, str] | None = None,
        stop_signal: signal.Signals = signal.SIGTERM,
        whole_group: bool = False,
    ) -> None:
        """Start one program with a small environment and no output."""
        base = {
            key: os.environ[key]
            for key in ("PATH", "HOME", "TMPDIR", "JAVA_HOME")
            if key in os.environ
        }
        self.processes[name] = HostProcess(
            command, directory, {**base, **(environment or {})}, stop_signal, whole_group
        )
        self._start(name)

    def command(self, *arguments: str) -> str:
        """Do the container verbs that the trusted-process flows use."""
        match arguments:
            case ("start", name):
                self._start(name)
            case ("stop", "--time", seconds, name):
                self._stop(name, int(seconds))
            case ("restart", "--time", seconds, name):
                self._stop(name, int(seconds))
                self._start(name)
            case ("restart", name):
                self._stop(name, 10)
                self._start(name)
            case ("kill", name):
                self._stop(name, 0)
            case ("rm", *_, name):
                self._stop(name, 0)
                del self.processes[name]
            case ("inspect", "--format", "{{json .State.Running}}", name):
                return json.dumps(self._alive(name))
            case ("exec", _, "df", "-P", _):
                return subprocess.run(
                    ["/bin/df", "-P", str(self.data)],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=True,
                ).stdout.strip()
            case _:
                raise RuntimeError("native_fixture_operation_unsupported")
        return ""

    def _alive(self, name: str) -> bool:
        running = self.processes[name].running
        return running is not None and running.poll() is None

    def _start(self, name: str) -> None:
        if self._alive(name):
            return
        process = self.processes[name]
        process.running = subprocess.Popen(
            process.command,
            cwd=process.directory,
            env=process.environment,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    def _stop(self, name: str, seconds: int) -> None:
        """Ask the program to end, then end it. A service's children stay, as on a real host."""
        process = self.processes[name]
        if process.running is None or process.running.poll() is not None:
            return
        if seconds:
            self._signal(process, process.stop_signal)
            try:
                process.running.wait(seconds)
            except subprocess.TimeoutExpired:
                pass
        self._signal(process, signal.SIGKILL)
        process.running.wait(10)

    @staticmethod
    def _signal(process: HostProcess, value: signal.Signals) -> None:
        """Signal the program, or its whole group when a script started it."""
        if process.running is None:
            return
        if not process.whole_group:
            process.running.send_signal(value)
            return
        try:
            os.killpg(process.running.pid, value)
        except ProcessLookupError, PermissionError:  # macOS refuses a group of ended programs.
            pass

    def start_database(self, name: str, port: int, user: str, password: str) -> None:
        """Make an empty cluster on loopback, with password sign-in and no Unix socket."""
        programs = installed_directory(POSTGRES_VARIABLE) / "bin"
        secret = self.directory / "postgres.password"
        descriptor = os.open(secret, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            stream.write(password)
        subprocess.run(
            [
                str(programs / "initdb"),
                f"--pgdata={self.data}",
                f"--username={user}",
                f"--pwfile={secret}",
                "--auth=scram-sha-256",
                "--encoding=UTF8",
                "--locale=C",
                "--locale-provider=builtin",
                "--builtin-locale=C.UTF-8",
            ],
            capture_output=True,
            timeout=120,
            check=True,
        )
        self.launch(
            name,
            [
                str(programs / "postgres"),
                "-D",
                str(self.data),
                "-c",
                "listen_addresses=127.0.0.1",
                "-c",
                f"port={port}",
                "-c",
                "unix_socket_directories=",
            ],
            directory=self.directory,
            stop_signal=signal.SIGINT,
        )

    def install_database_tls(self) -> tuple[str, str]:
        """Copy the fixture's certificate and key where only the database reads them."""
        for source, target in (("tls.crt", "service.crt"), ("tls.key", "service.key")):
            shutil.copyfile(self.directory / source, self.data / target)
            (self.data / target).chmod(0o600)
        return str(self.data / "service.crt"), str(self.data / "service.key")

    def prepare_issuer(self) -> str:
        """Install the strict provider in a private copy and do Keycloak's build step."""
        from tools.keycloak_provider import BUILD_OPTIONS, compile_provider

        source = installed_directory(KEYCLOAK_VARIABLE)
        home = self.directory / "keycloak"
        shutil.copytree(source, home, symlinks=True)
        with tempfile.TemporaryDirectory(prefix="mycelial-provider-") as directory:
            provider = compile_provider(
                Path(directory), home / "lib/lib/main", (source / "version.txt").read_text().strip()
            )
            shutil.copyfile(provider, home / "providers" / provider.name)
        subprocess.run(
            [str(home / "bin/kc.sh"), "build", *BUILD_OPTIONS],
            capture_output=True,
            timeout=300,
            check=True,
        )
        imports = home / "data/import"
        imports.mkdir(parents=True)
        shutil.copyfile(self.directory / "realm.json", imports / "realm.json")
        return BUILT_IMAGE

    def launch_issuer(self, name: str, environment: Path, arguments: list[str]) -> None:
        """Start the prepared issuer with the same options as the container."""
        values = dict(
            line.split("=", 1) for line in environment.read_text().splitlines() if "=" in line
        )
        self.launch(
            name,
            [str(self.directory / "keycloak/bin/kc.sh"), *arguments],
            directory=self.directory,
            environment={**values, "JAVA_OPTS_KC_HEAP": "-Xms64m -Xmx640m"},
            whole_group=True,
        )

    def launch_service(self, name: str, directory: Path) -> None:
        """Start the installed package with this interpreter, as an owner does."""
        self.launch(
            name,
            [
                sys.executable,
                "-I",
                "-m",
                "mycelial",
                "serve",
                "--config",
                str(directory / "service.toml"),
            ],
            directory=directory,
        )

    def close(self) -> None:
        """End each process group that this fixture started."""
        for process in self.processes.values():
            if process.running is None:
                continue
            for value in (signal.SIGTERM, signal.SIGKILL):
                try:
                    os.killpg(process.running.pid, value)
                except ProcessLookupError, PermissionError:
                    break
                time.sleep(0.1)
            process.running.wait(10)
        self.processes.clear()
