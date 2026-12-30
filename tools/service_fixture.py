"""Provision real TLS PostgreSQL and scoped service databases for compatibility tests."""

from __future__ import annotations

import json
import os
import secrets
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import UUID

import psycopg

from mycelial.identity import PrincipalIdentity
from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import bootstrap, provision_database
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from tools.human_fixture import HUMAN_AUDIENCE, HUMAN_CLIENT, HUMAN_SUBJECT, HumanIdentityFixture
from tools.identity_fixture import fixture_host, listen_address, origin_port, write_private

if TYPE_CHECKING:
    from tools.recovery_authority_fixture import AuthorityPublicationSlot
    from tools.recovery_journal_fixture import RecoveryJournalFixture
    from tools.recovery_work_fixture import WorkAcceptanceFault
    from tools.recovery_worker_checkpoint_fixture import WorkerCheckpointFault
    from tools.recovery_worker_launch_fixture import WorkerLaunchFault
    from tools.recovery_worker_session_fixture import WorkerSessionMode
    from tools.recovery_worker_stop_fixture import WorkerStopFault

_COPY_CAPTURE_CONFIG = """
import os
from pathlib import Path
files = list(Path('/input').iterdir())
if len(files) > 128 or any(not p.is_file() or p.is_symlink() for p in files):
    raise ValueError('fixture_config_files_invalid')
if sum(p.stat().st_size for p in files) > 16 * 1024 * 1024:
    raise ValueError('fixture_config_size_exceeded')
for source in files:
    target = Path('/service', source.name)
    with target.open('xb') as output:
        output.write(source.read_bytes())
    target.chmod(0o600)
    os.chown(target, 10001, 10001)
os.chmod('/service', 0o700)
os.chown('/service', 10001, 10001)
"""


@dataclass
class ServiceFixture(HumanIdentityFixture):
    """Keep the issuer and DB fixtures private; every service gets separate roles/DBs."""

    def configure_realm(self, realm: dict[str, object]) -> None:
        """Give the native client/automation exactly the diagnostics scope."""
        # The superclass owns this fixture-only mutable realm representation.
        from typing import Any, cast

        config = cast(dict[str, Any], realm)
        super().configure_realm(config)
        config["clientScopes"].append(
            {
                "name": "owner:records:read",
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            }
        )
        config["clientScopes"].append(
            {
                "name": "owner:event:publish",
                "protocol": "openid-connect",
                "attributes": {"include.in.token.scope": "true"},
            }
        )
        for client in config["clients"]:
            if client["clientId"] in {HUMAN_CLIENT, "owner-automation"}:
                client["defaultClientScopes"] = ["owner:records:read"]
                client.setdefault("optionalClientScopes", []).append("owner:event:publish")

    def start_issuer(self) -> None:
        """Run operator schema/import bootstrap, then replace it with a DML-only issuer."""
        super().start_issuer()
        initial = self.containers[-1]
        self.docker("stop", "--time", "10", initial)
        self.docker("rm", "--volumes", initial)
        self.containers.remove(initial)
        password = secrets.token_urlsafe(32)
        write_private(self.directory / "issuer-runtime.password", password)
        from psycopg import sql

        with self.connect(database="keycloak_fixture") as connection:
            connection.execute(
                sql.SQL(
                    "CREATE ROLE keycloak_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                    "NOINHERIT NOBYPASSRLS PASSWORD {}"
                ).format(sql.Literal(password))
            )
            connection.execute("REVOKE CONNECT,TEMPORARY ON DATABASE keycloak_fixture FROM PUBLIC")
            connection.execute("GRANT CONNECT ON DATABASE keycloak_fixture TO keycloak_runtime")
            connection.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
            connection.execute("GRANT USAGE ON SCHEMA public TO keycloak_runtime")
            connection.execute(
                "GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES "
                "IN SCHEMA public TO keycloak_runtime"
            )
            connection.execute(
                "GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA public TO keycloak_runtime"
            )
        write_private(self.directory / "keycloak-runtime.env", "KC_DB=postgres\n")
        configuration = (
            "db=postgres\ndb-username=keycloak_runtime\n"
            f"db-password={password}\n"
            f"db-url=jdbc:postgresql://localhost:{self.database_port}/keycloak_fixture"
            f"?sslmode=verify-full&sslrootcert={self.mount}/tls.crt\n"
            "spi-connections-jpa--quarkus--migration-strategy=validate\n"
            "spi-connections-jpa--quarkus--initialize-empty=false\n"
            "db-pool-initial-size=1\ndb-pool-min-size=1\ndb-pool-max-size=10\n"
        )
        write_private(self.directory / "keycloak-runtime.conf", configuration, group_read=True)
        # Same optimized image (and so the same provider) as the bootstrap phase.
        self.launch_issuer(
            self.issuer_image,
            environment=self.directory / "keycloak-runtime.env",
            configuration=f"{self.mount}/keycloak-runtime.conf",
        )

    def issuer_runtime_settings(self) -> DatabaseSettings:
        """Expose only a protected reference for testing the issuer's limited DB role."""
        return self.operator_settings().model_copy(
            update={
                "name": "keycloak_fixture",
                "role": "keycloak_runtime",
                "password_file": str(self.directory / "issuer-runtime.password"),
            }
        )

    def start_database(self) -> None:
        """Enable actual certificate-verified database TLS before creating applications."""
        super().start_database()
        if self.native is None:
            certificate, key = self._copy_database_tls(self.containers[0])
        else:
            certificate, key = self.native.install_database_tls()
        self._enable_database_tls(certificate, key)

    def _copy_database_tls(self, container: str) -> tuple[str, str]:
        """Put the certificate and key in the database container, readable by it only."""
        for source, destination in (("tls.crt", "service.crt"), ("tls.key", "service.key")):
            self.docker(
                "cp",
                str(self.directory / source),
                f"{container}:/var/lib/postgresql/data/{destination}",
            )
        self.docker(
            "exec",
            "--user",
            "0",
            container,
            "chown",
            "postgres:postgres",
            "/var/lib/postgresql/data/service.crt",
            "/var/lib/postgresql/data/service.key",
        )
        self.docker(
            "exec", "--user", "0", container, "chmod", "600", "/var/lib/postgresql/data/service.key"
        )
        return "/var/lib/postgresql/data/service.crt", "/var/lib/postgresql/data/service.key"

    def _enable_database_tls(self, certificate: str, key: str) -> None:
        """Turn on TLS and wait for a connection that checks the certificate."""
        from psycopg import sql

        with self.connect() as connection:
            for setting, value in (("ssl_cert_file", certificate), ("ssl_key_file", key)):
                connection.execute(
                    sql.SQL("ALTER SYSTEM SET {} = {}").format(
                        sql.Identifier(setting), sql.Literal(value)
                    )
                )
            connection.execute("ALTER SYSTEM SET ssl='on'")
            connection.execute("SELECT pg_reload_conf()")
        deadline = time.monotonic() + 10
        while True:
            try:
                url = self.operator_settings().url()
                with psycopg.connect(
                    host=url.host,
                    port=url.port,
                    dbname=url.database,
                    user=url.username,
                    password=url.password,
                    sslmode="verify-full",
                    sslrootcert=str(self.directory / "tls.crt"),
                    connect_timeout=1,
                ):
                    return
            except psycopg.Error:
                if time.monotonic() >= deadline:
                    raise RuntimeError("fixture_database_tls_failed") from None
                time.sleep(0.2)

    def operator_settings(self) -> DatabaseSettings:
        """Return a protected fixture-operator reference, never for a service container."""
        password = self.directory / "operator.password"
        if not password.exists():
            write_private(password, self.database_password)
        return DatabaseSettings(
            host="localhost",
            port=self.database_port,
            name="postgres",
            role="fixture_admin",
            password_file=str(password),
            ca_file=str(self.directory / "tls.crt"),
        )

    def provision(
        self,
        suffix: str,
        *,
        kind: str = "agent",
        owner: int = 401,
        agent: int = 402,
        network: int = 400,
    ) -> tuple[ServiceSettings, DatabaseSettings]:
        """Explicitly provision, migrate and bootstrap a fresh agent/network database."""
        runtime_password = self.directory / f"{suffix}.runtime.password"
        migrator_password = self.directory / f"{suffix}.migrator.password"
        write_private(runtime_password, secrets.token_urlsafe(32))
        write_private(migrator_password, secrets.token_urlsafe(32))
        runtime = self.operator_settings().model_copy(
            update={
                "name": f"service_{suffix}",
                "role": f"runtime_{suffix}",
                "password_file": str(runtime_password),
            }
        )
        migrator = runtime.model_copy(
            update={"role": f"migrator_{suffix}", "password_file": str(migrator_password)}
        )
        provision_database(self.operator_settings(), runtime, migrator)
        migrate(migrator)
        identity = UUID(int=agent) if kind == "agent" else UUID(int=network)
        private_key = self.directory / f"{suffix}.tls.key"
        write_private(private_key, (self.directory / "tls.key").read_bytes())
        port = origin_port()
        control_port = origin_port()
        while control_port == port:
            control_port = origin_port()
        settings = ServiceSettings.model_validate(
            {
                "version": 1,
                "kind": kind,
                "instance_id": str(identity),
                "owner_id": str(UUID(int=owner)) if kind == "agent" else None,
                "network_id": str(UUID(int=network)),
                "public_origin": f"https://{fixture_host()}:{port}/",
                "control_origin": f"https://{fixture_host()}:{control_port}/",
                "listen_host": listen_address(),
                "control_port": control_port,
                "listen_port": port,
                "tls_certificate": str(self.directory / "tls.crt"),
                "tls_private_key": str(private_key),
                "database": runtime.model_dump(),
                "configuration_retention_seconds": 3600,
                "trusts": [
                    {
                        "issuer": self.issuer,
                        "jwks_uri": f"{self.issuer}/protocol/openid-connect/certs",
                        "audiences": [HUMAN_AUDIENCE],
                        "ca_file": str(self.directory / "tls.crt"),
                    }
                ],
            }
        )
        scopes = frozenset({"openid", "owner:records:read", "owner:agent:manage"})
        principals = [
            PrincipalRegistration(
                PrincipalIdentity(
                    UUID(int=301), self.issuer, HUMAN_SUBJECT, HUMAN_CLIENT, "owner_human", scopes
                ),
                UUID(int=owner),
                identity,
                UUID(int=network),
            )
        ]
        from tools.human_fixture import AUTOMATION_SUBJECT

        if kind == "agent":
            principals.append(
                PrincipalRegistration(
                    PrincipalIdentity(
                        UUID(int=304),
                        self.issuer,
                        AUTOMATION_SUBJECT,
                        "owner-automation",
                        "owner_service",
                        frozenset({"owner:records:read"}),
                    ),
                    UUID(int=owner),
                    identity,
                    UUID(int=network),
                )
            )
        if kind == "network":
            principals = [
                PrincipalRegistration(
                    PrincipalIdentity(
                        UUID(int=310),
                        self.issuer,
                        "network-admin",
                        "admin-cli",
                        "network_admin",
                        frozenset({"network:membership:admin"}),
                    ),
                    network_id=UUID(int=network),
                ),
                PrincipalRegistration(
                    PrincipalIdentity(
                        UUID(int=311),
                        self.issuer,
                        "network-service",
                        "network-service",
                        "network_service",
                        frozenset({"network:membership:publish"}),
                    ),
                    network_id=UUID(int=network),
                ),
            ]
        engine = create_pool(migrator, 1, control=False)
        try:
            bootstrap(
                engine,
                settings,
                principals,
                runtime_role=runtime.role,
                administrator_id=UUID(int=310) if kind == "network" else None,
                network_service_id=UUID(int=311) if kind == "network" else None,
            )
        finally:
            engine.dispose()
        self._start_disk_monitor(migrator)
        return settings, migrator

    def _start_disk_monitor(self, migrator: DatabaseSettings) -> None:
        """Sample the real PostgreSQL container filesystem, not the client host disk."""
        if not hasattr(self, "_disk_databases"):
            self._disk_databases: list[DatabaseSettings] = []
            self._disk_lock = threading.Lock()
            self._disk_stop = threading.Event()
            self._disk_paused = threading.Event()
        with self._disk_lock:
            self._disk_databases.append(migrator)
        self._sample_disks()
        if self._disk_percent >= 80:
            raise RuntimeError(f"fixture_postgres_disk_pressure_{self._disk_percent}")
        if not hasattr(self, "_disk_thread"):

            def monitor() -> None:
                while not self._disk_stop.wait(10):
                    if self._disk_paused.is_set():
                        continue
                    try:
                        self._sample_disks(background=True)
                    except Exception:
                        # No fabricated evidence: stale telemetry closes new admission.
                        self._disk_monitor_failed = True

            self._disk_thread = threading.Thread(target=monitor, daemon=True)
            self._disk_thread.start()

    def forget_database(self, name: str) -> None:
        """Stop the samples of one database that a test destroys; the others still get theirs."""
        with self._disk_lock:
            self._disk_databases = [each for each in self._disk_databases if each.name != name]

    @contextmanager
    def disk_faults(self) -> Iterator[None]:
        """Pause actual sampling while a test explicitly injects disk-pressure evidence."""
        self._disk_paused.set()
        with self._disk_lock:
            # Wait for any in-flight sample to finish before injecting evidence.
            pass
        try:
            yield
        finally:
            self._disk_paused.clear()
            self._sample_disks()

    def _sample_disks(self, *, background: bool = False) -> None:
        from mycelial.services.operator import report_disk_usage

        with self._disk_lock:
            if background and self._disk_paused.is_set():
                return
            output = self.docker("exec", self.containers[0], "df", "-P", "/var/lib/postgresql/data")
            used = int(output.splitlines()[-1].split()[4].rstrip("%"))
            self._disk_percent = used
            for database in self._disk_databases:
                engine = create_pool(database, 1, control=False)
                try:
                    report_disk_usage(engine, used)
                finally:
                    engine.dispose()

    def close(self) -> None:
        """Stop trusted disk sampling before destroying fixture databases/containers."""
        if hasattr(self, "_disk_stop"):
            self._disk_stop.set()
            if hasattr(self, "_disk_thread"):
                self._disk_thread.join(timeout=10)
        super().close()


def write_config(path: Path, settings: ServiceSettings) -> None:
    """Write only reviewed configuration references, never credential values."""
    import json

    data = settings.model_dump()
    lines = [
        f"{key} = {json.dumps(value)}"
        for key, value in data.items()
        if key not in {"database", "trusts", "peer_authorities"} and value is not None
    ]
    lines += ["", "[peer_authorities]"]
    lines += [
        f"{json.dumps(key)} = {json.dumps(value)}"
        for key, value in settings.peer_authorities.items()
    ]
    lines += ["", "[database]"]
    lines += [f"{key} = {json.dumps(value)}" for key, value in data["database"].items()]
    for trust in data["trusts"]:
        lines += ["", "[[trusts]]"]
        lines += [
            f"{key} = {json.dumps(value)}" for key, value in trust.items() if value is not None
        ]
    write_private(path, "\n".join(lines) + "\n")


AGENT_CPUS_VARIABLE = "MYCELIAL_FIXTURE_AGENT_CPUS"
_AGENT_CPU_CHOICES = ("1", "2", "3", "4")


def agent_cpus() -> str:
    """Return the agent container CPU cap: 1 by default, or an opt-in test-host override.

    Slower qualification hosts can miss the product's fixed 5 s freshness windows
    with a single CPU. The override only raises this test fixture's container cap;
    product time limits are unchanged, and runs using it must record the value.
    """
    value = os.environ.get(AGENT_CPUS_VARIABLE, "1")
    if value not in _AGENT_CPU_CHOICES:
        raise ValueError(f"{AGENT_CPUS_VARIABLE} must be one of {', '.join(_AGENT_CPU_CHOICES)}")
    return value


def start_service(
    fixture: ServiceFixture,
    settings: ServiceSettings,
    image: str,
    *,
    recovery_journal: RecoveryJournalFixture | None = None,
    authority_journal: RecoveryJournalFixture | None = None,
    accounting_journal: RecoveryJournalFixture | None = None,
    action_journal: RecoveryJournalFixture | None = None,
    action_publication_fault: str | None = None,
    hold_publisher_quota: bool = False,
    interrupt_quota_before_commit: UUID | None = None,
    authority_publication_fault: AuthorityPublicationSlot | None = None,
    work_acceptance_fault: WorkAcceptanceFault | None = None,
    worker_launch_fault: WorkerLaunchFault | None = None,
    worker_session_task: UUID | None = None,
    worker_session_mode: WorkerSessionMode = "normal",
    worker_stop_fault: WorkerStopFault | None = None,
    worker_checkpoint_fault: WorkerCheckpointFault | None = None,
) -> str:
    """Launch one hardened service with only its own read-only secrets/configuration."""
    import json
    import os
    from uuid import uuid4

    from tools.identity_fixture import ROOT

    journal = recovery_journal or authority_journal or accounting_journal or action_journal
    if any(
        value is not None and value is not journal
        for value in (recovery_journal, authority_journal, accounting_journal, action_journal)
    ):
        raise ValueError("fixture_requires_one_journal_per_source")
    if authority_publication_fault is not None and authority_journal is None:
        raise ValueError("authority_fixture_requires_registered_source")
    if action_publication_fault is not None and action_journal is None:
        raise ValueError("action_fixture_requires_registered_source")
    directory = fixture.directory / f"service-{settings.database.name}-{uuid4().hex[:8]}"
    directory.mkdir(mode=0o700)
    # The path at which the service reads these files.
    root = "/service" if fixture.native is None else str(directory)
    for source, name in (
        (settings.database.password_file, "database.password"),
        (settings.tls_private_key, "tls.key"),
        (settings.tls_certificate, "tls.crt"),
        (settings.database.ca_file, "ca.crt"),
    ):
        write_private(directory / name, Path(source).read_bytes())
    data = settings.model_dump()
    data["tls_private_key"], data["tls_certificate"] = f"{root}/tls.key", f"{root}/tls.crt"
    data["database"]["password_file"], data["database"]["ca_file"] = (
        f"{root}/database.password",
        f"{root}/ca.crt",
    )
    for index, trust in enumerate(settings.trusts):
        if trust.ca_file:
            write_private(directory / f"issuer-{index}.crt", Path(trust.ca_file).read_bytes())
            data["trusts"][index]["ca_file"] = f"{root}/issuer-{index}.crt"
    from mycelial.services.agent_configuration import load_agent_profile

    for prefix, profile_path, ca_file in (
        ("network", settings.network_agent_profile, settings.network_ca_file),
        ("peer", settings.peer_agent_profile, settings.peer_ca_file),
    ):
        if profile_path is not None:
            profile = load_agent_profile(Path(profile_path))
            write_private(
                directory / f"{prefix}-client.key", Path(profile.assertion_key_file).read_bytes()
            )
            write_private(
                directory / f"{prefix}-proof.key", Path(profile.proof_key_file).read_bytes()
            )
            bound = profile.model_dump(mode="json", by_alias=True)
            bound["assertionKeyFile"], bound["proofKeyFile"] = (
                f"{root}/{prefix}-client.key",
                f"{root}/{prefix}-proof.key",
            )
            write_private(directory / f"{prefix}-profile.json", json.dumps(bound))
            data[f"{prefix}_agent_profile"] = f"{root}/{prefix}-profile.json"
        if ca_file is not None:
            write_private(directory / f"{prefix}-ca.crt", Path(ca_file).read_bytes())
            data[f"{prefix}_ca_file"] = f"{root}/{prefix}-ca.crt"
    if settings.membership_publisher_profile is not None:
        from mycelial.services.membership_publisher import load_publisher_profile

        publisher = load_publisher_profile(Path(settings.membership_publisher_profile))
        write_private(
            directory / "publisher-client.key", Path(publisher.assertion_key_file).read_bytes()
        )
        write_private(
            directory / "publisher-proof.key", Path(publisher.proof_key_file).read_bytes()
        )
        bound = publisher.model_dump(mode="json", by_alias=True)
        bound["assertionKeyFile"] = f"{root}/publisher-client.key"
        bound["proofKeyFile"] = f"{root}/publisher-proof.key"
        if publisher.ca_file is not None:
            write_private(directory / "publisher-ca.crt", Path(publisher.ca_file).read_bytes())
            bound["caFile"] = f"{root}/publisher-ca.crt"
        write_private(directory / "publisher-profile.json", json.dumps(bound))
        data["membership_publisher_profile"] = f"{root}/publisher-profile.json"
    if settings.work_contract_profile is not None:
        write_private(
            directory / "work-contracts.json", Path(settings.work_contract_profile).read_bytes()
        )
        data["work_contract_profile"] = f"{root}/work-contracts.json"
    if settings.worker_catalog is not None:
        catalog = json.loads(Path(settings.worker_catalog).read_bytes())
        for index, entry in enumerate(catalog["handlers"]):
            if settings.profile == "trusted_process":
                name = f"worker-{index}.py"
                write_private(directory / name, Path(entry["script"]).read_bytes())
                entry["script"] = f"{root}/{name}"
        write_private(directory / "workers.json", json.dumps(catalog))
        data["worker_catalog"] = f"{root}/workers.json"
    if settings.launcher_connection is not None:
        connection = json.loads(Path(settings.launcher_connection).read_bytes())
        for key in ("ca_file", "certificate", "private_key"):
            name = f"launcher-{key}"
            write_private(directory / name, Path(connection[key]).read_bytes())
            connection[key] = f"{root}/{name}"
        write_private(directory / "launcher.json", json.dumps(connection))
        data["launcher_connection"] = f"{root}/launcher.json"
    journal_mounts: list[str] = []
    service_uid = f"{os.getuid()}:{os.getgid()}"
    if os.environ.get("MYCELIAL_FIXTURE_ROOTLESS") == "1":
        # Local development on a rootless engine only: container UID 0 maps to
        # the unprivileged host user, the only identity that can read these
        # mode-0600 bind mounts. Capabilities stay dropped. Evidence produced
        # this way is not supported-topology qualification (ticket 34).
        service_uid = "0:0"
    service_mounts = ["--volume", f"{directory}:/service:ro"]
    if journal is not None:
        from tools.recovery_journal_fixture import PRODUCER_UID

        if (journal.authority_kind, journal.authority_id) != (
            settings.kind,
            settings.instance_id,
        ):
            raise ValueError("fixture_journal_authority_mismatch")
        if recovery_journal is not None:
            data["recovery_journal_profile"] = "/producer/profile.json"
        if authority_journal is not None:
            data["recovery_authority_journal_profile"] = "/producer/profile.json"
        if accounting_journal is not None:
            data["recovery_accounting_journal_profile"] = "/producer/profile.json"
        if action_journal is not None:
            data["recovery_action_journal_profile"] = "/producer/profile.json"
        service_uid = f"{PRODUCER_UID}:{PRODUCER_UID}"
        # Docker 28 refuses a read-only anonymous volume, so name it.
        configuration_volume = f"mycelial-service-config-{uuid4().hex}"
        fixture.docker("volume", "create", configuration_volume)
        fixture.volumes.append(configuration_volume)
        service_mounts = ["--volume", f"{configuration_volume}:/service:ro"]
        journal_mounts = [
            "--volume",
            f"{journal.volumes[2]}:/socket:ro",
            "--volume",
            f"{journal.volumes[3]}:/producer:ro",
        ]
    # Ticket 58: received task inputs need a private writable artifact volume and
    # staging root. The host directories must be private (0700) to the service UID.
    for key, target in (("artifact_volume", "/artifacts"), ("worker_staging_root", "/staging")):
        host = getattr(settings, key)
        if host is not None:
            if journal is not None:
                raise ValueError("fixture_received_input_without_journal_only")
            service_mounts += ["--volume", f"{host}:{target}:rw"]
            data[key] = target if fixture.native is None else str(host)
    configuration = ServiceSettings.model_validate(data)
    write_config(directory / "service.toml", configuration)
    name = f"mycelial-service-{uuid4().hex}"
    fixture.containers.append(name)
    if fixture.native is not None:
        if journal is not None or worker_session_task is not None:
            raise ValueError("native_fixture_has_no_journal")
        fixture.native.launch_service(name, directory)
        wait_for_service_ready(fixture, settings, name)
        return name
    memory = "256m" if settings.kind == "agent" else "512m"
    cpus = agent_cpus() if settings.kind == "agent" else "2"
    scratch = "16m"
    if settings.worker_catalog is not None and settings.profile == "trusted_process":
        # This trusted-development fixture shares one cgroup across the runtime,
        # supervisor and worker/schema helper. It is not the production layout
        # of separately bounded agent and worker containers. Keep room for each
        # process and staged content; the worker's own limits still apply.
        memory, cpus, scratch = "768m", str(max(2, int(agent_cpus()))), "64m"
    entrypoint: list[str] = []
    command = ["serve", "--config", "/service/service.toml"]
    if work_acceptance_fault is not None:
        if recovery_journal is None:
            raise ValueError("acceptance_fixture_requires_registered_source")
        from tools.recovery_work_fixture import acceptance_fault_command

        entrypoint, command = acceptance_fault_command(work_acceptance_fault)
    if worker_launch_fault is not None:
        if recovery_journal is None or work_acceptance_fault is not None:
            raise ValueError("worker_launch_fixture_requires_exclusive_registered_source")
        from tools.recovery_worker_launch_fixture import launch_fault_command

        entrypoint, command = launch_fault_command(worker_launch_fault)
    if worker_session_task is not None:
        if (
            recovery_journal is None
            or work_acceptance_fault is not None
            or worker_launch_fault is not None
        ):
            raise ValueError("worker_session_driver_requires_exclusive_registered_source")
        from tools.recovery_worker_session_fixture import session_driver_command

        entrypoint, command = session_driver_command(worker_session_task, worker_session_mode)
    if worker_stop_fault is not None:
        if (
            recovery_journal is None
            or work_acceptance_fault is not None
            or worker_launch_fault is not None
            or worker_session_task is not None
        ):
            raise ValueError("worker_stop_fixture_requires_exclusive_registered_source")
        from tools.recovery_worker_stop_fixture import stop_fault_command

        entrypoint, command = stop_fault_command(worker_stop_fault)
    if worker_checkpoint_fault is not None:
        if (
            recovery_journal is None
            or work_acceptance_fault is not None
            or worker_launch_fault is not None
            or worker_session_task is not None
            or worker_stop_fault is not None
        ):
            raise ValueError("worker_checkpoint_fixture_requires_exclusive_registered_source")
        from tools.recovery_worker_checkpoint_fixture import checkpoint_fault_command

        entrypoint, command = checkpoint_fault_command(worker_checkpoint_fault)
    if authority_publication_fault is not None:
        from tools.recovery_authority_fixture import authority_fault_command

        entrypoint, command = authority_fault_command(
            authority_publication_fault, entrypoint, command
        )
    if action_publication_fault is not None:
        from tools.recovery_action_publication_fixture import action_fault_command

        entrypoint, command = action_fault_command(action_publication_fault, entrypoint, command)
    if hold_publisher_quota or interrupt_quota_before_commit is not None:
        from tools.recovery_quota_fixture import quota_fault_command

        if (
            accounting_journal is None
            or entrypoint
            or (hold_publisher_quota and interrupt_quota_before_commit is not None)
        ):
            raise ValueError("quota_fixture_requires_exclusive_accounting_source")
        entrypoint, command = quota_fault_command(
            interrupt_before_commit=interrupt_quota_before_commit
        )
    fixture.docker(
        *(["run", "--detach"] if journal is None else ["create"]),
        "--name",
        name,
        "--network",
        "host",
        "--user",
        service_uid,
        "--read-only",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--security-opt",
        f"seccomp={ROOT / 'deploy/seccomp-service.json'}",
        "--memory",
        memory,
        "--cpus",
        cpus,
        "--pids-limit",
        "128",
        "--tmpfs",
        f"/tmp:rw,noexec,nosuid,nodev,size={scratch}",  # noqa: S108 - isolated container tmpfs
        "--log-driver",
        "local",
        "--log-opt",
        "max-size=1m",
        "--log-opt",
        "max-file=3",
        *service_mounts,
        *journal_mounts,
        *entrypoint,
        image,
        *command,
    )
    if journal is not None:
        # Provision only this service's private configuration for its registered
        # UID. Setup never mounts custody or producer keys. DAC_OVERRIDE reads
        # the fixture owner's mode-0600 files through a read-only bind mount.
        mounts = json.loads(fixture.docker("inspect", "--format", "{{json .Mounts}}", name))
        volume = next(mount["Name"] for mount in mounts if mount["Destination"] == "/service")
        fixture.docker(
            "run",
            "--rm",
            "--network",
            "none",
            "--read-only",
            "--user",
            "0:0",
            "--cap-drop",
            "ALL",
            "--cap-add",
            "CHOWN",
            "--cap-add",
            "DAC_OVERRIDE",
            "--security-opt",
            "no-new-privileges",
            "--memory",
            "128m",
            "--cpus",
            "1",
            "--pids-limit",
            "32",
            "--volume",
            f"{directory}:/input:ro",
            "--volume",
            f"{volume}:/service",
            "--entrypoint",
            "python",
            image,
            "-I",
            "-c",
            _COPY_CAPTURE_CONFIG,
        )
        fixture.docker("start", name)
    if worker_session_task is not None:
        from tools.recovery_worker_session_fixture import wait_session_driver

        wait_session_driver(fixture, name, ready=True)
    else:
        wait_for_service_ready(fixture, settings, name)
    return name


def wait_for_service_ready(
    fixture: ServiceFixture,
    settings: ServiceSettings,
    name: str,
    *,
    authenticated_probe: Callable[[], None] | None = None,
) -> None:
    """Bound startup/restart by observed readiness rather than an elapsed sleep.

    Revocation tests supply an unrevoked caller's authenticated probe. A 503 is
    transient only while waiting for that positive control operation; a 401,
    malformed response or missing durable security fact fails immediately. The
    revoked caller's separate denial assertion is never retried or weakened.
    """
    deadline = time.monotonic() + 60
    import httpx2

    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=2) as client:
        while True:
            try:
                if authenticated_probe is not None:
                    authenticated_probe()
                    return
                # The service answers health probes only on its own loopback interface.
                response = client.get(
                    f"https://localhost:{settings.control_port}/health/ready",
                    headers={"Host": urlsplit(settings.control_origin).netloc},
                )
                if response.status_code == 200:
                    return
            except httpx2.HTTPError:
                pass
            except ServiceFault as error:
                if error.code != "temporarily_unavailable":
                    raise
            running = json.loads(
                fixture.docker("inspect", "--format", "{{json .State.Running}}", name)
            )
            if not running or time.monotonic() >= deadline:
                raise RuntimeError("fixture_service_start_failed")
            time.sleep(0.2)
