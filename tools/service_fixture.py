"""Provision real TLS PostgreSQL and scoped service databases for compatibility tests."""

from __future__ import annotations

import json
import secrets
import time
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import psycopg

from mycelial.identity import PrincipalIdentity
from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import bootstrap, provision_database
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.human_fixture import HUMAN_AUDIENCE, HUMAN_CLIENT, HUMAN_SUBJECT, HumanIdentityFixture
from tools.identity_fixture import available_port, pinned_image, write_private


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
        for client in config["clients"]:
            if client["clientId"] in {HUMAN_CLIENT, "owner-automation"}:
                client["defaultClientScopes"] = ["owner:records:read"]

    def start_issuer(self) -> None:
        """Run operator schema/import bootstrap, then replace it with a DML-only issuer."""
        super().start_issuer()
        initial = self.containers[-1]
        mounts = json.loads(self.docker("inspect", "--format", "{{json .Mounts}}", initial))
        provider = next(
            Path(mount["Source"])
            for mount in mounts
            if mount["Destination"].endswith("mycelial-strict-private-key-jwt.jar")
        )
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
            "?sslmode=verify-full&sslrootcert=/fixtures/tls.crt\n"
            "spi-connections-jpa--quarkus--migration-strategy=validate\n"
            "spi-connections-jpa--quarkus--initialize-empty=false\n"
            "db-pool-initial-size=1\ndb-pool-min-size=1\ndb-pool-max-size=10\n"
        )
        write_private(self.directory / "keycloak-runtime.conf", configuration, group_read=True)
        self.launch_issuer(
            pinned_image("quay.io/keycloak/keycloak:26.8.1"),
            provider,
            environment=self.directory / "keycloak-runtime.env",
            configuration="/fixtures/keycloak-runtime.conf",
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
        container = self.containers[0]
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
        with self.connect() as connection:
            connection.execute(
                "ALTER SYSTEM SET ssl_cert_file='/var/lib/postgresql/data/service.crt'"
            )
            connection.execute(
                "ALTER SYSTEM SET ssl_key_file='/var/lib/postgresql/data/service.key'"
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
        self, suffix: str, *, kind: str = "agent", owner: int = 401, agent: int = 402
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
        identity = UUID(int=agent) if kind == "agent" else UUID(int=400)
        private_key = self.directory / f"{suffix}.tls.key"
        write_private(private_key, (self.directory / "tls.key").read_bytes())
        port = available_port()
        control_port = available_port()
        while control_port == port:
            control_port = available_port()
        settings = ServiceSettings.model_validate(
            {
                "version": 1,
                "kind": kind,
                "instance_id": str(identity),
                "owner_id": str(UUID(int=owner)) if kind == "agent" else None,
                "network_id": str(UUID(int=400)),
                "public_origin": f"https://localhost:{port}/",
                "control_origin": f"https://localhost:{control_port}/",
                "control_port": control_port,
                "listen_port": port,
                "tls_certificate": str(self.directory / "tls.crt"),
                "tls_private_key": str(private_key),
                "database": runtime.model_dump(),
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
                UUID(int=400),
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
                    UUID(int=400),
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
                    network_id=UUID(int=400),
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
                    network_id=UUID(int=400),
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
        return settings, migrator


def write_config(path: Path, settings: ServiceSettings) -> None:
    """Write only reviewed configuration references, never credential values."""
    import json

    data = settings.model_dump()
    lines = [
        f"{key} = {json.dumps(value)}"
        for key, value in data.items()
        if key not in {"database", "trusts"} and value is not None
    ]
    lines += ["", "[database]"]
    lines += [f"{key} = {json.dumps(value)}" for key, value in data["database"].items()]
    for trust in data["trusts"]:
        lines += ["", "[[trusts]]"]
        lines += [
            f"{key} = {json.dumps(value)}" for key, value in trust.items() if value is not None
        ]
    write_private(path, "\n".join(lines) + "\n")


def start_service(fixture: ServiceFixture, settings: ServiceSettings, image: str) -> str:
    """Launch one hardened service with only its own read-only secrets/configuration."""
    import json
    import os
    from uuid import uuid4

    from tools.identity_fixture import ROOT

    directory = fixture.directory / f"service-{settings.database.name}"
    directory.mkdir(mode=0o700)
    for source, name in (
        (settings.database.password_file, "database.password"),
        (settings.tls_private_key, "tls.key"),
        (settings.tls_certificate, "tls.crt"),
        (settings.database.ca_file, "ca.crt"),
    ):
        write_private(directory / name, Path(source).read_bytes())
    data = settings.model_dump()
    data["tls_private_key"], data["tls_certificate"] = "/service/tls.key", "/service/tls.crt"
    data["database"]["password_file"], data["database"]["ca_file"] = (
        "/service/database.password",
        "/service/ca.crt",
    )
    for index, trust in enumerate(settings.trusts):
        if trust.ca_file:
            write_private(directory / f"issuer-{index}.crt", Path(trust.ca_file).read_bytes())
            data["trusts"][index]["ca_file"] = f"/service/issuer-{index}.crt"
    configuration = ServiceSettings.model_validate(data)
    write_config(directory / "service.toml", configuration)
    name = f"mycelial-service-{uuid4().hex}"
    fixture.containers.append(name)
    fixture.docker(
        "run",
        "--detach",
        "--name",
        name,
        "--network",
        "host",
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--security-opt",
        f"seccomp={ROOT / 'deploy/seccomp-service.json'}",
        "--memory",
        "256m" if settings.kind == "agent" else "512m",
        "--cpus",
        "1" if settings.kind == "agent" else "2",
        "--pids-limit",
        "128",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,nodev,size=16m",  # noqa: S108 - isolated container tmpfs
        "--log-driver",
        "local",
        "--log-opt",
        "max-size=1m",
        "--log-opt",
        "max-file=3",
        "--volume",
        f"{directory}:/service:ro",
        image,
        "serve",
        "--config",
        "/service/service.toml",
    )
    deadline = time.monotonic() + 60
    import httpx2

    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=2) as client:
        while True:
            try:
                response = client.get(f"{settings.control_origin}health/ready")
                if response.status_code == 200:
                    break
            except httpx2.HTTPError:
                pass
            running = json.loads(
                fixture.docker("inspect", "--format", "{{json .State.Running}}", name)
            )
            if not running or time.monotonic() >= deadline:
                raise RuntimeError("fixture_service_start_failed")
            time.sleep(0.2)
    return name
