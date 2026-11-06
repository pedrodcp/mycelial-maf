"""Provision real TLS PostgreSQL and scoped service databases for compatibility tests."""

from __future__ import annotations

import secrets
import time
from dataclasses import dataclass
from uuid import UUID

import psycopg

from mycelial.identity import PrincipalIdentity
from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import PrincipalRegistration, bootstrap, provision_database
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.human_fixture import HUMAN_AUDIENCE, HUMAN_CLIENT, HUMAN_SUBJECT, HumanIdentityFixture
from tools.identity_fixture import available_port, write_private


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
        settings = ServiceSettings.model_validate(
            {
                "version": 1,
                "kind": kind,
                "instance_id": str(identity),
                "owner_id": str(UUID(int=owner)) if kind == "agent" else None,
                "network_id": str(UUID(int=400)),
                "public_origin": f"https://localhost:{port}/",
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
        scopes = frozenset({"openid", "owner:records:read"})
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
