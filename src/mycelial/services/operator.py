"""Provision dedicated owner/network databases and immutable trusted bootstrap records.

These APIs require an explicit cluster operator or migrator credential. They are
never exposed as service routes or invoked with a runtime role at startup.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
import rfc8785
from psycopg import sql
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import require_schema
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings, read_secret
from mycelial.services.store import charge


def provision_database(
    operator: DatabaseSettings, runtime: DatabaseSettings, migrator: DatabaseSettings
) -> None:
    """Create a private DB in a dedicated cluster; refuse adoption of existing roles/DBs.

    This explicit operator operation revokes PUBLIC CONNECT/TEMP on the cluster's
    databases. Use a separately controlled dedicated cluster per owner, as Q6
    requires; do not run it against unrelated applications' shared clusters.
    Partial failure requires operator forward repair, never destructive cleanup.
    """
    if runtime.name != migrator.name or runtime.role == migrator.role:
        raise ServiceFault("invalid_database_provisioning")
    try:
        url = operator.url()
        with psycopg.connect(
            host=url.host,
            port=url.port,
            dbname=url.database,
            user=url.username,
            password=url.password,
            sslmode="verify-full",
            sslrootcert=operator.ca_file,
            connect_timeout=2,
            autocommit=True,
        ) as connection:
            for name, password in (
                (runtime.role, read_secret(Path(runtime.password_file))),
                (migrator.role, read_secret(Path(migrator.password_file))),
            ):
                # PostgreSQL DDL does not accept a bind placeholder at PASSWORD.
                # psycopg quotes this operator-only secret; never log SQL/exceptions.
                connection.execute(
                    sql.SQL(
                        "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                        "NOINHERIT NOBYPASSRLS PASSWORD {}"
                    ).format(sql.Identifier(name), sql.Literal(password))
                )
            connection.execute(
                sql.SQL("CREATE DATABASE {} OWNER {}").format(
                    sql.Identifier(runtime.name), sql.Identifier(migrator.role)
                )
            )
            databases = connection.execute(
                "SELECT datname FROM pg_database WHERE NOT datistemplate"
            ).fetchall()
            for row in databases:
                connection.execute(
                    sql.SQL("REVOKE CONNECT,TEMPORARY ON DATABASE {} FROM PUBLIC").format(
                        sql.Identifier(row[0])
                    )
                )
            connection.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}, {}").format(
                    sql.Identifier(runtime.name),
                    sql.Identifier(runtime.role),
                    sql.Identifier(migrator.role),
                )
            )
    except psycopg.Error:
        raise ServiceFault("operator_provisioning_failed") from None
    # Schema ownership and absence of runtime DDL are established in the target DB.
    url = migrator.url()
    try:
        with psycopg.connect(
            host=url.host,
            port=url.port,
            dbname=url.database,
            user=url.username,
            password=url.password,
            sslmode="verify-full",
            sslrootcert=migrator.ca_file,
            connect_timeout=2,
            autocommit=True,
        ) as connection:
            connection.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
            connection.execute(
                sql.SQL("REVOKE CREATE,TEMPORARY ON DATABASE {} FROM {}").format(
                    sql.Identifier(runtime.name), sql.Identifier(runtime.role)
                )
            )
    except psycopg.Error:
        raise ServiceFault("operator_provisioning_failed") from None


def bootstrap(
    engine: Engine,
    settings: ServiceSettings,
    principals: list[PrincipalRegistration],
    *,
    runtime_role: str,
    administrator_id: UUID | None = None,
    network_service_id: UUID | None = None,
) -> None:
    """Insert reviewed identities and exact service ownership, then grant only runtime DML."""
    if not principals or len(principals) > 1000 or runtime_role != settings.database.role:
        raise ServiceFault("invalid_service_bootstrap")
    identities = {row.identity.principal_id: row for row in principals}
    if len(identities) != len(principals):
        raise ServiceFault("invalid_service_bootstrap")
    for row in principals:
        if row.identity.issuer not in {trust.issuer for trust in settings.trusts}:
            raise ServiceFault("unregistered_bootstrap_issuer")
        if row.identity.kind == "agent" and (row.agent_id is None or row.owner_id is None):
            raise ServiceFault("invalid_bootstrap_agent")
        if row.identity.kind in {"owner_human", "owner_service"} and (
            settings.kind != "agent"
            or str(row.owner_id) != settings.owner_id
            or row.agent_id not in {None, UUID(settings.instance_id)}
        ):
            raise ServiceFault("invalid_bootstrap_owner")
        if (
            row.identity.kind in {"network_admin", "network_service", "agent"}
            and str(row.network_id) != settings.network_id
        ):
            raise ServiceFault("invalid_bootstrap_network")
    if settings.kind == "network":
        admin = identities.get(administrator_id) if administrator_id is not None else None
        service = identities.get(network_service_id) if network_service_id is not None else None
        if (
            admin is None
            or service is None
            or admin.identity.kind != "network_admin"
            or service.identity.kind != "network_service"
            or administrator_id == network_service_id
        ):
            raise ServiceFault("invalid_network_authority")
    try:
        with engine.begin() as connection:
            require_schema(connection, runtime=False)
            metadata = {
                "instanceId": settings.instance_id,
                "kind": settings.kind,
                "ownerId": settings.owner_id,
                "networkId": settings.network_id,
            }
            logical_bytes = len(rfc8785.dumps(metadata))
            for registration in principals:
                identity = registration.identity
                record: dict[str, Any] = {
                    "principalId": str(identity.principal_id),
                    "issuer": identity.issuer,
                    "subject": identity.subject,
                    "clientId": identity.client_id,
                    "kind": identity.kind,
                    "allowedScopes": sorted(identity.allowed_scopes),
                    "enabled": identity.enabled,
                    "ownerId": str(registration.owner_id) if registration.owner_id else None,
                    "agentId": str(registration.agent_id) if registration.agent_id else None,
                    "networkId": str(registration.network_id) if registration.network_id else None,
                }
                encoded = rfc8785.dumps(record)
                if len(encoded) > 65536:
                    raise ServiceFault("payload_too_large", 413)
                logical_bytes += len(encoded)
            if settings.kind == "network":
                logical_bytes += len(
                    rfc8785.dumps(
                        {
                            "administratorId": str(administrator_id),
                            "serviceId": str(network_service_id),
                        }
                    )
                )
            charge(connection, logical_bytes, 0)
            connection.execute(
                text(
                    "INSERT INTO control.instance(instance_id,kind,owner_id,network_id) "
                    "VALUES (:id,:kind,:owner,:network)"
                ),
                {
                    "id": UUID(settings.instance_id),
                    "kind": settings.kind,
                    "owner": UUID(settings.owner_id) if settings.owner_id else None,
                    "network": UUID(settings.network_id),
                },
            )
            for row in principals:
                identity = row.identity
                connection.execute(
                    text(
                        "INSERT INTO control.principals VALUES "
                        "(:id,:issuer,:subject,:client,:kind,:scopes,:enabled,:owner,:agent,:network)"
                    ),
                    {
                        "id": identity.principal_id,
                        "issuer": identity.issuer,
                        "subject": identity.subject,
                        "client": identity.client_id,
                        "kind": identity.kind,
                        "scopes": sorted(identity.allowed_scopes),
                        "enabled": identity.enabled,
                        "owner": row.owner_id,
                        "agent": row.agent_id,
                        "network": row.network_id,
                    },
                )
            if settings.kind == "network":
                connection.execute(
                    text(
                        "INSERT INTO control.network_authority(administrator_id,service_id) "
                        "VALUES (:admin,:service)"
                    ),
                    {"admin": administrator_id, "service": network_service_id},
                )
            grant_runtime(connection, runtime_role)
    except SQLAlchemyError:
        raise ServiceFault("operator_bootstrap_failed") from None


def grant_runtime(connection: Connection, runtime_role: str) -> None:
    """Grant the reviewed DML set explicitly after migration, without changing authority.

    Use an operator/migrator transaction. Existing installations call this after
    migration; startup never expands its own privileges or adopts another role.
    """
    import re

    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", runtime_role):
        raise ServiceFault("invalid_runtime_role")
    role = connection.dialect.identifier_preparer.quote(runtime_role)
    statements: tuple[str, ...] = (
        f"GRANT USAGE ON SCHEMA control,payload TO {role}",
        (
            "GRANT SELECT ON control.alembic_version,control.instance,"
            f"control.principals,control.network_authority TO {role}"
        ),
        f"GRANT SELECT,UPDATE ON control.storage_usage TO {role}",
        f"GRANT SELECT,INSERT,DELETE ON control.proof_replay TO {role}",
        f"GRANT SELECT,INSERT ON control.commands,payload.command_results TO {role}",
    )
    if connection.execute(text("SELECT kind FROM control.instance")).scalar_one() == "network":
        statements += (
            "GRANT SELECT,INSERT,UPDATE ON control.memberships,control.directory_entries,"
            f"control.publication_usage TO {role}",
            f"GRANT SELECT,INSERT ON control.capabilities,payload.capability_bodies TO {role}",
        )
    for statement in statements:
        connection.exec_driver_sql(statement)
