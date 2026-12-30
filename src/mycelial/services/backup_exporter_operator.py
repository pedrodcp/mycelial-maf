"""Provision a separate read-only exporter inside one existing private database."""

from pathlib import Path

import psycopg
from psycopg import sql

from mycelial.services.control_backup_v107 import TABLES
from mycelial.services.settings import DatabaseSettings, ServiceFault, read_secret

# These are closed classified projections, never a schema-wide grant.
EXPORT_VIEWS = tuple(table.name for table in TABLES) + (
    "snapshot_header",
    "configuration_metadata",
    "retention_capture_metadata",
    "configuration_bodies",
    "event_source_bodies",
    "network_configuration_bodies",
)


def provision_backup_exporter(operator: DatabaseSettings, exporter: DatabaseSettings) -> None:
    """Create a fresh non-inheriting role; never adopt roles or change other databases.

    The explicitly supplied operator must control this database and role creation.
    No runtime or worker route calls this helper. Failure rolls back provisioning;
    backend exceptions and protected password values never become public errors.
    """
    operator = DatabaseSettings.model_validate(operator.model_dump())
    exporter = DatabaseSettings.model_validate(exporter.model_dump())
    if (operator.host, operator.port, operator.name, operator.ca_file) != (
        exporter.host,
        exporter.port,
        exporter.name,
        exporter.ca_file,
    ) or operator.role == exporter.role:
        raise ServiceFault("invalid_backup_exporter_provisioning", 400)
    url = operator.url()
    password = read_secret(Path(exporter.password_file))
    try:
        with psycopg.connect(
            host=url.host,
            port=url.port,
            dbname=url.database,
            user=url.username,
            password=url.password,
            sslmode="verify-full",
            sslrootcert=operator.ca_file,
            connect_timeout=2,
            options="-c statement_timeout=5000 -c lock_timeout=1000",
        ) as connection:
            # Existing private provisioning must already have removed PUBLIC
            # rights; this helper never changes privileges for unrelated users.
            public_unsafe = connection.execute(
                "SELECT EXISTS(SELECT 1 FROM pg_database d CROSS JOIN LATERAL "
                "aclexplode(coalesce(d.datacl,acldefault('d',d.datdba))) a "
                "WHERE d.datname=current_database() AND a.grantee=0 "
                "AND a.privilege_type IN ('CREATE','TEMPORARY')) "
                "OR EXISTS(SELECT 1 FROM pg_namespace n CROSS JOIN LATERAL "
                "aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) a "
                "WHERE n.nspname IN ('public','control','payload','backup') "
                "AND a.grantee=0 AND a.privilege_type='CREATE')"
            ).fetchone()
            if public_unsafe is None or public_unsafe[0]:
                raise ServiceFault("unsafe_backup_database")
            connection.execute(
                sql.SQL(
                    "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                    "NOINHERIT NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 1 PASSWORD {}"
                ).format(sql.Identifier(exporter.role), sql.Literal(password))
            )
            connection.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                    sql.Identifier(exporter.name), sql.Identifier(exporter.role)
                )
            )
            connection.execute(
                sql.SQL("GRANT USAGE ON SCHEMA backup TO {}").format(sql.Identifier(exporter.role))
            )
            for name in EXPORT_VIEWS:
                connection.execute(
                    sql.SQL("GRANT SELECT ON backup.{} TO {}").format(
                        sql.Identifier(name), sql.Identifier(exporter.role)
                    )
                )
            connection.execute(
                sql.SQL(
                    "GRANT EXECUTE ON FUNCTION control.retention_record_exportable(text,uuid) TO {}"
                ).format(sql.Identifier(exporter.role))
            )
            connection.execute(
                sql.SQL("ALTER ROLE {} IN DATABASE {} SET default_transaction_read_only=on").format(
                    sql.Identifier(exporter.role), sql.Identifier(exporter.name)
                )
            )
    except psycopg.Error:
        raise ServiceFault("backup_exporter_provisioning_failed") from None
