"""Provide bounded PostgreSQL pools, fail-closed schema probes and operator migrations."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from alembic import command
from alembic.config import Config
from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.settings import DatabaseSettings, PoolProfile, ServiceFault

SCHEMA_REVISION = "0044_recovery_allocation_observe"


def create_pool(settings: DatabaseSettings, size: int, *, control: bool) -> Engine:
    """Use verified TLS, no overflow, fixed deadlines and parameter-redacted failures."""
    return create_engine(
        settings.url(),
        pool_size=size,
        max_overflow=0,
        pool_timeout=1,
        pool_pre_ping=True,
        hide_parameters=True,
        connect_args={
            "connect_timeout": 2,
            "options": (
                f"-c statement_timeout={1000 if control else 5000} "
                "-c lock_timeout=1000 -c idle_in_transaction_session_timeout=5000"
            ),
        },
    )


class DatabasePools:
    """Keep safety/management connections separate from ordinary work."""

    def __init__(self, settings: DatabaseSettings, kind: Literal["agent", "network"]) -> None:
        """Create lazily connecting pools, never an implicit schema or migration."""
        profile = PoolProfile.for_service(kind)
        self.ordinary = create_pool(settings, profile.ordinary, control=False)
        self.control = create_pool(settings, profile.control, control=True)

    def close(self) -> None:
        """Dispose both pools after ingress and coordinator shutdown."""
        self.ordinary.dispose()
        self.control.dispose()


def require_schema(connection: Connection, *, runtime: bool) -> None:
    """Deny incompatible schemas, privileged runtime roles or unsafe transaction settings."""
    revision = connection.execute(
        text("SELECT version_num FROM control.alembic_version")
    ).scalar_one()
    if revision != SCHEMA_REVISION:
        raise ServiceFault("schema_incompatible")
    for setting in ("synchronous_commit", "fsync", "full_page_writes"):
        if connection.exec_driver_sql(f"SHOW {setting}").scalar_one() != "on":
            raise ServiceFault("unsafe_database_durability")
    if runtime:
        safe = connection.execute(
            text("""
            SELECT NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole
              AND NOT r.rolreplication
              AND NOT EXISTS(SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid)
              AND NOT r.rolbypassrls
              AND NOT has_database_privilege(current_user,current_database(),'CREATE')
              AND NOT has_database_privilege(current_user,current_database(),'TEMPORARY')
              AND NOT has_schema_privilege(current_user,'control','CREATE')
              AND NOT has_schema_privilege(current_user,'payload','CREATE')
              AND NOT has_schema_privilege(current_user,'public','CREATE')
            FROM pg_roles r WHERE r.rolname=current_user
        """)
        ).scalar_one()
        if safe is not True:
            raise ServiceFault("runtime_database_role_overprivileged")


def migrate(settings: DatabaseSettings) -> None:
    """Run forward Alembic migration under one per-database operator lock."""
    engine = create_pool(settings, 1, control=False)
    try:
        with engine.begin() as connection:
            if (
                connection.execute(
                    text("SELECT has_database_privilege(current_user,current_database(),'CREATE')")
                ).scalar_one()
                is not True
            ):
                raise ServiceFault("operator_migrator_role_required")
            connection.execute(text("SELECT pg_advisory_xact_lock(73194504)"))
            connection.execute(text("CREATE SCHEMA IF NOT EXISTS control"))
            connection.execute(text("REVOKE ALL ON SCHEMA control FROM PUBLIC"))
            config = Config()
            config.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
            require_schema(connection, runtime=False)
    except SQLAlchemyError, RuntimeError:
        raise ServiceFault("operator_migration_failed") from None
    finally:
        engine.dispose()
