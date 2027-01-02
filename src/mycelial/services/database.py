"""Provide bounded PostgreSQL pools, fail-closed schema probes and operator migrations."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

from sqlalchemy import Connection, Engine, ExceptionContext, create_engine, event, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.locked_reads import (
    LOCKED_READS,
    finish_reads,
    forget_on_write,
    proved_locked,
    remember_proof,
)
from mycelial.services.settings import DatabaseSettings, PoolProfile, ServiceFault

if TYPE_CHECKING:
    from mycelial.services.recovery_accounting_changes import AccountingCapture
    from mycelial.services.recovery_action_changes import ActionChanges

SCHEMA_REVISION = "0107_administrator_recovery"
_DENIED_APPROVALS = "mycelial_denied_approvals"


def relay_reclaim_role(database: str) -> str:
    """Name the NOLOGIN owner of the relay reclaim function within PostgreSQL's 63 bytes."""
    name = f"{database}_relay_reclaim"
    if len(name) <= 63:
        return name
    return "relay_reclaim_" + hashlib.sha256(database.encode()).hexdigest()[:32]


def create_pool(settings: DatabaseSettings, size: int, *, control: bool) -> Engine:
    """Use verified TLS, no overflow, fixed deadlines and parameter-redacted failures."""
    engine = create_engine(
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
    event.listen(engine, "handle_error", _restore_refusal)
    return engine


def _restore_refusal(context: ExceptionContext) -> None:
    """Report a refusal of the restore gate as itself, not as unavailable storage."""
    from mycelial.services.restore_gate import restore_fault

    fault = restore_fault(context.original_exception)
    if fault is not None:
        raise fault from None


class RuntimePool:
    """Publish recovery evidence after committing the owning runtime transaction."""

    def __init__(self, engine: Engine) -> None:
        """Keep the existing pool limits and connection lifecycle."""
        self._engine = engine
        event.listen(engine, "before_cursor_execute", forget_on_write)
        self.accounting: AccountingCapture | None = None
        self.actions: ActionChanges | None = None

    @staticmethod
    def retain_approval_denial(connection: Connection, identifier: UUID) -> None:
        """Keep one safety recheck for each approval denied in the owning operation."""
        denied = connection.info.get(_DENIED_APPROVALS)
        if denied is not None:
            denied.add(identifier)

    @contextmanager
    def begin(self) -> Iterator[Connection]:
        """Bind charges to this SQL transaction and acknowledge after custody."""
        from mycelial.services.recovery_action_changes import (
            ACTION_PUBLICATIONS,
            ActionPublications,
        )
        from mycelial.services.recovery_quota_accounting import (
            QUOTA_CAPTURE,
            QuotaCaptureTransaction,
        )

        capture = self.accounting
        if capture is None:
            with self._engine.begin() as connection:
                connection.info[LOCKED_READS] = {}
                try:
                    yield connection
                finally:
                    finish_reads(connection.info.pop(LOCKED_READS, {}))
            return
        quota = QuotaCaptureTransaction(capture)
        actions = ActionPublications()
        denied_approvals: set[UUID] = set()
        try:
            with self._engine.begin() as connection:
                connection.info[LOCKED_READS] = {}
                connection.info[QUOTA_CAPTURE] = quota
                connection.info[ACTION_PUBLICATIONS] = actions
                connection.info[_DENIED_APPROVALS] = denied_approvals
                try:
                    yield connection
                    keys, gap = quota.save(connection)
                finally:
                    finish_reads(connection.info.pop(LOCKED_READS, {}))
                    connection.info.pop(QUOTA_CAPTURE, None)
                    connection.info.pop(ACTION_PUBLICATIONS, None)
                    connection.info.pop(_DENIED_APPROVALS, None)
        except ServiceFault, SQLAlchemyError:
            if denied_approvals and self.actions is not None:
                from mycelial.services.approvals import ApprovalStore

                try:
                    ApprovalStore(self.actions.store).persist_denials(denied_approvals)
                except ServiceFault, SQLAlchemyError:
                    # No retry can turn an unavailable safety write or proof into permission.
                    pass
            raise
        deadline = time.monotonic() + 5
        for key in keys:
            capture.publish(key, deadline=deadline)
        if self.actions is not None:
            for key in actions.keys:
                self.actions.publish(key, deadline=deadline)
        if gap or actions.gap:
            raise ServiceFault("journal_capture_pending")

    def connect(self) -> Connection:
        """Open a connection for callers that manage accounting explicitly."""
        return self._engine.connect()

    def dispose(self) -> None:
        """Dispose the original bounded pool."""
        self._engine.dispose()


class DatabasePools:
    """Keep safety/management connections separate from ordinary work."""

    def __init__(self, settings: DatabaseSettings, kind: Literal["agent", "network"]) -> None:
        """Create lazily connecting pools, never an implicit schema or migration."""
        profile = PoolProfile.for_service(kind)
        self.ordinary = RuntimePool(create_pool(settings, profile.ordinary, control=False))
        self.control = RuntimePool(create_pool(settings, profile.control, control=True))

    def close(self) -> None:
        """Dispose both pools after ingress and coordinator shutdown."""
        self.ordinary.dispose()
        self.control.dispose()


def _build_is_compatible(connection: Connection, revision: str) -> bool:
    """Ask the migration job's record whether only expand steps separate this build."""
    if connection.execute(
        text("SELECT to_regclass('migration.compatible_builds') IS NULL")
    ).scalar_one():
        return False
    return bool(
        connection.execute(
            text(
                "SELECT EXISTS(SELECT FROM migration.compatible_builds "
                "WHERE schema_revision=:schema AND build_revision=:build)"
            ),
            {"schema": revision, "build": SCHEMA_REVISION},
        ).scalar_one()
    )


_RUNTIME_STATE = text("""
    SELECT (SELECT version_num FROM control.alembic_version),
      current_setting('synchronous_commit')='on' AND current_setting('fsync')='on'
        AND current_setting('full_page_writes')='on',
      (SELECT NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole
         AND NOT r.rolreplication
         AND NOT EXISTS(SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid)
         AND NOT r.rolbypassrls
         AND NOT has_database_privilege(current_user,current_database(),'CREATE')
         AND NOT has_database_privilege(current_user,current_database(),'TEMPORARY')
         AND NOT has_schema_privilege(current_user,'control','CREATE')
         AND NOT has_schema_privilege(current_user,'payload','CREATE')
         AND NOT has_schema_privilege(current_user,'public','CREATE')
       FROM pg_roles r WHERE r.rolname=current_user),
      extract(epoch FROM clock_timestamp())
""")


def require_schema(connection: Connection, *, runtime: bool, clock: bool = False) -> None:
    """Deny incompatible schemas, privileged runtime roles or unsafe transaction settings.

    With ``clock``, also deny fresh authority when the database clock diverges.
    """
    # One statement: each guarded transaction asks this, often while it holds a lock.
    # Nested guards of one transaction need one answer after the lock. The session
    # settings can change only with a statement that also ends this memory.
    if proved_locked(connection, ("schema", runtime, clock)):
        return
    revision, durable, safe, now = connection.execute(_RUNTIME_STATE).one()
    if revision != SCHEMA_REVISION and not (runtime and _build_is_compatible(connection, revision)):
        raise ServiceFault("schema_incompatible")
    if durable is not True:
        raise ServiceFault("unsafe_database_durability")
    if runtime and safe is not True:
        raise ServiceFault("runtime_database_role_overprivileged")
    if clock and not clock_agrees(now):
        raise ServiceFault("untrustworthy_clock")
    remember_proof(connection, ("schema", runtime, clock))


def clock_agrees(observed: Any) -> bool:
    """Compare the database clock with this process at the time of the answer."""
    return abs(float(observed) - time.time()) <= 5


def migrate(settings: DatabaseSettings) -> None:
    """Migrate an empty database, or check a current one.

    A database with a service identity also needs a backup:
    use ``schema_migration.run_migration``.
    """
    from mycelial.services.schema_migration import run_migration

    run_migration(settings)
