"""Run forward schema changes as one locked, recorded and restartable operator job.

A revision file names its phase:

- ``expand`` adds only what the code of the previous revision can ignore. That code may
  keep running, and the job records this as a compatible build.
- ``backfill`` changes rows in small batches. The module has ``backfill(connection, cursor)``,
  which changes one bounded batch and returns the next cursor, or ``None`` at the end. Each
  batch commits together with its cursor, so a stopped job repeats no batch.
- ``contract`` is each other change. No older code may use the result.

Revisions without a phase are older than this job and count as ``contract``.

Security constraints:

- Every service transaction reads ``control.alembic_version``. The job takes the exclusive
  lock of that table, so it waits for admitted transactions and holds back new ones. Between
  two transactions of one job the version is ``CLOSED``, which each build refuses, old or new.
- Usage may not fall, and the identities and states of work, external actions, permissions
  and accepted contracts may not change. A difference rolls the step back.
- There is no way back to an older schema. A build that does not know the current revision
  is refused before it changes anything.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.backup_crypto import inspect_backup
from mycelial.services.backup_settings import BackupSettings
from mycelial.services.database import create_pool, require_schema
from mycelial.services.recovery_capture import LEASE_SECONDS
from mycelial.services.settings import DatabaseSettings, ServiceFault

if TYPE_CHECKING:
    # Alembic needs about 11 MB. Each service process loads this module, but only a
    # migration uses Alembic, so each function below imports it when it starts.
    from alembic.config import Config
    from alembic.script import Script, ScriptDirectory

Phase = Literal["expand", "backfill", "contract"]

CLOSED = "closed_for_migration"
BACKUP_MAX_AGE_SECONDS = 3600
VERSION_DIRECTORIES = [Path(__file__).with_name("migrations") / "versions"]

_LOCK = 73194504
_STEP_SECONDS = 600
# Values that count use: a migration may charge for new bookkeeping, never forget use.
_USAGE = {
    "storage_usage": ("control_bytes", "payload_bytes", "proof_replay_bytes"),
    "delivery_usage": ("inbox", "outbox", "receipt_sequence"),
    "work_capacity": ("running", "pending", "return_reserved"),
}
# Identities, and the states that say whether an external action is still uncertain.
_IDENTITIES = {
    "instance": ("instance_id", "kind", "owner_id", "network_id"),
    "principals": ("principal_id", "issuer", "subject", "client_id", "kind", "scopes", "enabled"),
    "identity_revocations": ("issuer", "kind", "reference"),
    "memberships": ("agent_id", "state"),
    "definitions": ("kind", "name", "version", "sha256"),
    "definition_activations": ("activation_id",),
    "work_contracts": ("name", "version", "sha256"),
    "work_requests": ("requester_id", "request_id", "request_sha256"),
    "work_tasks": ("task_id", "requester_id", "request_id"),
    "work_attempts": ("action_id", "request_id"),
    "request_allocations": ("allocation_id", "reservation_held", "continuation_open"),
    "goals": ("goal_id",),
    "approvals": ("approval_id", "action_id", "consumed_claim_id"),
    "configuration_claims": ("claim_id", "action_id"),
    "broker_actions": ("action_id", "state", "claim_id", "generation"),
    "action_reconciliations": ("action_id", "receipt"),
    "disclosure_sends": ("action_id", "state", "claim_id"),
    "inbox": ("receipt_id", "state"),
    "outbox": ("intent_id", "state", "attempt_generation"),
    "worker_jobs": ("job_id", "task_id", "session_active"),
    "decision_jobs": ("job_id", "occupied"),
    "artifacts": ("artifact_id", "state", "content_sha256"),
}
_JOURNAL = """
CREATE SCHEMA IF NOT EXISTS migration;
CREATE TABLE IF NOT EXISTS migration.runs (
    run_id uuid PRIMARY KEY,
    source_revision varchar(32),
    target_revision varchar(32) NOT NULL,
    current_revision varchar(32),
    backup_id uuid,
    baseline jsonb NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_run ON migration.runs((true))
    WHERE completed_at IS NULL;
CREATE TABLE IF NOT EXISTS migration.backfills (
    revision varchar(32) PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES migration.runs,
    cursor jsonb,
    batches bigint NOT NULL DEFAULT 0 CHECK(batches>=0),
    completed_at timestamptz
);
CREATE TABLE IF NOT EXISTS migration.compatible_builds (
    schema_revision varchar(32) NOT NULL,
    build_revision varchar(32) NOT NULL,
    PRIMARY KEY(schema_revision,build_revision)
);
REVOKE ALL ON SCHEMA migration FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA migration FROM PUBLIC;
-- Revision names are public. The running service asks only this one question.
GRANT USAGE ON SCHEMA migration TO PUBLIC;
GRANT SELECT ON migration.compatible_builds TO PUBLIC;
"""


@dataclass(frozen=True)
class MigrationBackup:
    """Name the signed backup that an operator made of the stopped service."""

    settings: BackupSettings
    backup_id: UUID


@dataclass(frozen=True)
class _State:
    """Describe the database before the job changes it."""

    revision: str | None
    run: dict[str, Any] | None
    populated: bool


def _scripts() -> tuple[Config, ScriptDirectory]:
    from alembic.config import Config
    from alembic.script import ScriptDirectory

    config = Config()
    config.set_main_option("script_location", str(Path(__file__).with_name("migrations")))
    config.set_main_option("path_separator", "newline")
    config.set_main_option("version_locations", "\n".join(map(str, VERSION_DIRECTORIES)))
    return config, ScriptDirectory.from_config(config)


def _phase(script: Script) -> Phase:
    phase = getattr(script.module, "phase", "contract")
    if phase not in {"expand", "backfill", "contract"} or (phase == "backfill") != hasattr(
        script.module, "backfill"
    ):
        raise ServiceFault("invalid_migration_revision")
    return cast(Phase, phase)


def _steps(scripts: ScriptDirectory, revision: str | None) -> list[Script]:
    """List the revisions after the current one, oldest first."""
    known = [script.revision for script in scripts.walk_revisions()]
    if revision is not None and revision not in known:
        # A newer build made this schema. An older build never changes it back.
        raise ServiceFault("schema_newer_than_build", 409)
    return [
        script
        for script in reversed(list(scripts.iterate_revisions("head", revision or "base")))
        if script.revision != revision
    ]


def _exists(connection: Connection, name: str) -> bool:
    return bool(
        connection.execute(text("SELECT to_regclass(:name) IS NOT NULL"), {"name": name}).scalar()
    )


def _observe(connection: Connection) -> _State:
    revision = None
    if _exists(connection, "control.alembic_version"):
        revision = connection.execute(
            text("SELECT version_num FROM control.alembic_version")
        ).scalar_one_or_none()
    run = None
    if _exists(connection, "migration.runs"):
        row = connection.execute(text("SELECT * FROM migration.runs WHERE completed_at IS NULL"))
        run = next((dict(found) for found in row.mappings()), None)
    if (run is not None) != (revision == CLOSED):
        raise ServiceFault("migration_state_inconsistent")
    if run is not None:
        revision = run["current_revision"]
    populated = _exists(connection, "control.instance") and bool(
        connection.execute(text("SELECT EXISTS(SELECT FROM control.instance)")).scalar_one()
    )
    return _State(revision, run, populated)


def _columns(connection: Connection) -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for table, column in connection.execute(
        text(
            "SELECT c.relname,a.attname FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid "
            "WHERE c.relnamespace=to_regnamespace('control') AND c.relkind IN ('r','p') "
            "AND a.attnum>0 AND NOT a.attisdropped"
        )
    ):
        found.setdefault(table, set()).add(column)
    return found


def _baseline(connection: Connection) -> dict[str, Any]:
    """Record the protected values that the source schema already has."""
    present = _columns(connection)
    kept = {
        name: {
            table: [column for column in columns if column in present[table]]
            for table, columns in group.items()
            if set(columns) & present.get(table, set())
        }
        for name, group in (("usage", _USAGE), ("identities", _IDENTITIES))
    }
    return _measure(connection, kept)


def _measure(connection: Connection, wanted: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Read the named columns. The names come from this module, never from a caller."""
    usage = {
        table: dict(
            connection.exec_driver_sql(f"SELECT {','.join(columns)} FROM control.{table}")  # noqa: S608
            .mappings()
            .one()
        )
        for table, columns in wanted["usage"].items()
    }
    identities = {}
    for table, columns in wanted["identities"].items():
        rows, digest = connection.exec_driver_sql(
            "SELECT count(*),coalesce(sum(hashtextextended("  # noqa: S608
            f"jsonb_build_array({','.join(columns)})::text,0)::numeric),0)::text "
            f"FROM control.{table}"
        ).one()
        identities[table] = {"columns": list(columns), "rows": rows, "digest": digest}
    return {"usage": usage, "identities": identities}


def _require_unchanged(connection: Connection, before: dict[str, Any]) -> None:
    """Refuse lost use, a changed state of work or a lost contract identity."""
    wanted = {
        "usage": {table: list(values) for table, values in before["usage"].items()},
        "identities": {table: value["columns"] for table, value in before["identities"].items()},
    }
    present = _columns(connection)
    if any(
        not set(columns) <= present.get(table, set())
        for group in wanted.values()
        for table, columns in group.items()
    ):
        raise ServiceFault("migration_invariant_failed", 409)
    after = _measure(connection, wanted)
    if after["identities"] != before["identities"] or any(
        after["usage"][table][column] < value
        for table, values in before["usage"].items()
        for column, value in values.items()
    ):
        raise ServiceFault("migration_invariant_failed", 409)


def _require_complete_schema(connection: Connection) -> None:
    """Require exactly the reviewed control tables, and no half-built index or constraint."""
    from mycelial.services.control_exports import source_schema_matches

    if not source_schema_matches(connection):
        raise ServiceFault("migration_schema_mismatch", 409)
    unfinished = connection.execute(
        text(
            "SELECT EXISTS(SELECT FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid "
            "WHERE NOT i.indisvalid AND c.relnamespace IN "
            "(to_regnamespace('control'),to_regnamespace('payload'))) "
            "OR EXISTS(SELECT FROM pg_constraint WHERE NOT convalidated AND connamespace IN "
            "(to_regnamespace('control'),to_regnamespace('payload')))"
        )
    ).scalar_one()
    if unfinished:
        raise ServiceFault("migration_schema_mismatch", 409)


def lock_operator(connection: Connection) -> None:
    """Admit one operator job on this database.

    The lock belongs to the session, so it also covers the time between transactions. It
    ends when the caller closes its engine or its process stops.
    """
    locked = connection.execute(
        text("SELECT pg_try_advisory_lock(:lock)"), {"lock": _LOCK}
    ).scalar_one()
    if locked is not True:
        raise ServiceFault("migration_in_progress", 409)


def require_stopped(connection: Connection, code: str = "migration_service_connected") -> None:
    """Refuse while a login that can change service usage is still connected."""
    connected = connection.execute(
        text(
            "SELECT EXISTS(SELECT FROM pg_stat_activity a JOIN pg_roles r ON r.oid=a.usesysid "
            "WHERE a.datname=current_database() AND a.pid<>pg_backend_pid() "
            "AND NOT r.rolsuper AND r.rolname<>current_user "
            "AND has_any_column_privilege(r.oid,'control.storage_usage','UPDATE'))"
        )
    ).scalar_one()
    if connected:
        raise ServiceFault(code, 409)


def _require_backup(
    connection: Connection, backup: MigrationBackup, revision: str, *, stopped: bool
) -> None:
    """Require a fresh signed backup of exactly this database and schema."""
    # The current consent of each configuration body needs the schema of this build. This
    # check reads no content, so the signed deadline is enough.
    found = inspect_backup(backup.settings, backup.backup_id, signed_deadline_only=True)
    instance = connection.execute(
        text("SELECT kind,instance_id::text AS id FROM control.instance")
    ).one()
    if (found.authority_kind, found.authority_id) != tuple(instance) or (
        found.schema_revision != revision
    ):
        raise ServiceFault("migration_backup_mismatch", 409)
    fresh = connection.execute(
        text(
            "SELECT :created BETWEEN clock_timestamp()-:age*interval '1 second' "
            "AND clock_timestamp()+interval '5 seconds'"
        ),
        {"created": found.created_at, "age": BACKUP_MAX_AGE_SECONDS},
    ).scalar_one()
    if not fresh:
        raise ServiceFault("migration_backup_too_old", 409)
    if stopped and _served_after(connection, found.created_at):
        raise ServiceFault("migration_backup_before_stop", 409)


def _served_after(connection: Connection, created: datetime) -> bool:
    """Find work of the service that is not in the backup.

    A live coordinator renews its lease, and each accepted request stores its proof.
    """
    evidence = {
        "control.coordinator": "expires_at-:lease*interval '1 second'",
        "control.proof_replay": "seen_at",
    }
    return any(
        connection.execute(
            text(f"SELECT EXISTS(SELECT FROM {table} WHERE {moment}>:created)"),  # noqa: S608
            {"created": created}
            | ({"lease": LEASE_SECONDS} if table == "control.coordinator" else {}),
        ).scalar_one()
        for table, moment in evidence.items()
        if _exists(connection, table)
    )


def migration_plan(settings: DatabaseSettings) -> dict[str, Any]:
    """Show the steps and the conditions of the next job without a change."""
    _, scripts = _scripts()
    engine = create_pool(settings, 1, control=False)
    try:
        with engine.begin() as connection:
            connection.execute(text("SET TRANSACTION READ ONLY"))
            state = _observe(connection)
            steps = _steps(scripts, state.revision)
            backfills = []
            if state.run is not None:
                backfills = [
                    dict(row)
                    for row in connection.execute(
                        text(
                            "SELECT revision,batches,completed_at IS NOT NULL AS complete "
                            "FROM migration.backfills WHERE run_id=:run ORDER BY revision"
                        ),
                        {"run": state.run["run_id"]},
                    ).mappings()
                ]
    except SQLAlchemyError:
        raise ServiceFault("operator_migration_failed") from None
    finally:
        engine.dispose()
    fresh = state.populated and state.run is None and bool(steps)
    return {
        "currentRevision": state.revision,
        "targetRevision": scripts.get_current_head(),
        "steps": [{"revision": step.revision, "phase": _phase(step)} for step in steps],
        "backupRequired": fresh,
        "stopRequired": state.populated
        and (state.run is not None or any(_phase(step) != "expand" for step in steps)),
        "openRun": None
        if state.run is None
        else {"runId": str(state.run["run_id"]), "backfills": backfills},
    }


def run_migration(
    settings: DatabaseSettings,
    *,
    backup: MigrationBackup | None = None,
    runtime_role: str | None = None,
) -> dict[str, Any]:
    """Start the job, or continue the open one, until the schema of this build is complete."""
    from alembic.util import CommandError

    config, scripts = _scripts()
    engine = create_pool(settings, 1, control=False)
    try:
        with engine.connect() as connection:
            with connection.begin():
                if (
                    connection.execute(
                        text(
                            "SELECT has_database_privilege("
                            "current_user,current_database(),'CREATE')"
                        )
                    ).scalar_one()
                    is not True
                ):
                    raise ServiceFault("operator_migrator_role_required")
                lock_operator(connection)
                connection.exec_driver_sql(f"SET statement_timeout='{_STEP_SECONDS}s'")
                connection.exec_driver_sql("SET lock_timeout='10s'")
                state = _observe(connection)
            return _Job(connection, config, scripts, state, backup, runtime_role).run()
    except SQLAlchemyError, RuntimeError, CommandError:
        raise ServiceFault("operator_migration_failed") from None
    finally:
        engine.dispose()


class _Job:
    """Keep one job on the one connection that holds its lock."""

    def __init__(
        self,
        connection: Connection,
        config: Config,
        scripts: ScriptDirectory,
        state: _State,
        backup: MigrationBackup | None,
        runtime_role: str | None,
    ) -> None:
        """Read the remaining steps before the first change."""
        self.connection = connection
        self.config = config
        config.attributes["connection"] = connection
        self.scripts = scripts
        self.state = state
        self.backup = backup
        self.runtime_role = runtime_role
        self.steps = _steps(scripts, state.revision)
        self.head = scripts.get_current_head()
        self.online = state.run is None and all(_phase(step) == "expand" for step in self.steps)
        self.run_id = state.run["run_id"] if state.run is not None else uuid4()
        self.baseline: dict[str, Any] = {} if state.run is None else state.run["baseline"]
        self.revision = state.revision

    def run(self) -> dict[str, Any]:
        """Apply each stage in one transaction, then the batches of its backfill."""
        from alembic import command

        source = self.revision if self.state.run is None else self.state.run["source_revision"]
        if self.state.run is None and not self.steps:
            with self.connection.begin():
                self._reopen_checks()
            return self._result("current", source)
        if self.state.run is None and self.state.populated and self.backup is None:
            raise ServiceFault("migration_backup_required", 409)
        self._backfill()
        while self.steps:
            stage = self._next_stage()
            with self._closed():
                self._start_or_continue()
                command.upgrade(self.config, stage[-1].revision)
                self.revision = stage[-1].revision
                self.steps = self.steps[len(stage) :]
                if _phase(stage[-1]) == "backfill":
                    self.connection.execute(
                        text("INSERT INTO migration.backfills(revision,run_id) VALUES(:rev,:run)"),
                        {"rev": self.revision, "run": self.run_id},
                    )
                    self._keep_closed()
                else:
                    self._complete()
            self._backfill()
        with self.connection.begin():
            unfinished = self._open()
        if unfinished:
            # The last step was a backfill, or an earlier job stopped before the final check.
            with self._closed():
                self._start_or_continue()
                self._complete()
        return self._result("migrated", source)

    def _result(self, status: str, source: str | None) -> dict[str, Any]:
        return {
            "status": status,
            "sourceRevision": source,
            "currentRevision": self.revision,
            "runtimeGranted": self.runtime_role is not None,
        }

    def _next_stage(self) -> list[Script]:
        """Take all steps up to the next backfill; they succeed or fail together."""
        stage = []
        for step in self.steps:
            stage.append(step)
            if _phase(step) == "backfill":
                break
        return stage

    @contextmanager
    def _closed(self) -> Iterator[None]:
        """Hold back every service transaction, and undo the whole step after a failure."""
        with self.connection.begin():
            if self.revision is not None:
                self.connection.exec_driver_sql(
                    "LOCK TABLE control.alembic_version IN ACCESS EXCLUSIVE MODE"
                )
                stored = self.connection.exec_driver_sql(
                    "SELECT version_num FROM control.alembic_version"
                ).scalar_one()
                if stored != (CLOSED if self._open() else self.revision):
                    raise ServiceFault("migration_state_inconsistent")
            if self.state.populated and not self.online:
                require_stopped(self.connection)
            yield

    def _open(self) -> bool:
        if not _exists(self.connection, "migration.runs"):
            return False
        return bool(
            self.connection.execute(
                text(
                    "SELECT EXISTS(SELECT FROM migration.runs "
                    "WHERE run_id=:run AND completed_at IS NULL)"
                ),
                {"run": self.run_id},
            ).scalar_one()
        )

    def _start_or_continue(self) -> None:
        """Record a new job with its baseline, or give the true revision back to Alembic."""
        if self._open():
            self._set_version(self.revision)
            self.connection.execute(
                text("UPDATE migration.runs SET target_revision=:target WHERE run_id=:run"),
                {"target": self.head, "run": self.run_id},
            )
            return
        if self.state.populated:
            if self.backup is None or self.revision is None:
                raise ServiceFault("migration_backup_required", 409)
            _require_backup(self.connection, self.backup, self.revision, stopped=not self.online)
        self.connection.exec_driver_sql("CREATE SCHEMA IF NOT EXISTS control")
        self.connection.exec_driver_sql("REVOKE ALL ON SCHEMA control FROM PUBLIC")
        self.connection.exec_driver_sql(_JOURNAL)
        self.baseline = _baseline(self.connection)
        self.connection.execute(
            text(
                "INSERT INTO migration.runs(run_id,source_revision,target_revision,"
                "current_revision,backup_id,baseline) "
                "VALUES(:run,:source,:target,:source,:backup,CAST(:baseline AS jsonb))"
            ),
            {
                "run": self.run_id,
                "source": self.revision,
                "target": self.head,
                "backup": self.backup.backup_id if self.backup is not None else None,
                "baseline": rfc8785.dumps(self.baseline).decode(),
            },
        )

    def _set_version(self, revision: str | None) -> None:
        self.connection.execute(
            text("UPDATE control.alembic_version SET version_num=:revision"),
            {"revision": revision},
        )

    def _keep_closed(self) -> None:
        _require_unchanged(self.connection, self.baseline)
        self.connection.execute(
            text("UPDATE migration.runs SET current_revision=:revision WHERE run_id=:run"),
            {"revision": self.revision, "run": self.run_id},
        )
        self._set_version(CLOSED)

    def _backfill(self) -> None:
        """Run the open backfill, one committed batch at a time."""
        with self.connection.begin():
            row = None
            if self._open():
                row = self.connection.execute(
                    text(
                        "SELECT revision,cursor FROM migration.backfills "
                        "WHERE run_id=:run AND completed_at IS NULL"
                    ),
                    {"run": self.run_id},
                ).one_or_none()
        if row is None:
            return
        script = self.scripts.get_revision(row.revision)
        cursor = row.cursor
        while True:
            with self.connection.begin():
                following = script.module.backfill(self.connection, cursor)
                if following is not None and following == cursor:
                    raise ServiceFault("migration_backfill_stalled")
                self.connection.execute(
                    text(
                        "UPDATE migration.backfills SET cursor=CAST(:cursor AS jsonb),"
                        "batches=batches+1,completed_at=CASE WHEN :done THEN clock_timestamp() END "
                        "WHERE revision=:revision"
                    ),
                    {
                        "cursor": None if following is None else rfc8785.dumps(following).decode(),
                        "done": following is None,
                        "revision": row.revision,
                    },
                )
            if following is None:
                return
            cursor = following

    def _reopen_checks(self) -> None:
        require_schema(self.connection, runtime=False)
        _require_complete_schema(self.connection)
        if self.runtime_role is not None:
            from mycelial.services.operator import grant_runtime

            grant_runtime(self.connection, self.runtime_role)

    def _complete(self) -> None:
        """Check the result and open the schema again in the same transaction."""
        _require_unchanged(self.connection, self.baseline)
        self._reopen_checks()
        # Each build is compatible while only expand steps separate it from this schema.
        for script in self.scripts.iterate_revisions("head", "base"):
            if _phase(script) != "expand" or not isinstance(script.down_revision, str):
                break
            self.connection.execute(
                text(
                    "INSERT INTO migration.compatible_builds VALUES(:schema,:build) "
                    "ON CONFLICT DO NOTHING"
                ),
                {"schema": self.head, "build": script.down_revision},
            )
        self.connection.execute(
            text(
                "UPDATE migration.runs SET current_revision=:revision,"
                "completed_at=clock_timestamp() WHERE run_id=:run"
            ),
            {"revision": self.revision, "run": self.run_id},
        )
