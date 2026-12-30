"""Run the locked schema migration job through its command against real PostgreSQL."""

from __future__ import annotations

import json
import os
import platform
import re
import secrets
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
from sqlalchemy import Engine, Select, literal_column, select, table, text

from mycelial.services import control_exports, database, schema_migration
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import SCHEMA_REVISION, create_pool, require_schema
from mycelial.services.operator import provision_database
from mycelial.services.schema_migration import CLOSED, MigrationBackup, run_migration
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from tools.identity_fixture import write_private
from tools.restore_snapshot_fixture import SnapshotArchive, create_snapshot_archive
from tools.restore_successor_fixture import write_settings
from tools.schema_drill import BATCH, ROWS, write_revisions
from tools.service_fixture import ServiceFixture, start_service, wait_for_service_ready

pytestmark = [
    pytest.mark.acceptance("A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_UPGRADE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL upgrade qualification",
    ),
]


@dataclass
class Agent:
    """One bootstrapped agent database, its three logins and the drill revisions."""

    fixture: ServiceFixture
    settings: ServiceSettings
    migrator: DatabaseSettings
    exporter: DatabaseSettings
    path: Path
    operator: Engine
    runtime: Engine
    archives: list[SnapshotArchive] = field(default_factory=list)

    def command(self, *arguments: str, drill: bool = True) -> list[str]:
        drilled = ["-m", "tools.schema_drill", str(self.path / "drill")]
        start = drilled if drill else ["-m", "mycelial"]
        reference = self.path / "migrator.toml"
        if not reference.exists():
            write_settings(reference, self.migrator)
        return [sys.executable, *start, "database", *arguments, "--migrator", str(reference)]

    def run(self, *arguments: str, drill: bool = True) -> tuple[int, Any]:
        done = subprocess.run(
            self.command(*arguments, drill=drill),
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if done.returncode == 0:
            return 0, json.loads(done.stdout)
        found = re.fullmatch(r"Database operation failed: (\w+)\.\n", done.stderr)
        assert found is not None and done.stdout == "", done.stderr
        return done.returncode, found[1]

    def backup(self) -> list[str]:
        """Make a real signed and encrypted backup, and name it for the command."""
        archive = create_snapshot_archive(
            self.settings, self.exporter, self.path / f"backup-{uuid4().hex}"
        )
        self.archives.append(archive)
        profile = self.path / f"{archive.backup_id}.toml"
        write_settings(profile, archive.settings)
        return ["--backup-config", str(profile), "--backup-id", str(archive.backup_id)]

    def scalar(self, statement: str) -> Any:
        with self.operator.begin() as connection:
            return connection.execute(text(statement)).scalar_one()

    def change(self, statement: str) -> None:
        with self.operator.begin() as connection:
            connection.execute(text(statement))

    def admit(self) -> None:
        """Do what each service transaction does first."""
        with self.runtime.begin() as connection:
            require_schema(connection, runtime=True)

    def stop(self) -> None:
        """End the service's connections."""
        self.runtime.dispose()


@pytest.fixture(scope="module")
def postgres() -> Iterator[ServiceFixture]:
    fixture = ServiceFixture.start()
    assert isinstance(fixture, ServiceFixture)
    try:
        yield fixture
    finally:
        fixture.close()


@pytest.fixture
def agent(postgres: ServiceFixture, tmp_path: Path) -> Iterator[Agent]:
    """Bootstrap one agent with used quota, an uncertain action and an accepted contract."""
    name = uuid4().hex[:12]
    settings, migrator = postgres.provision(name, owner=uuid4().int, agent=uuid4().int)
    password = tmp_path / "exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = settings.database.model_copy(
        update={"role": f"backup_{name}", "password_file": str(password)}
    )
    provision_backup_exporter(
        postgres.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    operator = create_pool(migrator, 1, control=False)
    runtime = create_pool(settings.database, 1, control=False)
    try:
        with operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.broker_actions(action_id,job_id,task_id,operation_id,"
                    "generation,action_key_sha256,request_sha256,body_sha256,claim_id,claimed_at,"
                    "state) VALUES(:id,:id,:id,:id,1,:sha,:sha,:sha,:id,clock_timestamp(),"
                    "'uncertain')"
                ),
                {"id": uuid4(), "sha": "a" * 64},
            )
            connection.execute(
                text("INSERT INTO control.work_contracts VALUES('profile','1',:sha)"),
                {"sha": "b" * 64},
            )
        yield Agent(postgres, settings, migrator, exporter, tmp_path, operator, runtime)
    finally:
        operator.dispose()
        runtime.dispose()


def _rows(name: str) -> Select[Any]:
    return select(literal_column("*")).select_from(table(name, schema="control"))


def evidence(agent: Agent) -> dict[str, list[tuple[Any, ...]]]:
    """Read every control row that this test wrote or that counts use."""
    with agent.operator.begin() as connection:
        return {
            name: [tuple(row) for row in connection.execute(_rows(name))]
            for name in (
                "storage_usage",
                "delivery_usage",
                "broker_actions",
                "work_contracts",
                "principals",
                "instance",
            )
        }


def test_the_command_runs_all_phases_and_opens_again(agent: Agent) -> None:
    revisions = write_revisions(agent.path / "drill", "expand", "backfill", "contract")
    before = evidence(agent)
    agent.admit()
    code, installed = agent.run("plan", drill=False)
    assert (code, installed["steps"], installed["backupRequired"]) == (0, [], False)
    code, plan = agent.run("plan")
    assert code == 0
    assert plan == {
        "currentRevision": SCHEMA_REVISION,
        "targetRevision": revisions[-1],
        "steps": [
            {"revision": revision, "phase": phase}
            for revision, phase in zip(revisions, ("expand", "backfill", "contract"), strict=True)
        ],
        "backupRequired": True,
        "stopRequired": True,
        "openRun": None,
    }
    # The service is still connected, and then no backup is named.
    assert agent.run("migrate") == (5, "migration_backup_required")
    backup = agent.backup()
    assert agent.run("migrate", *backup) == (5, "migration_service_connected")
    agent.stop()

    code, result = agent.run("migrate", *backup, "--runtime-role", agent.settings.database.role)
    assert (code, result) == (
        0,
        {
            "status": "migrated",
            "sourceRevision": SCHEMA_REVISION,
            "currentRevision": revisions[-1],
            "runtimeGranted": True,
        },
    )
    assert evidence(agent) == before
    assert agent.scalar("SELECT count(*) FROM drill.items WHERE changes=1") == ROWS
    assert agent.scalar("SELECT batches FROM migration.backfills") == ROWS // BATCH
    assert (
        agent.scalar("SELECT backup_id FROM migration.runs WHERE backup_id IS NOT NULL")
        == agent.archives[0].backup_id
    )
    # The build before a contract step may not use the result, and may not change it back.
    with pytest.raises(ServiceFault, match="schema_incompatible"):
        agent.admit()
    agent.stop()
    assert agent.run("migrate", drill=False) == (5, "schema_newer_than_build")
    assert agent.run("plan", drill=False) == (5, "schema_newer_than_build")
    # A second start changes nothing and needs no backup.
    code, again = agent.run("migrate")
    assert (code, again["status"]) == (0, "current")
    # One job made the database, and one changed it.
    assert agent.scalar("SELECT count(*) FROM migration.runs") == 2


def test_a_killed_backfill_stays_closed_and_continues_without_a_repeated_batch(
    agent: Agent,
) -> None:
    drill = agent.path / "drill"
    revisions = write_revisions(drill, "expand", "backfill", "contract")
    before = evidence(agent)
    (drill / "pause").touch()
    process = subprocess.Popen(
        agent.command("migrate", *agent.backup()), stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    try:
        deadline = time.monotonic() + 60
        while not (drill / "reached").exists():
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        # Another job cannot start beside it.
        assert agent.run("migrate") == (5, "migration_in_progress")
    finally:
        process.kill()
        process.wait(timeout=10)
        process.communicate()
    (drill / "pause").unlink()

    # Three batches are committed. Neither the old build nor the new one may work now.
    assert agent.scalar("SELECT version_num FROM control.alembic_version") == CLOSED
    with pytest.raises(ServiceFault, match="schema_incompatible"):
        agent.admit()
    agent.stop()
    deadline = time.monotonic() + 30
    while agent.scalar("SELECT count(*) FROM pg_locks WHERE locktype='advisory'"):
        assert time.monotonic() < deadline
        time.sleep(0.2)
    code, plan = agent.run("plan")
    assert code == 0 and plan["currentRevision"] == revisions[1]
    assert plan["openRun"]["backfills"] == [
        {"revision": revisions[1], "batches": 3, "complete": False}
    ]
    assert (plan["backupRequired"], plan["stopRequired"]) == (False, True)

    code, result = agent.run("migrate")
    assert (code, result["status"], result["sourceRevision"]) == (0, "migrated", SCHEMA_REVISION)
    assert agent.scalar("SELECT count(*) FROM drill.items WHERE changes=1") == ROWS
    assert agent.scalar("SELECT batches FROM migration.backfills") == ROWS // BATCH
    assert agent.scalar("SELECT version_num FROM control.alembic_version") == revisions[-1]
    assert evidence(agent) == before


def test_a_failure_after_the_backfill_stays_closed_until_a_repaired_build_continues(
    agent: Agent,
) -> None:
    drill = agent.path / "drill"
    write_revisions(drill, "expand", "backfill", "broken")
    before = evidence(agent)
    assert agent.run("migrate", *agent.backup()) == (7, "operator_migration_failed")
    assert agent.scalar("SELECT version_num FROM control.alembic_version") == CLOSED
    # A repaired release has another last step. The finished batches stay finished.
    for path in drill.glob("v9003*"):
        path.unlink()
    revisions = write_revisions(drill, "expand", "backfill", "contract")
    code, result = agent.run("migrate")
    assert (code, result["currentRevision"]) == (0, revisions[-1])
    assert agent.scalar("SELECT count(*) FROM drill.items WHERE changes=1") == ROWS
    assert evidence(agent) == before


def test_expand_only_steps_keep_the_running_build_at_work(agent: Agent) -> None:
    revisions = write_revisions(agent.path / "drill", "expand")
    code, plan = agent.run("plan")
    assert code == 0
    assert (plan["backupRequired"], plan["stopRequired"]) == (True, False)
    agent.admit()
    code, result = agent.run("migrate", *agent.backup())
    assert (code, result["currentRevision"]) == (0, revisions[-1])
    # The same connected login continues, but this build does no operator task there.
    agent.admit()
    with (
        agent.operator.begin() as connection,
        pytest.raises(ServiceFault, match="schema_incompatible"),
    ):
        require_schema(connection, runtime=False)
    # The runtime login cannot declare a build compatible, or read the journal.
    for statement in (
        "INSERT INTO migration.compatible_builds VALUES('x','y')",
        "SELECT * FROM migration.runs",
        "UPDATE control.alembic_version SET version_num='x'",
    ):
        with (
            agent.runtime.connect() as connection,
            pytest.raises(Exception, match="permission denied"),
        ):
            connection.execute(text(statement))


def test_an_installed_service_works_through_expand_and_stops_for_contract(
    agent: Agent, postgres: ServiceFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    drill = agent.path / "drill"
    image = os.environ.get("MYCELIAL_SERVICE_IMAGE")
    if not image:
        pytest.fail("service_image_qualification_required")
    container = start_service(postgres, agent.settings, image)

    def ready() -> int:
        with httpx2.Client(verify=postgres.tls, trust_env=False, timeout=10) as client:
            return client.get(f"{agent.settings.control_origin}health/ready").status_code

    (expanded,) = write_revisions(drill, "expand")
    assert agent.run("migrate", *agent.backup())[0] == 0
    assert ready() == 200
    # Only the build of the new schema can make its backup.
    with pytest.raises(ServiceFault, match="schema_incompatible"):
        agent.backup()
    monkeypatch.setattr(control_exports, "SCHEMA_REVISION", expanded)
    # The next step is incompatible, so the job does not start beside the live service.
    write_revisions(drill, "expand", "later")
    assert agent.run("migrate", *agent.backup()) == (5, "migration_service_connected")
    assert ready() == 200
    postgres.docker("restart", "--time", "10", container)
    wait_for_service_ready(postgres, agent.settings, container)
    postgres.docker("stop", "--time", "10", container)
    assert agent.run("migrate", *agent.backup())[0] == 0
    # The old installed service cannot start on the new schema.
    postgres.docker("start", container)
    deadline = time.monotonic() + 30
    while postgres.docker("inspect", "--format", "{{json .State.Running}}", container) == "true":
        assert time.monotonic() < deadline
        time.sleep(0.2)
    assert not agent.scalar(
        "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename LIKE 'runtime\\_%' "
        "AND datname=current_database())"
    )


@pytest.mark.parametrize(
    ("step", "failure"),
    [
        ("lost_usage", "migration_invariant_failed"),
        ("settled_action", "migration_invariant_failed"),
        ("lost_contract", "migration_invariant_failed"),
        ("unreviewed_table", "migration_schema_mismatch"),
        ("open_constraint", "migration_schema_mismatch"),
    ],
)
def test_a_step_that_breaks_a_protected_fact_is_undone(
    agent: Agent, step: str, failure: str
) -> None:
    write_revisions(agent.path / "drill", step)
    agent.change("UPDATE control.storage_usage SET control_bytes=control_bytes+4096")
    before = evidence(agent)
    assert agent.run("migrate", *agent.backup()) == (5, failure)
    # The whole step is gone, so the old build can start again.
    assert evidence(agent) == before
    assert agent.scalar("SELECT to_regclass('control.unreviewed') IS NULL") is True
    assert agent.scalar("SELECT to_regnamespace('migration') IS NOT NULL") is True
    assert agent.scalar("SELECT count(*) FROM migration.runs WHERE completed_at IS NULL") == 0
    agent.admit()


def test_only_a_fresh_backup_of_this_stopped_database_permits_a_change(
    agent: Agent, postgres: ServiceFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    other, other_migrator = postgres.provision(
        f"other_{uuid4().hex[:8]}", owner=uuid4().int, agent=uuid4().int
    )
    write_revisions(agent.path / "drill", "contract")
    monkeypatch.setattr(
        schema_migration,
        "VERSION_DIRECTORIES",
        [*schema_migration.VERSION_DIRECTORIES, agent.path / "drill"],
    )
    backup = agent.backup()
    archive = agent.archives[0]
    named = MigrationBackup(archive.settings, archive.backup_id)

    def refused(code: str, value: MigrationBackup = named) -> None:
        with pytest.raises(ServiceFault, match=code):
            run_migration(agent.migrator, backup=value)
        assert agent.scalar("SELECT version_num FROM control.alembic_version") == SCHEMA_REVISION

    # The coordinator renewed its lease after the backup: later work is not in it.
    agent.change(
        "UPDATE control.coordinator SET expires_at=clock_timestamp()+interval '10 seconds'"
    )
    refused("migration_backup_before_stop")
    agent.change("UPDATE control.coordinator SET expires_at='-infinity'")
    # The service accepted a signed request after the backup.
    agent.change(
        "INSERT INTO control.proof_replay(receiver_id,key_thumbprint,proof_id,seen_at,"
        "valid_until,retain_until,logical_bytes) SELECT gen_random_uuid(),repeat('z',43),'late',"
        "now,now+interval '60 seconds',now+interval '10 minutes',128 FROM clock_timestamp() now"
    )
    refused("migration_backup_before_stop")
    agent.change("DELETE FROM control.proof_replay")
    with monkeypatch.context() as patch:
        patch.setattr(schema_migration, "BACKUP_MAX_AGE_SECONDS", 0)
        refused("migration_backup_too_old")
    refused("invalid_backup_object", MigrationBackup(archive.settings, UUID(int=7)))
    # The signed backup of another agent.
    with pytest.raises(ServiceFault, match="migration_backup_mismatch"):
        run_migration(other_migrator, backup=named)
    assert other.instance_id != agent.settings.instance_id
    # A changed archive.
    archived = Path(archive.settings.directory) / f"{archive.backup_id}.age"
    content = archived.read_bytes()
    archived.write_bytes(content[:-1] + bytes([content[-1] ^ 1]))
    refused("backup_ciphertext_mismatch")
    archived.write_bytes(content)
    assert agent.run("migrate", *backup[:2]) == (2, "complete_migration_backup_required")
    # The backup is good, so now the step itself is reached: there is no table to change.
    refused("operator_migration_failed")


def test_a_service_transaction_that_started_first_finishes_first(agent: Agent) -> None:
    write_revisions(agent.path / "drill", "expand")
    backup = agent.backup()
    with agent.runtime.begin() as connection:
        require_schema(connection, runtime=True)
        process = subprocess.Popen(
            agent.command("migrate", *backup), stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
        deadline = time.monotonic() + 30
        while not agent.scalar("SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted)"):
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
            connection.execute(text("SELECT 1"))
        assert agent.scalar("SELECT to_regnamespace('drill') IS NULL") is True
    output, errors = process.communicate(timeout=60)
    assert process.returncode == 0, errors
    assert json.loads(output)["status"] == "migrated"
    agent.admit()


def test_a_first_migration_needs_no_backup_and_refuses_the_service_login(
    postgres: ServiceFixture, tmp_path: Path
) -> None:
    name = uuid4().hex[:12]
    logins = {}
    for kind in ("runtime", "migrator"):
        password = tmp_path / f"{kind}.password"
        write_private(password, secrets.token_urlsafe(32))
        logins[kind] = postgres.operator_settings().model_copy(
            update={
                "name": f"first_{name}",
                "role": f"{kind}_{name}",
                "password_file": str(password),
            }
        )
    provision_database(postgres.operator_settings(), logins["runtime"], logins["migrator"])
    with pytest.raises(ServiceFault, match="operator_migrator_role_required"):
        run_migration(logins["runtime"])
    result = run_migration(logins["migrator"])
    assert (result["status"], result["sourceRevision"]) == ("migrated", None)
    assert result["currentRevision"] == database.SCHEMA_REVISION
    assert run_migration(logins["migrator"])["status"] == "current"
