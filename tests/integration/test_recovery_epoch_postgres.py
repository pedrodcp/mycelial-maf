"""Move a real source to the next epoch in a planned stop, with no database backup."""

from __future__ import annotations

import contextlib
import io
import json
import os
import platform
import secrets
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.cli import main
from mycelial.services import epoch_cli
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.recovery_baseline import (
    FencedBaseline,
    capture_fenced_baseline,
    read_fenced_baseline,
)
from mycelial.services.recovery_epoch_operator import (
    activate_source,
    propose_rollover,
    release_source_fence,
    settle_open_intents,
)
from mycelial.services.recovery_gap_closure import closable_gaps, close_gaps
from mycelial.services.recovery_journal import (
    AuthorityRef,
    ClientProfile,
    JournalCheckpoint,
    OperatorRegistry,
)
from mycelial.services.settings import DatabaseSettings, ServiceFault
from tools.identity_fixture import write_private
from tools.recovery_baseline_fixture import (
    grant_reader_scopes,
    install_captured_baseline,
    link_client_profiles,
    read_client_profile,
    read_verified_evidence,
)
from tools.recovery_capture_fixture import acquire_as_producer, source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_BASELINE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real TLS PostgreSQL source fencing and independent custody",
    ),
]


def _refuses_the_runtime(database: DatabaseSettings) -> bool:
    pool = create_pool(database, 1, control=False)
    try:
        with pool.connect():
            return False
    except DBAPIError:
        return True
    finally:
        pool.dispose()


def test_each_gap_closes_only_with_its_own_source_row() -> None:
    """Give every gap rule one subject with a source row and one without."""
    owned = {
        "recovery_accounting_gaps": [
            ("goals", "goals", "goal_id"),
            ("publication_usage", "publication_usage", "principal_id"),
            ("request_allocations", "request_allocations", "allocation_id"),
        ],
        "recovery_action_change_gaps": [
            ("approvals", "approvals", "approval_id"),
            ("broker_actions", "broker_actions", "action_id"),
            ("configuration_claims", "configuration_claims", "claim_id"),
            ("disclosure_decisions", "disclosure_decisions", "disclosure_id"),
            ("disclosure_sends", "disclosure_sends", "action_id"),
            ("work_attempts", "work_attempts", "action_id"),
        ],
        "recovery_child_gaps": [
            ("goal_work", "goal_work", "action_id"),
            ("work_attempts", "work_attempts", "action_id"),
            ("work_tasks", "work_tasks", "task_id"),
        ],
    }
    source = RestoreDrillDatabase.start()
    assert isinstance(source, RestoreDrillDatabase)
    try:
        settings, _ = source.provision(
            "gap_rules", owner=uuid4().int, agent=uuid4().int, network=uuid4().int
        )
        operator = source.operator_settings().model_copy(update={"name": settings.database.name})
        pool = create_pool(operator, 1, control=False)
        with pool.begin() as connection:
            connection.execute(text("SET LOCAL session_replication_role='replica'"))
            keys = connection.execute(
                text(
                    "SELECT c.relname::text,a.attname::text FROM pg_class c JOIN pg_attribute a "
                    "ON a.attrelid=c.oid WHERE c.relnamespace='control'::regnamespace "
                    "AND a.attnum>0 AND a.attnotnull AND NOT a.atthasdef AND NOT a.attisdropped"
                )
            ).all()
            # The rules read only the key of a source row, so the other columns stay empty.
            rows = {(table, key) for rules in owned.values() for _, table, key in rules}
            rows.add(("worker_checkpoints", "checkpoint_id"))
            subjects = {table: uuid4() for table, _ in rows}
            for table, key in rows:
                for name, column in keys:
                    if name == table and column != key:
                        connection.execute(
                            text(f'ALTER TABLE control.{table} ALTER "{column}" DROP NOT NULL')
                        )
                connection.execute(
                    text(f"INSERT INTO control.{table}({key}) VALUES(:id)"),  # noqa: S608
                    {"id": subjects[table]},
                )
            for table, rules in owned.items():
                change = "change_id" if "action" in table else "first_change_id"
                for family, owner, _ in rules:
                    for subject in (subjects[owner], uuid4()):
                        connection.execute(
                            text(
                                f"INSERT INTO control.{table}(family,subject,{change}) "  # noqa: S608
                                "VALUES(:family,:subject,:change)"
                            ),
                            {"family": family, "subject": subject, "change": uuid4()},
                        )
            for subject in (subjects["worker_checkpoints"], uuid4()):
                connection.execute(
                    text("INSERT INTO control.recovery_checkpoint_bound_gaps VALUES(:id)"),
                    {"id": subject},
                )
            signed = closable_gaps(connection)
            assert signed is not None and signed.count == 13
            assert closable_gaps(connection) == signed
            # Another set with the same size is refused before a change.
            with pytest.raises(ServiceFault, match="epoch_gap_mismatch"):
                close_gaps(connection, signed.model_copy(update={"sha256": "0" * 64}))
            assert closable_gaps(connection) == signed
            close_gaps(connection, signed)
            assert closable_gaps(connection) is None
            left = [
                connection.execute(text(f"SELECT count(*) FROM control.{table}")).scalar_one()  # noqa: S608
                for table in (*owned, "recovery_checkpoint_bound_gaps")
            ]
            assert left == [3, 6, 3, 1]
        pool.dispose()
    finally:
        source.close()


def _checkpoint(journal: RecoveryJournalFixture) -> JournalCheckpoint:
    return JournalCheckpoint.model_validate(
        journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    )


def _as_operator(operator: DatabaseSettings, name: str, *statements: str) -> list[Any]:
    """Run fixed test SQL as the cluster operator, past the immutable gap triggers."""
    pool = create_pool(operator.model_copy(update={"name": name}), 1, control=False)
    try:
        with pool.begin() as connection:
            connection.execute(text("SET LOCAL session_replication_role='replica'"))
            return [connection.execute(text(statement)) for statement in statements]
    finally:
        pool.dispose()


def _gap_count(operator: DatabaseSettings, name: str) -> dict[str, int]:
    pool = create_pool(operator.model_copy(update={"name": name}), 1, control=False)
    try:
        with pool.connect() as connection:
            return {
                source: connection.execute(
                    text(f"SELECT count(*) FROM control.{source}")  # noqa: S608 -- fixed.
                ).scalar_one()
                for source in (
                    "recovery_accounting_gaps",
                    "recovery_session_gaps",
                    "recovery_action_change_health WHERE gap_overflow",
                    "retention_health WHERE capture_gap",
                )
            }
    finally:
        pool.dispose()


class _Commands:
    """Run the operator commands on real files; only the socket read is replaced.

    The reader's signed evidence comes from its own container, because custody
    accepts only the registered Unix user.
    """

    def __init__(
        self,
        journal: RecoveryJournalFixture,
        operator: DatabaseSettings,
        exporter: DatabaseSettings,
        directory: Path,
        database: str,
    ) -> None:
        self.journal, self.directory, self.database = journal, directory, database
        self.files = Path(tempfile.mkdtemp(dir=directory.parent))
        for name, value in (("operator", operator), ("exporter", exporter)):
            content = value.model_dump(mode="json", exclude_none=True)
            write_private(
                self.files / f"{name}.toml",
                "".join(f"{key} = {json.dumps(item)}\n" for key, item in content.items()),
            )

    def output(self, operation: str, name: str) -> Any:
        return json.loads((self.files / operation / name).read_text())

    def __call__(
        self,
        operation: str,
        baseline: FencedBaseline | None = None,
        profile: ClientProfile | None = None,
    ) -> dict[str, Any]:
        files = self.files
        arguments = ["epoch", operation, "--operator", str(files / "operator.toml")]
        if operation != "release":
            reader = files / f"reader-{uuid4()}.json"
            value = read_client_profile(self.journal, "reader")
            write_private(reader, value.model_dump_json())
            arguments += ["--reader", str(reader)]
        if operation == "capture":
            arguments += ["--exporter", str(files / "exporter.toml")]
            arguments += ["--directory", str(self.directory)]
        if baseline is not None:
            arguments += ["--database", self.database, "--baseline", str(baseline.path)]
        if operation == "propose":
            registry = files / "registry.json"
            write_private(registry, json.dumps(self.journal.read_registry()))
            arguments += ["--registry", str(registry)]
        if profile is not None:
            write_private(files / "producer.json", profile.model_dump_json())
            arguments += ["--profile", str(files / "producer.json")]
        if operation in {"propose", "activate"}:
            arguments += ["--output", str(files / operation)]
        printed = io.StringIO()
        with (
            pytest.MonkeyPatch.context() as patch,
            contextlib.redirect_stdout(printed),
        ):
            patch.setattr(sys, "argv", ["mycelial", *arguments])
            patch.setattr(epoch_cli, "_evidence", lambda path: read_verified_evidence(self.journal))
            assert main() == 0
        result = json.loads(printed.getvalue())
        assert isinstance(result, dict)
        return result


def _close_gaps_in_a_second_stop(
    journal: RecoveryJournalFixture,
    source: DatabaseSettings,
    operator: DatabaseSettings,
    exporter: DatabaseSettings,
    directory: Path,
    instance: str,
) -> None:
    """Close only the gaps that the baseline of epoch 2 replaces."""
    name = source.name
    _as_operator(
        operator,
        name,
        # One subject has a source row. The other two have none and stay denied.
        "INSERT INTO control.recovery_accounting_gaps VALUES "  # noqa: S608 -- fixed test SQL.
        f"('storage_usage','{instance}','{uuid4()}'),('goals','{uuid4()}','{uuid4()}')",
        f"INSERT INTO control.recovery_session_gaps VALUES('worker_jobs','{uuid4()}','{uuid4()}')",  # noqa: S608
        "UPDATE control.recovery_action_change_health SET gap_overflow=true",
        "UPDATE control.retention_health SET capture_gap=true",
    )
    run = _Commands(journal, operator, exporter, directory, name)
    captured = read_fenced_baseline(Path(run("capture")["baseline"]))
    evidence = read_verified_evidence(journal)
    # A source that ran after its baseline is refused, although no record shows it.
    assert run("release", captured)["released"] is True
    before_change = "UPDATE control.storage_usage SET control_bytes=control_bytes{}1"
    _as_operator(operator, name, before_change.format("+"))
    _fence(operator, name, allowed=False)
    with pytest.raises(ServiceFault, match="epoch_source_changed"):
        settle_open_intents(operator, name, captured, evidence)
    _fence(operator, name, allowed=True)
    _as_operator(operator, name, before_change.format("-"))
    _fence(operator, name, allowed=False)

    proposed = run("propose", captured)
    assert (proposed["closedGaps"], proposed["abortedIntents"]) == (3, 0)
    assert proposed["unresolvedIntents"] == 0
    install_captured_baseline(journal, captured, register=False)
    journal.replace_registry(run.output("propose", "registry.json"))
    before = read_client_profile(journal, "producer")
    link_client_profiles(journal, captured)
    opened = read_verified_evidence(journal)
    assert opened.checkpoint.epoch == 3
    linked_reader = read_client_profile(journal, "reader").model_dump(mode="json")
    assert run.output("propose", "reader.json") == linked_reader
    assert run("activate", captured, before)["epoch"] == 3
    after = read_client_profile(journal, "producer")
    assert run.output("activate", "profile-1.json") == after.model_dump(mode="json")
    assert _gap_count(operator, name) == {
        "recovery_accounting_gaps": 1,
        "recovery_session_gaps": 1,
        "recovery_action_change_health WHERE gap_overflow": 0,
        "retention_health WHERE capture_gap": 0,
    }
    # A lost release repeats only the release; the signed set is already gone.
    _fence(operator, name, allowed=False)
    (change,) = activate_source(operator, name, captured, opened, [before])
    assert change.after == after
    assert not _refuses_the_runtime(source)


def _fence(operator: DatabaseSettings, name: str, *, allowed: bool) -> None:
    pool = create_pool(operator, 1, control=False)
    try:
        with pool.connect().execution_options(isolation_level="AUTOCOMMIT") as admin:
            quoted = admin.dialect.identifier_preparer.quote(name)
            admin.execute(text(f"ALTER DATABASE {quoted} ALLOW_CONNECTIONS {allowed}"))
    finally:
        pool.dispose()


def test_a_planned_stop_moves_the_source_to_the_next_epoch(tmp_path: Path) -> None:
    """Settle a rolled-back intent, change the pins and acquire again in epoch 2."""
    journal = RecoveryJournalFixture.start()
    source = None
    try:
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, _ = source.provision(
            "epoch_rollover",
            owner=uuid4().int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        name = settings.database.name
        password = source.directory / "baseline-exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = settings.database.model_copy(
            update={"role": "baseline_exporter", "password_file": str(password)}
        )
        operator = source.operator_settings()
        provision_backup_exporter(operator.model_copy(update={"name": name}), exporter)
        with source_profile(journal, settings) as volume:
            stopped = acquire_as_producer(journal, volume, interrupt_after_intent=True)
            assert stopped.get("interruptedAfterIntent") is True, stopped
            first = acquire_as_producer(journal, volume)
            assert first.get("acquired") is True, first
            checkpoint = _checkpoint(journal)
            assert checkpoint.unresolvedCount == 1

            directory = tmp_path / "baseline"
            directory.mkdir(mode=0o700)
            captured = capture_fenced_baseline(
                operator=operator,
                exporter=exporter,
                authority=AuthorityRef(kind="agent", id=settings.instance_id),
                checkpoint=checkpoint,
                directory=directory,
                enrollment_id=uuid4(),
            )
            journal.stop_custodian()
            install_captured_baseline(journal, captured)
            grant_reader_scopes(journal)
            journal.start_custodian()
            evidence = read_verified_evidence(journal)
            (orphan,) = [
                signed.recordHash
                for signed in evidence.records
                if signed.record.phase == "intent"
                and signed.record.transactionId
                not in {
                    item.record.transactionId
                    for item in evidence.records
                    if item.record.phase == "commit"
                }
            ]
            settlement = settle_open_intents(operator, name, captured, evidence)
            assert (settlement.aborted, settlement.carried) == ((orphan,), ())
            assert _refuses_the_runtime(settings.database)
            before = read_client_profile(journal, "producer")
            # The pins cannot move before the custodian has opened the epoch.
            with pytest.raises(ServiceFault, match="epoch_not_open"):
                activate_source(operator, name, captured, evidence, [before])

            registry = OperatorRegistry.model_validate(journal.read_registry())
            journal.replace_registry(
                propose_rollover(registry, captured, settlement).model_dump(mode="json")
            )
            link_client_profiles(journal, captured)
            opened = read_verified_evidence(journal)
            assert opened.checkpoint.epoch == 2 and opened.checkpoint.unresolvedCount == 0

            # A profile that is not enrolled changes nothing and keeps the fence.
            other = before.model_copy(update={"serviceId": str(uuid4())})
            with pytest.raises(ServiceFault, match="epoch_profile_missing"):
                activate_source(operator, name, captured, opened, [other])
            assert _refuses_the_runtime(settings.database)
            (change,) = activate_source(operator, name, captured, opened, [before])
            assert change.after == read_client_profile(journal, "producer")
            with pytest.raises(ServiceFault, match="epoch_source_not_fenced"):
                release_source_fence(operator, name, captured)

            pool = create_pool(settings.database, 1, control=False)
            with pool.connect() as connection:
                pinned = connection.execute(
                    text("SELECT epoch FROM control.recovery_capture_enrollment")
                ).scalar_one()
            pool.dispose()
            assert pinned == 2
            deadline = time.monotonic() + 40
            while True:
                second = acquire_as_producer(journal, volume)
                if second.get("acquired") is True or time.monotonic() > deadline:
                    break
                time.sleep(2)
            assert second.get("fenced") is True, second
            assert second["generation"] == first["generation"] + 1
            _close_gaps_in_a_second_stop(
                journal, settings.database, operator, exporter, directory, settings.instance_id
            )
        final = read_verified_evidence(journal)
        assert [(item.record.phase, item.record.epoch) for item in final.records[-6:]] == [
            ("epoch_seal", 1),
            ("epoch_open", 2),
            ("intent", 2),
            ("commit", 2),
            ("epoch_seal", 2),
            ("epoch_open", 3),
        ]
        assert final.checkpoint.unresolvedCount == 0
    finally:
        if source is not None:
            source.close()
        journal.close()
