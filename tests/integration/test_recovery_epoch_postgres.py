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
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError

from mycelial.cli import main
from mycelial.services import epoch_cli, recovery_coverage
from mycelial.services.authority import _DenialHold
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.recovery_authority import MOVE_HOLDS
from mycelial.services.recovery_baseline import (
    FencedBaseline,
    capture_fenced_baseline,
    read_fenced_baseline,
)
from mycelial.services.recovery_coverage import covered_scopes, lost_scopes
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
from tools.recovery_capture_fixture import (
    acquire_as_producer,
    run_captured_source_sdk,
    source_profile,
)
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
            _check_the_lost_jobs(connection, keys)
            _check_the_receipts(connection, keys)
            _check_the_scope_of_each_gap(connection, keys)
            _check_the_blocked_authority(connection)
            _check_each_moved_hold(connection)
        pool.dispose()
    finally:
        source.close()


def _check_each_moved_hold(connection: Connection) -> None:
    """Compare the SQL that moves a hold into its row with the rule in Python."""
    states = ("unknown", "requested", "approved", "suspended", "removed")
    cases = {
        uuid4(): (row, hold)
        for row in ((3, state, conflict) for state in states for conflict in (-1, 2, 3))
        for hold in (
            (revision, state, conflict)
            for revision in (2, 3, 4)
            for state in states
            for conflict in (-1, revision)
        )
    }
    insert = text(
        "INSERT INTO control.membership_observations(agent_id,revision,state,blocked,"
        "reason_code,logical_bytes,active,conflict_revision,recovery_hold,"
        "recovery_hold_revision,recovery_hold_state,recovery_hold_conflict,"
        "recovery_hold_expires_at) VALUES(:agent,:r,:s,true,'fixture',512,false,:c,true,"
        ":hr,:hs,:hc,'-infinity')"
    )
    for agent, (row, hold) in cases.items():
        values = dict(zip(("r", "s", "c", "hr", "hs", "hc"), (*row, *hold), strict=True))
        connection.execute(insert, {"agent": agent, **values})
    while connection.execute(text(MOVE_HOLDS)).rowcount:
        pass
    moved = connection.execute(
        text(
            "SELECT agent_id,revision,state,conflict_revision,blocked AND recovery_gap "
            "AND NOT recovery_hold FROM control.membership_observations WHERE agent_id=ANY(:ids)"
        ),
        {"ids": list(cases)},
    )
    assert {row[0]: tuple(row[1:]) for row in moved} == {
        agent: (joined.revision, joined.state, joined.conflict, True)
        for agent, (row, hold) in cases.items()
        for joined in [_DenialHold(*row).join(_DenialHold(*hold))]
    }
    connection.execute(
        text("DELETE FROM control.membership_observations WHERE agent_id=ANY(:ids)"),
        {"ids": list(cases)},
    )


def _check_the_blocked_authority(connection: Connection) -> None:
    """Close the gap of a denial, but keep the denial and each stronger hold."""
    assert closable_gaps(connection) is None
    connection.execute(text("UPDATE control.retention_health SET quota_metadata_gap=true"))
    covered, stronger = uuid4(), uuid4()
    for agent, revision in ((covered, 3), (stronger, 4)):
        connection.execute(
            text(
                "INSERT INTO control.membership_observations(agent_id,revision,state,blocked,"
                "reason_code,logical_bytes,active,conflict_revision,recovery_gap,recovery_hold,"
                "recovery_hold_revision,recovery_hold_state,recovery_hold_conflict) "
                "VALUES(:agent,3,'approved',true,'authority_unavailable',512,false,-1,true,true,"
                ":revision,'approved',-1)"
            ),
            {"agent": agent, "revision": revision},
        )
    for slot, state in (("policy", "revoked"), ("limits", "active")):
        activation = uuid4()
        connection.execute(
            text(
                "INSERT INTO control.definition_activations(activation_id,record) "
                "VALUES(:id,jsonb_build_object('state',CAST(:state AS text)))"
            ),
            {"id": activation, "state": state},
        )
        connection.execute(
            text(
                "INSERT INTO control.activation_slots(slot,revision,activation_id,recovery_gap,"
                "recovery_gap_change_id,recovery_gap_body_sha256) "
                "VALUES(:slot,2,:id,true,:change,:digest) ON CONFLICT(slot) DO UPDATE SET "
                "activation_id=EXCLUDED.activation_id,recovery_gap=true,"
                "recovery_gap_change_id=EXCLUDED.recovery_gap_change_id,"
                "recovery_gap_body_sha256=EXCLUDED.recovery_gap_body_sha256"
            ),
            {"slot": slot, "id": activation, "change": uuid4(), "digest": "a" * 64},
        )
    signed = closable_gaps(connection)
    assert signed is not None and signed.count == 3
    close_gaps(connection, signed)
    assert closable_gaps(connection) is None
    members = connection.execute(
        text(
            "SELECT agent_id,blocked,recovery_gap,recovery_hold "
            "FROM control.membership_observations WHERE agent_id=ANY(:ids)"
        ),
        {"ids": [covered, stronger]},
    ).all()
    assert {tuple(row) for row in members} == {
        (covered, True, False, False),
        (stronger, True, True, True),
    }
    slots = connection.execute(
        text(
            "SELECT slot,recovery_gap,recovery_gap_change_id IS NULL "
            "FROM control.activation_slots WHERE slot IN ('policy','limits')"
        )
    ).all()
    assert {tuple(row) for row in slots} == {("policy", False, True), ("limits", True, False)}


def _check_the_lost_jobs(connection: Connection, keys: Sequence[Any]) -> None:
    """Close only the gap of a lost job with a signed start, or of a lost decision slot."""
    for table in ("worker_jobs", "decision_jobs", "recovery_worker_launches"):
        for name, column in keys:
            if name == table and column not in {"job_id", "task_id"}:
                connection.execute(
                    text(f'ALTER TABLE control.{table} ALTER "{column}" DROP NOT NULL')
                )
    for name, column in keys:
        if name == "recovery_session_changes" and column not in {"change_id", "ordinal"}:
            connection.execute(text(f'ALTER TABLE control.{name} ALTER "{column}" DROP NOT NULL'))
    # (family, state, channel or slot, signed start, closes)
    cases = [
        ("worker_jobs", "lost", False, "launch", True),
        ("worker_jobs", "lost", False, "job_continued", True),
        ("worker_jobs", "lost", False, "job_interrupted", False),
        ("worker_jobs", "lost", False, None, False),
        ("worker_jobs", "lost", True, "launch", False),
        ("worker_jobs", "running", False, "launch", False),
        ("decision_jobs", "lost", True, None, True),
        ("decision_jobs", "lost", False, None, False),
        ("decision_jobs", "running", True, None, False),
    ]
    kept = set()
    for family, state, flag, start, closes in cases:
        job = uuid4()
        values = {"id": job, "state": state, "flag": flag, "family": family}
        records = (
            "jsonb_build_object('state',CAST(:state AS text)),"
            "jsonb_build_object('state','revoked'),:flag"
        )
        columns = "job_id,task_id" if family == "worker_jobs" else "job_id"
        flagged = "session_active" if family == "worker_jobs" else "occupied"
        connection.execute(
            text(
                f"INSERT INTO control.{family}({columns},job,session,{flagged}) "  # noqa: S608
                f"VALUES(:id{',:id' if family == 'worker_jobs' else ''},{records})"
            ),
            values,
        )
        if start is not None and start != "launch":
            connection.execute(
                text(
                    "INSERT INTO control.recovery_session_changes"
                    "(change_id,family,subject,terminal_receipt,capsule) VALUES(:id,:family,:id,"
                    "'{}',jsonb_build_object('plan',jsonb_build_object("
                    "'operation',CAST(:start AS text))))"
                ),
                values | {"start": start},
            )
        elif start is not None:
            connection.execute(
                text(
                    "INSERT INTO control.recovery_worker_launches(task_id,job_id) VALUES(:id,:id)"
                ),
                values,
            )
        connection.execute(
            text("INSERT INTO control.recovery_session_gaps VALUES(:family,:id,gen_random_uuid())"),
            values,
        )
        if not closes:
            kept.add(job)
    signed = closable_gaps(connection)
    assert signed is not None and signed.count == 3
    close_gaps(connection, signed)
    left = connection.execute(text("SELECT subject FROM control.recovery_session_gaps")).scalars()
    assert set(left) == kept


def _check_the_receipts(connection: Connection, keys: Sequence[Any]) -> None:
    """Close the gap of a stop receipt, and of an expiry whose signed record exists."""
    for table, key in (("inbox", "receipt_id"), ("recovery_delivery_changes", "change_id")):
        for name, column in keys:
            if name == table and column not in {key, "ordinal"}:
                connection.execute(
                    text(f'ALTER TABLE control.{table} ALTER "{column}" DROP NOT NULL')
                )
    # (family, channel, state, disposition, signed record of the missed change, closes)
    cases = [
        ("inbox", "message", "processed", None, False, True),
        ("inbox", "event", "processed", "expired_content", True, True),
        ("inbox", "event", "processed", "expired_content", False, False),
        ("inbox", "event", "pending", None, True, False),
        ("outbox", "message", "processed", None, False, False),
    ]
    kept = set()
    for family, channel, state, disposition, relayed, closes in cases:
        row = uuid4()
        values = {
            "id": row,
            "family": family,
            "channel": channel,
            "state": state,
            "disposition": disposition,
        }
        connection.execute(
            text(
                "INSERT INTO control.inbox(receipt_id,channel,state,disposition) "
                "VALUES(:id,:channel,:state,:disposition)"
            ),
            values,
        )
        if relayed:
            connection.execute(
                text(
                    "INSERT INTO control.recovery_delivery_changes"
                    "(change_id,family,row_id,terminal_receipt) VALUES(:id,'inbox',:id,'{}')"
                ),
                values,
            )
        connection.execute(
            text("INSERT INTO control.recovery_delivery_gaps VALUES(:family,:id,:id,:id)"), values
        )
        if not closes:
            kept.add(row)
    signed = closable_gaps(connection)
    assert signed is not None and signed.count == 2
    close_gaps(connection, signed)
    left = connection.execute(text("SELECT row_id FROM control.recovery_delivery_gaps")).scalars()
    assert set(left) == kept


def _check_the_scope_of_each_gap(connection: Connection, keys: Sequence[Any]) -> None:
    """Enroll every producer, then open one gap at a time."""
    assert covered_scopes(connection) == []
    tables = sorted({table for names in recovery_coverage._ENROLLMENTS.values() for table in names})
    for table in tables:
        # Only the presence of the row matters here; activation checks its pin.
        for name, column in keys:
            if name == table and column not in {"singleton", "record_kind"}:
                connection.execute(
                    text(f'ALTER TABLE control.{table} ALTER "{column}" DROP NOT NULL')
                )
        key = "record_kind" if table == "recovery_retention_enrollment" else "singleton"
        value = "'inbox'" if key == "record_kind" else "true"
        connection.execute(text(f"INSERT INTO control.{table}({key}) VALUES({value})"))  # noqa: S608
    gaps = {
        "recovery_accounting_gaps": {"accounting"},
        "recovery_action_change_gaps": {"action"},
        "recovery_child_gaps": {"accounting", "action", "child", "session"},
        "recovery_session_gaps": {"accounting", "child", "session"},
        "recovery_delivery_gaps": {"accounting", "delivery"},
    }
    marks = {
        "retention_health SET quota_metadata_gap": {"accounting"},
        "recovery_action_change_health SET gap_overflow": {"action"},
        "retention_health SET capture_gap": {"deletion"},
        "recovery_retention_enrollment SET capture_gap": {"deletion"},
        "recovery_consent_health SET capture_gap": {"deletion"},
        "recovery_file_staging_health SET capture_gap": {"deletion"},
        "recovery_file_floor_health SET capture_gap": {"deletion"},
    }
    complete = set(recovery_coverage._ENROLLMENTS)
    assert len(complete) == 8
    for table in (*gaps, "recovery_checkpoint_bound_gaps"):
        connection.execute(text(f"DELETE FROM control.{table}"))  # noqa: S608
    assert set(covered_scopes(connection)) == complete and not lost_scopes(connection)
    values = {
        "recovery_accounting_gaps": "'goals',:id,:id",
        "recovery_action_change_gaps": ":id,'approvals',:id",
        "recovery_child_gaps": "'work_tasks',:id,:id",
        "recovery_session_gaps": "'worker_jobs',:id,:id",
        "recovery_delivery_gaps": "'inbox',:id,:id,:id",
    }
    opened = [
        (f"INSERT INTO control.{table} VALUES({values[table]})", scopes)  # noqa: S608
        for table, scopes in gaps.items()
    ] + [(f"UPDATE control.{mark}=true", scopes) for mark, scopes in marks.items()]
    opened.append(("INSERT INTO control.recovery_checkpoint_bound_gaps VALUES(:id)", {"deletion"}))
    named = {"operation_id", "record_kind", "record_id"}
    for table, column in keys:
        if table in {"recovery_retention_floor_operations", "recovery_retention_records"} and (
            column not in named
        ):
            connection.execute(text(f'ALTER TABLE control.{table} ALTER "{column}" DROP NOT NULL'))
    floor = (
        "INSERT INTO control.recovery_retention_floor_operations(operation_id,before_revision,"
        "after_revision,applied_revision,applied_periods,mutation_xid,local_gap) "
        "VALUES(:id,1,2,2,'{}','1',true)"
    )
    removal = (
        "INSERT INTO control.recovery_retention_records(record_kind,record_id,removal_gap) "
        "VALUES('inbox',:id,true)"
    )
    opened.extend((statement, {"deletion"}) for statement in (floor, removal))
    for statement, scopes in opened:
        trial = connection.begin_nested()
        connection.execute(text(statement), {"id": uuid4()} if ":id" in statement else {})
        assert lost_scopes(connection) == scopes, statement
        assert set(covered_scopes(connection)) == complete - scopes, statement
        trial.rollback()
    # The baseline holds a shorter retention period, but not a removal that has no record.
    for statement, closes in ((floor, True), (removal, False)):
        trial = connection.begin_nested()
        connection.execute(text(statement), {"id": uuid4()})
        close_gaps(connection, closable_gaps(connection))
        assert ("deletion" in covered_scopes(connection)) is closes, statement
        trial.rollback()
    # An unknown schema covers nothing, and a missing producer covers no scope of its own.
    trial = connection.begin_nested()
    connection.execute(text("UPDATE control.alembic_version SET version_num='9999_unknown'"))
    assert covered_scopes(connection) == [] and lost_scopes(connection) == complete
    trial.rollback()
    connection.execute(text("DELETE FROM control.recovery_revocation_enrollment"))
    assert set(covered_scopes(connection)) == complete - {"revocation"}


_REPORT = """
import json
from pathlib import Path
from mycelial.services.database import DatabasePools
from mycelial.services.recovery_coverage import CoverageReporter
from mycelial.services.settings import ServiceFault,ServiceSettings
from mycelial.services.store import ControlStore
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
settings=settings.model_copy(update={'recovery_journal_profile':'/producer/profile.json'})
pools=DatabasePools(settings.database,settings.kind)
try:
    reporter=CoverageReporter(ControlStore(pools,settings))
    reporter.report_due()
    reporter.report_due()
    print(json.dumps({'reported':sorted(reporter._reported)}))
except ServiceFault as error:
    print(json.dumps({'refused':error.code,'reported':sorted(reporter._reported)}))
finally:
    pools.close()
"""


def _lose_the_delivery_scope(
    journal: RecoveryJournalFixture, volume: str, operator: DatabaseSettings, name: str
) -> None:
    """Report a real gap with the runtime's own role and signed producer profile."""
    checkpoint = _checkpoint(journal)
    assert checkpoint.coverageScopes == ["delivery", "fencing"]
    # The gaps that stayed open belong to scopes that this epoch never covered.
    left = {"reported": ["accounting", "child", "session"]}
    assert run_captured_source_sdk(journal, volume, _REPORT) == left
    assert _checkpoint(journal).headSequence == checkpoint.headSequence
    _as_operator(
        operator,
        name,
        "INSERT INTO control.recovery_delivery_gaps VALUES "  # noqa: S608 -- fixed test SQL.
        f"('inbox','{uuid4()}','{uuid4()}','{uuid4()}')",
    )
    reported = {"reported": ["accounting", "child", "delivery", "session"]}
    # Without custody the report fails and stays due; the claim cannot end silently.
    journal.stop_custodian()
    waiting = run_captured_source_sdk(journal, volume, _REPORT)
    assert waiting == {"refused": "journal_unavailable", "reported": []}
    journal.start_custodian()
    assert _checkpoint(journal).headSequence == checkpoint.headSequence
    # A new process repeats its report without a second record.
    for _ in range(2):
        assert run_captured_source_sdk(journal, volume, _REPORT) == reported
        after = _checkpoint(journal)
        assert (after.coverageScopes, after.stateRoot) == (["fencing"], checkpoint.stateRoot)
        assert after.headSequence == checkpoint.headSequence + 1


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
        *options: str,
    ) -> dict[str, Any]:
        files = self.files
        arguments = ["epoch", operation, "--operator", str(files / "operator.toml"), *options]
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
            contextlib.redirect_stderr(printed),
        ):
            patch.setattr(sys, "argv", ["mycelial", *arguments])
            patch.setattr(epoch_cli, "_evidence", lambda path: read_verified_evidence(self.journal))
            assert main() == 0, printed.getvalue()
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
        # A second producer enrollment with the same pin gives a second covered scope.
        "INSERT INTO control.recovery_delivery_enrollment "
        "SELECT true,profile_sha256,'fixture',0 FROM control.recovery_capture_enrollment",
    )
    # The time of a sign-in proof ends between the baseline and the next steps.
    proof = uuid4().hex
    _as_operator(
        operator,
        name,
        "INSERT INTO control.proof_replay SELECT instance_id,repeat('t',43),"  # noqa: S608
        f"'{proof}',now()-interval '100 seconds',now(),now()+interval '20 seconds',200 "
        "FROM control.instance",
    )
    run = _Commands(journal, operator, exporter, directory, name)
    captured = read_fenced_baseline(Path(run("capture")["baseline"]))
    [short] = [
        row
        for family, row in captured.iter_records()
        if family == "proof_replay" and row["proof_id"] == proof
    ]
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

    end = datetime.fromisoformat(short["retain_until"])
    time.sleep(max(0.0, (end - datetime.now(UTC)).total_seconds()) + 1)
    proposed = run("propose", captured)
    assert (proposed["closedGaps"], proposed["abortedIntents"]) == (3, 0)
    assert proposed["unresolvedIntents"] == 0
    assert proposed["coveredScopes"] == ["delivery", "fencing"]
    install_captured_baseline(journal, captured, register=False)
    journal.replace_registry(run.output("propose", "registry.json"))
    before = read_client_profile(journal, "producer")
    link_client_profiles(journal, captured)
    opened = read_verified_evidence(journal)
    assert opened.checkpoint.epoch == 3
    assert opened.checkpoint.stateRoot == captured.manifest.stateRoot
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


def _recapture_after_a_missed_activation(
    journal: RecoveryJournalFixture,
    source: DatabaseSettings,
    operator: DatabaseSettings,
    exporter: DatabaseSettings,
    directory: Path,
) -> None:
    """Refuse an old proposal after a release, then recover a source that missed an epoch."""
    name = source.name
    run = _Commands(journal, operator, exporter, directory, name)
    old = read_fenced_baseline(Path(run("capture")["baseline"]))
    run("propose", old)
    assert run("release", old)["released"] is True
    install_captured_baseline(journal, old, register=False)
    before = read_client_profile(journal, "producer")
    present = journal.read_registry()
    journal.replace_registry(run.output("propose", "registry.json"))
    # The checkpoint of the release ended this proposal.
    refused = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    assert refused == {"error": "journal_unavailable"}
    journal.replace_registry(present)
    assert _checkpoint(journal).epoch == before.epoch

    # Another operator opens the database by hand between the proposal and the activation.
    _fence(operator, name, allowed=False)
    repeated = _Commands(journal, operator, exporter, directory, name)
    repeated("propose", old)
    _fence(operator, name, allowed=True)
    _as_operator(operator, name, "UPDATE control.storage_usage SET control_bytes=control_bytes+1")
    _fence(operator, name, allowed=False)
    journal.replace_registry(repeated.output("propose", "registry.json"))
    link_client_profiles(journal, old)
    opened = read_verified_evidence(journal)
    assert opened.checkpoint.epoch == before.epoch + 1
    with pytest.raises(ServiceFault, match="epoch_source_changed"):
        activate_source(operator, name, old, opened, [before])
    with pytest.raises(ServiceFault, match="epoch_already_open"):
        release_source_fence(operator, name, old, opened.checkpoint)
    assert _refuses_the_runtime(source)
    # Only a new baseline of the present source ends this state.
    assert run("release", old, None, "--recapture")["released"] is True
    again = _Commands(journal, operator, exporter, directory, name)
    captured = read_fenced_baseline(Path(again("capture")["baseline"]))
    # The new baseline names the epoch of custody, but the source still has old profiles.
    with pytest.raises(ServiceFault, match="epoch_already_open"):
        release_source_fence(operator, name, captured, _checkpoint(journal))
    assert _refuses_the_runtime(source)
    again("propose", captured)
    install_captured_baseline(journal, captured, register=False)
    journal.replace_registry(again.output("propose", "registry.json"))
    link_client_profiles(journal, captured)
    assert again("activate", captured, before)["epoch"] == before.epoch + 2
    after = read_client_profile(journal, "producer")
    assert again.output("activate", "profile-1.json") == after.model_dump(mode="json")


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
            assert settlement.covered == ("fencing",)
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
                release_source_fence(operator, name, captured, opened.checkpoint, recapture=True)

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
            # Between a release and the next fence, only the test may change the source.
            with source.disk_faults():
                _close_gaps_in_a_second_stop(
                    journal, settings.database, operator, exporter, directory, settings.instance_id
                )
            _lose_the_delivery_scope(journal, volume, operator, name)
            final = read_verified_evidence(journal)
            assert [(item.record.phase, item.record.epoch) for item in final.records[-7:]] == [
                ("epoch_seal", 1),
                ("epoch_open", 2),
                ("intent", 2),
                ("commit", 2),
                ("epoch_seal", 2),
                ("epoch_open", 3),
                ("coverage_lost", 3),
            ]
            assert final.checkpoint.coverageScopes == ["fencing"]
            assert final.checkpoint.unresolvedCount == 0
            with source.disk_faults():
                _recapture_after_a_missed_activation(
                    journal, settings.database, operator, exporter, directory
                )
            # This source has only the profile of its lease, so remove the other test rows.
            _as_operator(
                operator,
                name,
                "DELETE FROM control.recovery_delivery_enrollment",
                "DELETE FROM control.recovery_delivery_gaps",
                "DELETE FROM control.recovery_accounting_gaps",
                "DELETE FROM control.recovery_session_gaps",
            )
            deadline = time.monotonic() + 40
            while (third := acquire_as_producer(journal, volume)).get("fenced") is not True:
                assert time.monotonic() < deadline, third
                time.sleep(2)
            assert _checkpoint(journal).epoch == 5
            assert journal.journal_epochs() == ([5], [1, 2, 3, 4])
            # A restart verifies the archive, and a reader still gets the complete history.
            journal.restart_custodian()
            complete = read_verified_evidence(journal)
            assert complete.records[: len(final.records)] == final.records
            assert {item.record.epoch for item in complete.records} == {1, 2, 3, 4, 5}
    finally:
        if source is not None:
            source.close()
        journal.close()
