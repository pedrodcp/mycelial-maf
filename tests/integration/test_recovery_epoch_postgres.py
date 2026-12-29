"""Move a real source to the next epoch in a planned stop, with no database backup."""

from __future__ import annotations

import os
import platform
import secrets
import time
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.recovery_baseline import capture_fenced_baseline
from mycelial.services.recovery_epoch_operator import (
    activate_source,
    propose_rollover,
    release_source_fence,
    settle_open_intents,
)
from mycelial.services.recovery_journal import (
    AuthorityRef,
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


def _checkpoint(journal: RecoveryJournalFixture) -> JournalCheckpoint:
    return JournalCheckpoint.model_validate(
        journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    )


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
        final = read_verified_evidence(journal)
        assert [(item.record.phase, item.record.epoch) for item in final.records[-4:]] == [
            ("epoch_seal", 1),
            ("epoch_open", 2),
            ("intent", 2),
            ("commit", 2),
        ]
        assert final.checkpoint.unresolvedCount == 0
    finally:
        if source is not None:
            source.close()
        journal.close()
