"""Lose a source in its second epoch, and rebuild read-only state from linked custody."""

from __future__ import annotations

import json
import os
import platform
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import DatabasePools
from mycelial.services.recovery_baseline import FencedBaseline, capture_fenced_baseline
from mycelial.services.recovery_epoch_operator import (
    activate_source,
    propose_rollover,
    settle_open_intents,
)
from mycelial.services.recovery_journal import (
    AuthorityRef,
    ClientProfile,
    EpochSealData,
    JournalCheckpoint,
    OperatorRegistry,
    PolicyActivationChangedCapsule,
)
from mycelial.services.restore_projection import restore_projection_status
from mycelial.services.restore_quarantine import RestoreSettings
from mycelial.services.restore_successor import prepare_successor
from mycelial.services.settings import DatabaseSettings, ServiceFault, ServiceSettings
from tests.integration.test_recovery_consent_postgres import _harness as _consent_harness
from tests.integration.test_recovery_delivery_ingest_postgres import (
    EXPIRY_SECONDS,
    _changes,
    _delivery_harness,
    _gap,
    _inbox,
    _receive,
    _subscribed_source,
)
from tools.identity_fixture import write_private
from tools.recovery_baseline_fixture import (
    grant_reader_scopes,
    install_captured_baseline,
    link_client_profiles,
    read_client_profile,
    read_verified_evidence,
)
from tools.recovery_capture_fixture import acquire_as_producer, source_profile
from tools.recovery_journal_fixture import CUSTODIAN_UID, PRODUCER_UID, RecoveryJournalFixture
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import RestoreOverlayClient, overlay_client
from tools.restore_snapshot_fixture import (
    create_snapshot_archive,
    fail_projection_commit,
    restore_snapshot_target,
)
from tools.restore_successor_fixture import successor_database

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_BASELINE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real TLS PostgreSQL, an age archive and independent custody",
    ),
]

_READER_PIN = """
import json,sys
changes=json.load(sys.stdin)
with open('/reader/profile.json','r+',encoding='utf-8') as target:
    value=json.load(target)
    target.seek(0)
    target.truncate()
    json.dump({**value,**changes},target)
"""


def _checkpoint(journal: RecoveryJournalFixture) -> JournalCheckpoint:
    return JournalCheckpoint.model_validate(
        journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
    )


def _planned_stop(
    journal: RecoveryJournalFixture,
    operator: DatabaseSettings,
    exporter: DatabaseSettings,
    directory: Path,
) -> FencedBaseline:
    """Run the steps of a planned stop; another test covers each refusal in them."""
    directory.mkdir(mode=0o700)
    captured = capture_fenced_baseline(
        operator=operator,
        exporter=exporter,
        authority=AuthorityRef(kind="agent", id=journal.authority_id),
        checkpoint=_checkpoint(journal),
        directory=directory,
        enrollment_id=uuid4(),
    )
    journal.stop_custodian()
    install_captured_baseline(journal, captured)
    grant_reader_scopes(journal)
    journal.start_custodian()
    settlement = settle_open_intents(
        operator, exporter.name, captured, read_verified_evidence(journal)
    )
    before = [
        read_client_profile(journal, "producer"),
        *(ClientProfile.model_validate(value) for value in journal.operator_profiles),
    ]
    registry = OperatorRegistry.model_validate(journal.read_registry())
    journal.replace_registry(
        propose_rollover(registry, captured, settlement).model_dump(mode="json")
    )
    link_client_profiles(journal, captured)
    activate_source(operator, exporter.name, captured, read_verified_evidence(journal), before)
    return captured


def _acquire_later(journal: RecoveryJournalFixture, volume: str) -> dict[str, Any]:
    """Wait for the short lease of the earlier holder, then fence the next generation."""
    deadline = time.monotonic() + 40
    while True:
        result = acquire_as_producer(journal, volume)
        if result.get("acquired") is True or time.monotonic() > deadline:
            assert result.get("acquired") is True, result
            return result
        time.sleep(1)


def _pin_reader(journal: RecoveryJournalFixture, changes: dict[str, Any]) -> None:
    """Change only the reader's protected profile, as its operator."""
    journal._run(
        *("run", "--rm", "--interactive", "--pull", "never", "--network", "none"),
        *("--user", "0:0", "--read-only", "--cap-drop", "ALL", "--cap-add", "DAC_OVERRIDE"),
        *("--security-opt", "no-new-privileges", "--volume", f"{journal.volumes[4]}:/reader"),
        *("--entrypoint", "python", journal.image, "-I", "-c", _READER_PIN),
        content=json.dumps(changes),
    )


def _custody(journal: RecoveryJournalFixture, *command: str) -> None:
    journal._run(
        *("exec", "--user", f"{CUSTODIAN_UID}:{PRODUCER_UID}", journal.container), *command
    )


def _wrong_evidence_changes_nothing(
    journal: RecoveryJournalFixture,
    client: RestoreOverlayClient,
    restore: RestoreSettings,
    captured: FencedBaseline,
) -> None:
    """Offer old, foreign, future, missing and corrupt evidence of the linked epoch."""
    accepted = restore_projection_status(restore)
    profile = read_client_profile(journal, "reader").model_dump(mode="json")
    pins: list[dict[str, Any]] = [
        # The profile of the first epoch is old after the rollover.
        {"epoch": 1, "firstEpoch": None},
        {"epoch": 3},
        {"minimumHeadHash": "0" * 64},
        {"minimumHeadSequence": profile["minimumHeadSequence"] + 1000},
        {"authorityRef": {"kind": "agent", "id": str(uuid4())}},
    ]
    refusals = []
    for change in pins:
        _pin_reader(journal, change)
        refusals.append(client.snapshot().get("error"))
        _pin_reader(journal, profile)
    stored = f"/custodian/baselines/{captured.file_sha256}.baseline.jsonl"
    _custody(journal, "cp", "-p", stored, "/custodian/kept")
    corrupt = "f=open(__import__('sys').argv[1],'r+b');f.seek(200);f.write(b'x');f.close()"
    for damage in (("rm", stored), ("python", "-I", "-c", corrupt, stored)):
        _custody(journal, *damage)
        refusals.append(client.snapshot().get("error"))
        _custody(journal, "cp", "-p", "/custodian/kept", stored)
    # The target accepts only the exact profile of its first projection.
    changed = ["restore_journal_identity_mismatch"] * len(pins)
    assert refusals == [*changed, "restore_journal_unavailable", "restore_journal_unavailable"]
    _custody(journal, "rm", "/custodian/kept")
    assert restore_projection_status(restore) == accepted


def test_a_lost_source_is_rebuilt_from_its_second_epoch(tmp_path: Path) -> None:
    journal = RecoveryJournalFixture.start()
    source = target = None
    try:
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        settings, _ = source.provision(
            "epoch_loss",
            owner=uuid4().int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator, exporter = _exporter(source, settings)
        with source_profile(journal, settings) as volume:
            first = acquire_as_producer(journal, volume)
            assert first.get("acquired") is True, first
            # The archive is older than the rollover, so only custody knows epoch 2.
            archive = create_snapshot_archive(settings, exporter, tmp_path / "archive")
            captured = _planned_stop(journal, operator, exporter, tmp_path / "baseline")
            second = _acquire_later(journal, volume)
            assert second["generation"] == first["generation"] + 1

            target = RestoreDrillDatabase.start()
            assert isinstance(target, RestoreDrillDatabase)
            root = tmp_path / "target"
            restore = restore_snapshot_target(target, archive, root)
            with overlay_client(journal, restore, root) as client:
                before = client.snapshot()
                assert "error" not in before, before
                # The source still writes while a second projection reads custody.
                with ThreadPoolExecutor(1) as pool:
                    replay = pool.submit(client.snapshot)
                    third = _acquire_later(journal, volume)
                    during = replay.result(timeout=120)
                generation = during["projectedCoordinator"]["items"][0]["generation"]
                assert generation in {second["generation"], third["generation"]}
        committed_at = time.monotonic()
        source.destroy_database_volume()
        captured.path.unlink()
        lost_at = time.monotonic()
        # Custody restarts from its own files, with both epochs.
        journal.restart_custodian()
        # A new target imports the archive too, so the time covers the full read-only recovery.
        fresh = tmp_path / "fresh"
        restore = restore_snapshot_target(target, archive, fresh)
        with overlay_client(journal, restore, fresh) as client:
            projected = client.snapshot()
            recovered_at = time.monotonic()
            assert "error" not in projected, projected
            status = projected["projectionStatus"]
            assert status["baselineHash"] == captured.file_sha256
            (coordinator,) = projected["projectedCoordinator"]["items"]
            # The last acknowledged fence is present, so custody lost no record.
            assert coordinator["generation"] == third["generation"] == first["generation"] + 2
            assert projected["rawCoordinator"]["items"][0]["generation"] == first["generation"]
            assert status["ready"] is status["dispatchAllowed"] is status["egressAllowed"] is False
            with fail_projection_commit(restore):
                assert client.snapshot().get("error") == "restore_projection_unavailable"
            _wrong_evidence_changes_nothing(journal, client, restore, captured)
            again = client.snapshot()
            assert again["projectionStatus"]["projectionRoot"] == status["projectionRoot"]
            _fill_successor(target, restore, settings, fresh, again["projectionStatus"])
        checkpoint = _checkpoint(journal)
        assert (checkpoint.epoch, checkpoint.coverageScopes) == (2, ["fencing"])
        print(
            json.dumps(
                {
                    "controlRpoSeconds": round(lost_at - committed_at, 3),
                    "controlRecordsLost": 0,
                    "readOnlyRtoSeconds": round(recovered_at - lost_at, 3),
                }
            )
        )
        assert recovered_at - lost_at < 3600
    finally:
        for database in (target, source):
            if database is not None:
                database.close()
        journal.close()


def _fill_successor(
    target: RestoreDrillDatabase,
    restore: RestoreSettings,
    lost: ServiceSettings,
    directory: Path,
    accepted: dict[str, Any],
) -> None:
    """Build a new, closed database for the same agent from the accepted projection."""
    with successor_database(target.operator_settings(), directory, lost) as (settings, engine):
        stranger = settings.model_copy(update={"owner_id": str(uuid4())})
        with pytest.raises(ServiceFault, match="^restore_successor_mismatch$"):
            prepare_successor(restore, engine, stranger, closed_epoch=2)
        report = prepare_successor(restore, engine, settings, closed_epoch=2)
        assert report["projectionRoot"] == accepted["projectionRoot"]
        assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
        assert (report["heldRecords"], report["heldReasons"]) == (0, {})
        with engine.connect() as connection:
            state = connection.execute(text("SELECT * FROM control.restore_state")).mappings().one()
            assert (state["closed_epoch"], state["head_sha256"], state["head_sequence"]) == (
                2,
                accepted["acceptedHeadHash"],
                accepted["acceptedHeadSequence"],
            )
            assert not connection.execute(
                text("SELECT EXISTS(SELECT FROM control.restore_enablements)")
            ).scalar_one()
            assert not connection.execute(
                text("SELECT EXISTS(SELECT FROM control.principals WHERE enabled)")
            ).scalar_one()
        with pytest.raises(ServiceFault, match="^restore_successor_not_empty$"):
            prepare_successor(restore, engine, settings, closed_epoch=2)
        # The service has no right on the new database, so it cannot start.
        pools = DatabasePools(settings.database, "agent")
        try:
            with pytest.raises(SQLAlchemyError), pools.ordinary.begin() as connection:
                connection.execute(text("SELECT * FROM control.instance"))
        finally:
            pools.close()


def _exporter(source: Any, settings: ServiceSettings) -> tuple[DatabaseSettings, DatabaseSettings]:
    """Return the operator of the source and a new read-only exporter role."""
    operator = source.operator_settings()
    password = source.directory / "baseline-exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = settings.database.model_copy(
        update={"role": "baseline_exporter", "password_file": str(password)}
    )
    provision_backup_exporter(operator.model_copy(update={"name": exporter.name}), exporter)
    return operator, exporter


def _closed(journal: RecoveryJournalFixture) -> int:
    seal = [
        signed.record.data
        for signed in read_verified_evidence(journal).records
        if isinstance(signed.record.data, EpochSealData)
    ][-1]
    return 0 if seal.link.closedGaps is None else seal.link.closedGaps.count


def test_a_policy_revoked_without_custody_can_be_replaced_after_a_stop(tmp_path: Path) -> None:
    with _consent_harness(
        "epoch_policy", captured_policy=False, capture_policy_authority=True
    ) as h:

        def command(kind: str, body: dict[str, Any], name: str, revision: int) -> dict[str, Any]:
            return {
                "operation": "activate_definition",
                "command": {
                    "commandId": str(uuid4()),
                    "expectedRevision": revision,
                    "kind": kind,
                    "definitionRef": definition_reference(body),
                    "command": name,
                },
            }

        limits = reference_limits()
        registration = {"commandId": str(uuid4()), "kind": "limits", "body": limits}
        h.call({"operation": "register_configuration", "registration": registration})
        assert h.call(command("limits", limits, "activate", 0)).get("revision") == 1
        revoke = command("limits", limits, "revoke", 1)
        pending = {"error": "journal_capture_pending", "status": 503}
        h.journal.stop_custodian()
        assert h.call(revoke) == pending
        h.journal.start_custodian()
        # The slot has its revocation, but no later command can use it.
        assert h.call(command("limits", limits, "activate", 2)) == pending

        operator, exporter = _exporter(h.source, h.settings)
        h.operator.dispose()
        _planned_stop(h.journal, operator, exporter, tmp_path / "baseline")
        assert _closed(h.journal) == 1
        # The stop activates nothing. The owner's next command starts at the revoked slot.
        assert h.call(revoke) == {"error": "conflict", "status": 409}
        activated = h.call(command("limits", limits, "activate", 2))
        assert (activated.get("state"), activated.get("revision")) == ("active", 3), activated
        change = [
            signed.record.data
            for signed in read_verified_evidence(h.journal).records
            if isinstance(signed.record.data, PolicyActivationChangedCapsule)
        ][-1]
        assert change.before is not None
        assert (change.before.state, change.before.revision) == ("revoked", 2)
        assert (change.sequence, change.after.revision) == (2, 3)
        revoked = h.call(command("limits", limits, "revoke", 3))
        assert (revoked.get("state"), revoked.get("revision")) == ("revoked", 4), revoked


def test_a_planned_stop_ends_the_gap_of_a_real_custody_outage(tmp_path: Path) -> None:
    """Lose custody, return, sign the missed change, roll over and work in epoch 2."""
    with _delivery_harness("epoch_outage") as h:
        events, _ = _subscribed_source(h)
        receipt = _receive(h, events, expires_in=EXPIRY_SECONDS)
        _, _, total, publisher = _inbox(h, receipt)
        time.sleep(EXPIRY_SECONDS + 0.5)
        h.journal.stop_custodian()
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        assert _gap(h, receipt) is not None
        assert _inbox(h, receipt)[2:] == (total, publisher)

        h.journal.start_custodian()
        # The agent signs the missed expiry, but it cannot remove the gap itself.
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        assert _inbox(h, receipt)[2:] == (total - 1, publisher - 1)
        assert _gap(h, receipt) is not None

        operator, exporter = _exporter(h.source, h.settings)
        _planned_stop(h.journal, operator, exporter, tmp_path / "baseline")

        (seal,) = [
            signed.record.data
            for signed in read_verified_evidence(h.journal).records
            if isinstance(signed.record.data, EpochSealData)
        ]
        assert seal.link.closedGaps is not None and seal.link.closedGaps.count == 1
        # The scope that the outage damaged is covered again.
        assert seal.link.coverage is not None and seal.link.coverage.scopes == ["delivery"]
        assert _gap(h, receipt) is None
        # The stop releases nothing again, and the next event has its own signed records.
        assert _inbox(h, receipt)[2:] == (total - 1, publisher - 1)
        following = _receive(h, events)
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        assert _changes(h, following) == [("receipt_recorded", True), ("event_ingested", True)]
        assert _checkpoint(h.journal).epoch == 2
        records = [signed.record for signed in read_verified_evidence(h.journal).records]
        ended = {record.transactionId for record in records if record.phase == "commit"}
        waiting = [
            record
            for record in records
            if record.phase == "intent" and record.transactionId not in ended
        ]
        # Only the removals of data that did not expire yet stay open, across both epochs.
        assert {record.epoch for record in waiting} == {1, 2}
        assert {getattr(record.data, "kind", None) for record in waiting} == {
            "record_removal_planned"
        }
