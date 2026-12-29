"""Replay independently retained allocation accounting without inferring nonexecution."""

from __future__ import annotations

import copy
import os
import platform
import secrets
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import rfc8785
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.control_backup_v29 import LIMITS
from mycelial.services.database import create_pool
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_baseline import capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from mycelial.services.settings import DatabaseSettings
from tests.integration.test_goals_postgres import (
    AllocationCase,
    prepare_allocation_case,
    request_binding,
)
from tests.integration.test_live_authority import Environment
from tests.integration.test_live_authority import environment as authority_environment
from tools.identity_fixture import write_private
from tools.recovery_accounting_fixture import allocate_as_producer, source_network_profile
from tools.recovery_baseline_fixture import install_captured_baseline
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import RestoreOverlayClient, overlay_client
from tools.restore_snapshot_fixture import (
    SnapshotArchive,
    create_snapshot_archive,
    fail_projection_commit,
    restore_snapshot_target,
)

__all__ = ["authority_environment"]
pytestmark = [
    pytest.mark.acceptance("A29", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACCOUNTING_REPLAY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real allocation SDK, HTTPS membership, independent custody and TLS PG",
    ),
]


@pytest.fixture
def recovery_case(
    authority_environment: Environment,
    tmp_path: Path,
) -> Iterator[tuple[AllocationCase, SnapshotArchive, DatabaseSettings]]:
    """Create the older genuine archive before the established fixture adds definitions."""
    e = authority_environment
    e.fixture.docker("stop", "--time", "1", e.service_container)
    password = e.fixture.directory / "accounting-exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.agent_settings.database.model_copy(
        update={"role": "accounting_exporter", "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    archive = create_snapshot_archive(e.agent_settings, exporter, tmp_path / "archive")
    # Reuse the existing approved owner/peer SDK setup. Its host-side cancellation
    # cannot publish for a source that these cases enroll in custody, so each case
    # relies on its own disposable authority environment for cleanup.
    # The genuine network/token transport remains owned by the outer fixture.
    yield prepare_allocation_case(e), archive, exporter


def _uncertainty(reader: RestoreOverlayClient) -> tuple[list[dict[str, Any]], int]:
    """Return every unfinished accounting intent and the count of prepaid removals."""
    items: list[dict[str, Any]] = []
    page = reader.inspect_uncertainty()
    items.extend(page["items"])
    while page.get("nextCursor") is not None:
        page = reader.inspect_uncertainty(cursor=page["nextCursor"])
        items.extend(page["items"])
    accounting = [
        item
        for item in items
        if item["intent"]["record"]["data"].get("kind") != "record_removal_planned"
    ]
    return accounting, len(items) - len(accounting)


def _safe_allocation(record: dict[str, Any]) -> dict[str, Any]:
    """Use the frozen control contract to omit descriptive limits metadata from the oracle."""
    safe = copy.deepcopy(record)
    safe["inheritedLimits"] = {field: record["inheritedLimits"][field] for field in LIMITS}
    return safe


@pytest.mark.parametrize(
    ("authority_environment", "claim_mode"),
    [
        pytest.param("restore-accounting-known", "known", id="known"),
        pytest.param(
            "restore-accounting-legacy",
            "legacy-changed",
            id="legacy-changed-limits",
            marks=pytest.mark.skipif(
                not os.environ.get("MYCELIAL_RECOVERY_LEGACY_CLAIM_IMAGE"),
                reason="requires the exact released image from before captured claim limits",
            ),
        ),
        pytest.param("restore-accounting-changed", "changed", id="changed-limits"),
    ],
    indirect=["authority_environment"],
    scope="module",
)
def test_allocation_replay_preserves_spent_units_and_pending_reservations(
    recovery_case: tuple[AllocationCase, SnapshotArchive, DatabaseSettings],
    tmp_path: Path,
    claim_mode: str,
) -> None:
    (e, goals, owner, peer, provider, previous), archive, exporter = recovery_case
    changed_claim_limits = claim_mode != "known"
    legacy_image = (
        os.environ["MYCELIAL_RECOVERY_LEGACY_CLAIM_IMAGE"]
        if claim_mode == "legacy-changed"
        else None
    )
    journal = RecoveryJournalFixture.start(authority_id=e.agent_settings.instance_id)
    target = None
    source_fenced = False
    operator = create_pool(e.fixture.operator_settings(), 1, control=False)

    def connections(allowed: bool) -> None:
        nonlocal source_fenced
        with operator.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            name = connection.dialect.identifier_preparer.quote(e.agent_settings.database.name)
            value = "true" if allowed else "false"
            connection.exec_driver_sql(  # noqa: S608 -- fixed value and provisioned quoted name.
                f"ALTER DATABASE {name} ALLOW_CONNECTIONS {value}"
            )
            source_fenced = not allowed
            if not allowed:
                connection.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname=:database AND pid<>pg_backend_pid()"
                    ),
                    {"database": e.agent_settings.database.name},
                )

    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["accounting", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        limits = reference_limits()
        limits.update(
            name="accounting-restore-limits",
            version="1",
            acceptanceSeconds=300,
            inputDeliverySeconds=300,
            completionSeconds=600,
            rootOutstandingLimit=8,
        )
        policies = PolicyStore(goals.store)
        policies.register(
            owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "kind": "limits",
                    "body": limits,
                }
            ),
        )
        with e.operator.begin() as connection:
            revision = connection.execute(
                text("SELECT revision FROM control.activation_slots WHERE slot='limits'")
            ).scalar_one_or_none()
        policies.change(
            owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "kind": "limits",
                    "definitionRef": definition_reference(limits),
                    "expectedRevision": revision or 0,
                    "command": "activate",
                }
            ),
        )
        goal = goals.submit(
            owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "goalId": str(uuid4()),
                    "goalTypeRef": previous["goalTypeRef"],
                    "requestLimit": 5,
                    "deadline": (datetime.now(UTC) + timedelta(minutes=10))
                    .isoformat()
                    .replace("+00:00", "Z"),
                }
            ),
        )
        goal_id = goal["goalRef"]["goalId"]

        def request(*, seconds: int = 240) -> dict[str, Any]:
            binding = request_binding(e, goal)
            binding.update(
                acceptBy=(datetime.now(UTC) + timedelta(seconds=seconds))
                .isoformat()
                .replace("+00:00", "Z"),
                completeBy=(datetime.now(UTC) + timedelta(minutes=6))
                .isoformat()
                .replace("+00:00", "Z"),
            )

            def identity(actor: Any) -> dict[str, str]:
                return {
                    "principalId": str(actor.principal_id),
                    "receiverId": str(actor.receiver_id),
                    "tokenId": actor.token_id,
                    "proofId": actor.proof_id,
                }

            return {
                "binding": binding,
                "ownerIdentity": identity(owner),
                "peerIdentity": identity(peer),
                "providerIdentity": identity(provider),
            }

        original_request = request()
        with (
            source_profile(journal, e.agent_settings) as source_volume,
            source_network_profile(
                journal,
                e.gate.session,
                network_origin=e.gate.network.origin,
                issuer=e.gate.issuer,
                principal=e.gate.principal,
                ca_file=Path(e.agent_settings.database.ca_file),
            ) as network_volume,
        ):
            interrupted = allocate_as_producer(
                journal,
                source_volume,
                network_volume,
                {**original_request, "interruptBeforeTerminal": True},
            )
            assert interrupted.get("interruptedBeforeTerminal") is True, interrupted
            checkpoint = JournalCheckpoint.model_validate(
                journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            )
            assert checkpoint.unresolvedCount == 1
            journal.stop_custodian()
            directory = tmp_path / "baseline"
            directory.mkdir(mode=0o700)
            captured = capture_fenced_baseline(
                operator=e.fixture.operator_settings(),
                exporter=exporter,
                authority=AuthorityRef(kind="agent", id=e.agent_settings.instance_id),
                checkpoint=checkpoint,
                directory=directory,
                enrollment_id=uuid4(),
            )
            source_fenced = True
            install_captured_baseline(journal, captured)
            registry = journal.read_registry()
            registry["registryRevision"] += 1
            for registration in registry["authorities"][0]["sources"]:
                if registration["role"] == "reader":
                    registration["scopes"] = [
                        "accounting",
                        "action",
                        "child",
                        "deletion",
                        "delivery",
                        "fencing",
                        "revocation",
                        "session",
                    ]
            journal.replace_registry(registry)
            journal.start_custodian()
            connections(True)
            original = allocate_as_producer(
                journal, source_volume, network_volume, original_request
            )
            assert "error" not in original, original
            target = RestoreDrillDatabase.start()
            assert isinstance(target, RestoreDrillDatabase)
            root = tmp_path / "target"
            restore = restore_snapshot_target(target, archive, root)
            with overlay_client(journal, restore, root) as client:
                before = client.snapshot()
                assert "error" not in before, before
                last_published = before
                assert before["projectionStatus"]["deferredTransitions"] == 0
                first_rows = before["projectedAllocations"]["items"]
                assert len(first_rows) == 1
                assert first_rows[0]["record"] == _safe_allocation(original["allocation"])
                with overlay_client(journal, restore, root, reader_only=True) as reader:
                    empty = reader.inspect_uncertainty()
                    assert empty["items"] == []
                    old_cursor = empty["acceptedHeadHash"] + ".0"
                    assert reader.inspect_uncertainty(cursor=old_cursor)["items"] == []
                short_request = request(seconds=8)
                short = allocate_as_producer(journal, source_volume, network_volume, short_request)
                assert "error" not in short, short
                declined_request = request()
                issued = allocate_as_producer(
                    journal, source_volume, network_volume, declined_request
                )
                assert "error" not in issued, issued
                if changed_claim_limits:
                    confirmed = client.snapshot()
                    assert "error" not in confirmed, confirmed
                    changed_limits = {
                        **limits,
                        "name": "changed-accounting-restore-limits",
                        "transportRetries": 1,
                    }
                    with e.operator.begin() as connection:
                        active_revision = connection.execute(
                            text(
                                "SELECT revision FROM control.activation_slots WHERE slot='limits'"
                            )
                        ).scalar_one()
                    # Retained configuration needs the enrolled source's journal profile
                    # and its deletion scope.
                    registry = journal.read_registry()
                    registry["registryRevision"] += 1
                    for registration in registry["authorities"][0]["sources"]:
                        if registration["serviceId"] == journal.producer_service_id:
                            registration["scopes"] = ["accounting", "deletion", "fencing"]
                    journal.replace_registry(registry)
                    assert allocate_as_producer(
                        journal,
                        source_volume,
                        network_volume,
                        {
                            **original_request,
                            "operation": "activate_limits",
                            "limits": changed_limits,
                            "expectedRevision": active_revision,
                        },
                    ) == {"activated": True}
                claim_request = {
                    **declined_request,
                    "operation": "claim",
                    "allocationId": issued["allocation"]["allocationId"],
                }
                if claim_mode == "changed":
                    interrupted_claim = allocate_as_producer(
                        journal,
                        source_volume,
                        network_volume,
                        {
                            **claim_request,
                            "interruptBeforeTerminal": True,
                            "terminalKind": "allocation_claimed",
                        },
                    )
                    assert interrupted_claim.get("interruptedBeforeTerminal") is True
                    awaiting_claim = client.snapshot()
                    assert "error" not in awaiting_claim, awaiting_claim
                    last_published = awaiting_claim
                    assert (
                        awaiting_claim["projectedAllocations"] == confirmed["projectedAllocations"]
                    )
                    with overlay_client(journal, restore, root, reader_only=True) as reader:
                        claim_intents, _ = _uncertainty(reader)
                    assert len(claim_intents) == 1
                    first_claim = claim_intents[0]["intent"]["record"]["data"]["claim"]
                    assert first_claim["numericLimits"]["transportRetries"] == 1
                    assert set(first_claim["numericLimits"]) == set(LIMITS)
                    journal.restart_custodian()
                claimed = allocate_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    claim_request,
                    image=legacy_image,
                )
                assert claimed.get("allocation", {}).get("state") == "claimed", claimed
                claim_prefix = read_restore_prefix(journal)
                assert "error" not in claim_prefix, claim_prefix
                claim_terminals = [
                    signed
                    for signed in claim_prefix["records"]
                    if signed["record"]["phase"] == "commit"
                    and signed["record"]["data"]["kind"] == "allocation_claimed"
                ]
                assert len(claim_terminals) == 1
                terminal_claim = claim_terminals[0]["record"]["data"]
                if claim_mode == "changed":
                    assert claimed["allocation"]["claimedAt"] == first_claim["claimedAt"]
                    assert terminal_claim["numericLimits"] == first_claim["numericLimits"]
                if changed_claim_limits:
                    assert claimed["allocation"]["inheritedLimits"]["transportRetries"] == 1
                if claim_mode == "legacy-changed":
                    assert "numericLimits" not in terminal_claim
                    journal.restart_custodian()
                    retried_claim = allocate_as_producer(
                        journal, source_volume, network_volume, claim_request
                    )
                    assert retried_claim == claimed
                    assert read_restore_prefix(journal)["records"] == claim_prefix["records"]
                    attempt = client.snapshot()
                    with overlay_client(journal, restore, root, reader_only=True) as reader:
                        retained = reader.inspect_snapshot()
                    kept_goal = next(
                        row["record"]
                        for row in retained["projectedGoals"]["items"]
                        if row["goal_id"] == goal_id
                    )
                    assert kept_goal["workBudget"]["requestsUsed"] == 3, (
                        "unsupported later limits must not reset confirmed cumulative usage"
                    )
                    assert retained["projectedAllocations"] == confirmed["projectedAllocations"]
                    assert retained["projectedGoals"] == confirmed["projectedGoals"]
                    assert attempt.get("error") == "restore_allocation_replay_incomplete", attempt
                    assert retained["projectionStatus"]["matchesAcceptedJournalHead"] is False
                    return
                declined = allocate_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    {
                        **declined_request,
                        "operation": "observe_acceptance",
                        "allocationId": issued["allocation"]["allocationId"],
                        "observation": {
                            "state": "declined",
                            "reportedByAgentId": e.fixture.second_agent_id,
                            "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                        },
                    },
                )
                assert declined.get("outstanding") in {1, 2}, declined
                until = datetime.fromisoformat(short["allocation"]["expiresAt"])
                remaining = (until - datetime.now(UTC)).total_seconds()
                if remaining > 0:
                    time.sleep(min(remaining + 0.1, 9))
                # New slot admission publishes the observed expiry closure;
                # an exact retry by itself deliberately does not close slots.
                uncertain = allocate_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    {**request(), "interruptBeforeTerminal": True},
                )
                assert uncertain.get("interruptedBeforeTerminal") is True, uncertain
                closed = allocate_as_producer(journal, source_volume, network_volume, short_request)
                assert closed.get("allocation", {}).get("closeReason") == "acceptance_elapsed", (
                    closed
                )
                captured.path.unlink()
                connections(False)
                e.pools.ordinary.dispose()
                with pytest.raises(DBAPIError):
                    with e.pools.ordinary.connect() as rejected:
                        rejected.execute(text("SELECT 1"))
                journal.restart_custodian()
                with fail_projection_commit(restore):
                    assert client.snapshot().get("error") == "restore_projection_unavailable"
                    with overlay_client(journal, restore, root, reader_only=True) as reader:
                        assert (
                            reader.inspect_snapshot()["projectedAllocations"]
                            == last_published["projectedAllocations"]
                        )
                        pending, removals = _uncertainty(reader)
                        assert len(pending) == 1
                        assert pending[0]["sourceOutcome"] == "unknown"
                        # Only the changed limits body and its two command results
                        # are retained under the deletion scope.
                        assert removals == (3 if changed_claim_limits else 0)
                        assert (
                            reader.inspect_uncertainty(cursor=old_cursor)["error"]
                            == "invalid_restore_cursor"
                        )
                projected = client.snapshot()
                assert "error" not in projected, projected
                report = projected["projectionStatus"]
                # Records created after the baseline have no body to restore, so their
                # first bounds stay deferred.
                assert report["deferredTransitions"] == removals
                assert report["unresolvedCount"] == 1 + removals
                assert (
                    report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
                )
                assert report["missingEvidenceScopes"]
                assert report["projectedRecords"] == captured.manifest.rows + 2
                rows = {
                    row["allocation_id"]: row for row in projected["projectedAllocations"]["items"]
                }
                expected = (original["allocation"], closed["allocation"], declined["allocation"])
                assert set(rows) == {record["allocationId"] for record in expected}
                for record in expected:
                    row = rows[record["allocationId"]]
                    assert row["record"] == _safe_allocation(record)
                    assert row["continuation_open"] is False
                assert rows[original["allocation"]["allocationId"]]["reservation_held"] is True
                assert rows[closed["allocation"]["allocationId"]]["reservation_held"] is False
                assert rows[declined["allocation"]["allocationId"]]["reservation_held"] is False
                known = next(
                    row["record"]
                    for row in projected["projectedGoals"]["items"]
                    if row["goal_id"] == goal_id
                )
                assert known["workBudget"]["requestsUsed"] == 3
                assert known["revision"] == declined["goal"]["revision"]
                assert known["updatedAt"] == declined["goal"]["updatedAt"]
                assert known["deadline"] == goal["deadline"]
                assert projected["rawAllocations"]["items"] == []
                assert (
                    client.snapshot()["projectionStatus"]["projectionRoot"]
                    == report["projectionRoot"]
                )
            journal.stop_custodian()
            with overlay_client(journal, restore, root, reader_only=True) as reader:
                assert (
                    reader.inspect_snapshot()["projectedAllocations"]
                    == projected["projectedAllocations"]
                )
                offline, _ = _uncertainty(reader)
                assert offline == pending
                intent = offline[0]["intent"]["record"]
                assert intent["data"]["allocationPlan"]["allocationId"] == uncertain["allocationId"]
                assert intent["data"]["allocationPlan"]["beforeRequestsUsed"] == 3
                assert intent["data"]["allocationPlan"]["afterRequestsUsed"] == 4
    finally:
        if source_fenced:
            connections(True)
        operator.dispose()
        if target is not None:
            target.close()
        journal.close()
