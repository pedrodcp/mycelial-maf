"""Preserve spent claims/grants and unknown external effects through real recovery.

The existing installed broker context is the approved compatibility seam. Actual
owner approval APIs, Keycloak, membership HTTPS, TLS PostgreSQL, destination HTTPS
and separately protected custody stay real. No restored execution is enabled.
"""

from __future__ import annotations

import inspect
import os
import platform
import secrets
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.recovery_baseline import capture_fenced_baseline
from mycelial.services.recovery_journal import AuthorityRef, JournalCheckpoint
from mycelial.services.settings import DatabaseSettings
from tests.integration.test_approvals_postgres import Environment, activate_approval_limit
from tests.integration.test_approvals_postgres import environment as approval_environment
from tests.integration.test_broker_postgres import Environment as BrokerEnvironment
from tests.integration.test_broker_postgres import activate_policy
from tests.integration.test_broker_postgres import environment as original_broker_environment
from tests.integration.test_live_authority import Environment as AuthorityEnvironment
from tests.integration.test_live_authority import environment as authority_environment
from tests.integration.test_recovery_action_postgres import _action_request
from tests.integration.test_recovery_approved_action_postgres import _separate_owner_api
from tools.identity_fixture import write_private
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_action_fixture import action_as_producer, source_action_transport
from tools.recovery_baseline_fixture import install_captured_baseline
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import prepaid_removals, read_restore_prefix
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_overlay_fixture import overlay_client
from tools.restore_snapshot_fixture import (
    SnapshotArchive,
    create_snapshot_archive,
    fail_projection_commit,
    restore_snapshot_target,
)
from tools.service_fixture import start_service

__all__ = ["approval_environment", "authority_environment"]
pytestmark = [
    pytest.mark.acceptance("A08", "A18", "A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACTION_REPLAY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real owner/broker APIs, membership/destination HTTPS, TLS PG and custody",
    ),
]


@pytest.fixture(scope="module")
def source_archive(
    authority_environment: AuthorityEnvironment, tmp_path_factory: pytest.TempPathFactory
) -> tuple[SnapshotArchive, DatabaseSettings]:
    """Create a genuine archive before the established broker adds private definitions."""
    e = authority_environment
    password = e.fixture.directory / "action-replay-exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = e.agent_settings.database.model_copy(
        update={"role": "action_replay_exporter", "password_file": str(password)}
    )
    provision_backup_exporter(
        e.fixture.operator_settings().model_copy(update={"name": exporter.name}), exporter
    )
    return create_snapshot_archive(
        e.agent_settings, exporter, tmp_path_factory.mktemp("action-archive") / "archive"
    ), exporter


@pytest.fixture(scope="module")
def broker_environment(
    authority_environment: AuthorityEnvironment,
    source_archive: tuple[SnapshotArchive, DatabaseSettings],
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[BrokerEnvironment]:
    """Preserve the actual installed-context fixture and its cleanup, after archive setup."""
    factory = cast(
        Callable[[AuthorityEnvironment, pytest.TempPathFactory], Iterator[BrokerEnvironment]],
        inspect.unwrap(original_broker_environment),
    )
    yield from factory(authority_environment, tmp_path_factory)


@contextmanager
def _captured_owner_service(
    base: AuthorityEnvironment, journal: RecoveryJournalFixture
) -> Iterator[None]:
    """Serve the owner endpoint with a custody profile, which a grant now needs."""
    original = base.service_container
    base.fixture.docker("stop", "--time", "1", original)
    captured = base.service_container = start_service(
        base.fixture,
        base.agent_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
    )
    try:
        yield
    finally:
        base.fixture.docker("rm", "--force", "--volumes", captured)
        base.fixture.containers.remove(captured)
        base.service_container = original


def test_action_replay_preserves_spent_approvals_and_never_repeats_external_effects(
    approval_environment: Environment,
    source_archive: tuple[SnapshotArchive, DatabaseSettings],
    tmp_path: Path,
) -> None:
    e, b = approval_environment, approval_environment.broker
    base = b.authority
    archive, exporter = source_archive
    journal = RecoveryJournalFixture.start(
        authority_id=base.agent_settings.instance_id, total_bytes=64 * 1048576
    )
    target = owner_api = owner_tokens = None
    source_fenced = False
    operator = create_pool(base.fixture.operator_settings(), 1, control=False)

    def connections(allowed: bool) -> None:
        nonlocal source_fenced
        with operator.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            name = connection.dialect.identifier_preparer.quote(base.agent_settings.database.name)
            value = "true" if allowed else "false"
            connection.exec_driver_sql(  # noqa: S608 -- fixed value, quoted provisioned name.
                f"ALTER DATABASE {name} ALLOW_CONNECTIONS {value}"
            )
            source_fenced = not allowed
            if not allowed:
                connection.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname=:database AND pid<>pg_backend_pid()"
                    ),
                    {"database": base.agent_settings.database.name},
                )

    try:
        owner_api, owner_tokens = _separate_owner_api(e)
        activate_approval_limit(e, 300)
        activate_policy(b, "require_approval")
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for registration in registry["authorities"][0]["sources"]:
            registration["scopes"] = ["accounting", "action", "deletion", "delivery", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        first_request, ca_pem = _action_request(b, lifetime_seconds=600)
        second_request, _ = _action_request(b, lifetime_seconds=600)
        ungranted_request, _ = _action_request(b, lifetime_seconds=600)
        with (
            _captured_owner_service(base, journal),
            source_profile(journal, base.agent_settings) as source,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(base.agent_settings.database.ca_file),
            ) as network,
            source_action_transport(
                journal, b.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
        ):

            def call(request: dict[str, Any], **changes: Any) -> dict[str, Any]:
                return action_as_producer(
                    journal, source, network, transport, {**request, **changes}
                )

            def prepare_action(
                request: dict[str, Any], *, grant: bool = True
            ) -> tuple[str, str, dict[str, Any]]:
                proposed = call(request)
                assert proposed.get("state") == "recorded", proposed
                action = proposed["actionId"]
                recorded = call(request, operation="inspect", actionId=action)
                approval = recorded["approvalRef"]
                pending = owner_api.read(UUID(approval))
                if not grant:
                    return action, approval, pending
                granted = owner_api.change(
                    UUID(approval), pending["revision"], command="grant", command_id=uuid4()
                )
                assert granted["state"] == "granted"
                return action, approval, granted

            first, first_approval, _ = prepare_action(first_request)
            second, second_approval, granted = prepare_action(second_request)
            ungranted, ungranted_approval, pending_before = prepare_action(
                ungranted_request, grant=False
            )
            interrupted = call(
                first_request,
                operation="resume",
                actionId=first,
                interruptBeforeTerminal=True,
                terminalKind="approved_action_claimed",
            )
            assert interrupted.get("interruptedBeforeTerminal") is True
            assert b.destination.effects == []
            first_consumed = owner_api.read(UUID(first_approval))
            assert first_consumed["state"] == "consumed"
            checkpoint = JournalCheckpoint.model_validate(
                journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            )
            # Each retained private value also keeps one planned removal open.
            prepaid = prepaid_removals(journal)
            assert prepaid and checkpoint.unresolvedCount == 1 + len(prepaid)
            journal.stop_custodian()
            directory = tmp_path / "baseline"
            directory.mkdir(mode=0o700)
            captured = capture_fenced_baseline(
                operator=base.fixture.operator_settings(),
                exporter=exporter,
                authority=AuthorityRef(kind="agent", id=base.agent_settings.instance_id),
                checkpoint=checkpoint,
                directory=directory,
                enrollment_id=uuid4(),
            )
            source_fenced = True
            baseline_actions = {
                row["action_id"]: row
                for family, row in captured.iter_records()
                if family == "broker_actions"
            }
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
            retry = call(first_request, operation="resume", actionId=first)
            assert retry.get("state") == "uncertain" and retry["receipt"] is None, retry
            assert b.destination.effects == []
            second_interrupted = call(
                second_request,
                operation="resume",
                actionId=second,
                interruptBeforeTerminal=True,
                terminalKind="action_observed",
            )
            assert second_interrupted.get("interruptedBeforeTerminal") is True
            assert b.destination.effects == [{"amount": 1}]
            consumed = owner_api.read(UUID(second_approval))
            assert (
                consumed["state"] == "consumed" and consumed["revision"] == granted["revision"] + 1
            )
            target = RestoreDrillDatabase.start()
            assert isinstance(target, RestoreDrillDatabase)
            root = tmp_path / "target"
            restore = restore_snapshot_target(target, archive, root)
            with overlay_client(journal, restore, root) as client:
                before = client.snapshot()
                assert "error" not in before, before
                actions = {row["action_id"]: row for row in before["projectedActions"]["items"]}
                approvals = {
                    row["approval_id"]: row for row in before["projectedApprovals"]["items"]
                }
                assert actions[first] == baseline_actions[first]
                assert actions[second]["claim_id"] == second, "spent claim missing from recovery"
                assert actions[second]["claimed_at"] is None
                assert (
                    actions[second]["receipt"] is None and actions[second]["state"] == "uncertain"
                )
                assert approvals[first_approval]["record"] == first_consumed
                assert approvals[second_approval]["record"] == consumed
                assert before["projectionStatus"]["unresolvedCount"] == 1 + len(
                    prepaid_removals(journal)
                )
                second_done = call(second_request, operation="resume", actionId=second)
                assert second_done.get("receipt", {}).get("effectState") == "unknown", second_done
                assert b.destination.effects == [{"amount": 1}]
                assert approvals[ungranted_approval]["record"] == pending_before
                owner_api.change(
                    UUID(ungranted_approval),
                    pending_before["revision"],
                    command="grant",
                    command_id=uuid4(),
                )
                partial_done = call(ungranted_request, operation="resume", actionId=ungranted)
                assert partial_done.get("receipt", {}).get("effectState") == "unknown", partial_done
                partial_consumed = owner_api.read(UUID(ungranted_approval))
                third_request, _ = _action_request(b, lifetime_seconds=600)
                third, third_approval, _ = prepare_action(third_request)
                third_done = call(third_request, operation="resume", actionId=third)
                assert third_done.get("receipt", {}).get("effectState") == "unknown", third_done
                third_consumed = owner_api.read(UUID(third_approval))
                # Only a service with a custody profile can read the next policy, so this
                # process prepares its last inputs before the change.
                fourth_request, _ = _action_request(b, lifetime_seconds=600)
                pending_request, _ = _action_request(b, lifetime_seconds=600)
                assert call(first_request, operation="configurePolicy", policyEffect="allow") == {
                    "configured": True
                }
                fourth_done = call(fourth_request)
                assert fourth_done.get("receipt", {}).get("effectState") == "unknown", fourth_done
                fourth = fourth_done["actionId"]
                pending = call(
                    pending_request, interruptBeforeTerminal=True, terminalKind="action_claimed"
                )
                assert pending.get("interruptedBeforeTerminal") is True
                assert b.destination.effects == [{"amount": 1}] * 4
                prefix = read_restore_prefix(journal)
                assert "error" not in prefix, prefix
                unresolved = 1 + len(prepaid_removals(journal))
                assert prefix["checkpoint"]["unresolvedCount"] == unresolved
                captured.path.unlink()
                connections(False)
                journal.restart_custodian()
                with fail_projection_commit(restore):
                    assert client.snapshot().get("error") == "restore_projection_unavailable"
                    with overlay_client(journal, restore, root, reader_only=True) as reader:
                        assert (
                            reader.inspect_snapshot()["projectedActions"]
                            == before["projectedActions"]
                        )
                projected = client.snapshot()
                assert "error" not in projected, projected
                final_actions = {
                    row["action_id"]: row for row in projected["projectedActions"]["items"]
                }
                final_approvals = {
                    row["approval_id"]: row for row in projected["projectedApprovals"]["items"]
                }
                assert set(final_actions) == {first, second, ungranted, third, fourth}
                assert pending["actionId"] not in final_actions
                assert final_actions[first] == baseline_actions[first]
                for identifier, result in (
                    (second, second_done),
                    (ungranted, partial_done),
                    (third, third_done),
                    (fourth, fourth_done),
                ):
                    assert final_actions[identifier]["claim_id"] == identifier
                    assert final_actions[identifier]["state"] == "uncertain"
                    assert final_actions[identifier]["receipt"] == result["receipt"]
                    assert final_actions[identifier]["response_status"] == 200
                assert final_approvals[second_approval]["record"] == consumed
                partial = final_approvals[ungranted_approval]["record"]
                assert partial["binding"] == pending_before["binding"]
                assert partial["createdAt"] == pending_before["createdAt"]
                assert partial["state"] == "consumed"
                assert partial["revision"] == partial_consumed["revision"]
                assert partial["consumedAt"] == partial_consumed["consumedAt"]
                assert partial["grantedAt"] == partial_consumed["grantedAt"]
                assert partial["expiresAt"] is partial["grantedByPrincipalId"] is None
                minimal = final_approvals[third_approval]
                assert minimal["consumed_claim_id"] == third and minimal["action_id"] == third
                assert minimal["record"]["state"] == "consumed"
                for key in (
                    "approvalId",
                    "revision",
                    "grantedAt",
                    "consumedAt",
                    "actionIntentId",
                    "updatedAt",
                ):
                    assert minimal["record"][key] == third_consumed[key]
                assert minimal["record"]["binding"] is None
                assert minimal["record"]["createdAt"] is None
                assert minimal["record"]["expiresAt"] is None
                report = projected["projectionStatus"]
                # Private values retained after the baseline have no restored body, so
                # their first bounds stay deferred.
                bounds = sum(
                    entry["record"]["phase"] == "commit"
                    and entry["record"]["data"].get("kind") == "first_retention_bound"
                    and entry["record"]["sequence"] > report["baselineHeadSequence"]
                    for entry in prefix["records"]
                )
                assert bounds and report["deferredTransitions"] == bounds
                assert report["unresolvedCount"] == unresolved
                assert (
                    report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
                )
                assert projected["rawActions"]["items"] == []
                assert (
                    client.snapshot()["projectionStatus"]["projectionRoot"]
                    == report["projectionRoot"]
                )
                assert b.destination.effects == [{"amount": 1}] * 4
            journal.stop_custodian()
            with overlay_client(journal, restore, root, reader_only=True) as reader:
                assert (
                    reader.inspect_snapshot()["projectedApprovals"]
                    == projected["projectedApprovals"]
                )
                page = reader.inspect_uncertainty()
                items = list(page["items"])
                while page.get("nextCursor") is not None:
                    page = reader.inspect_uncertainty(cursor=page["nextCursor"])
                    items.extend(page["items"])
                assert len(items) == unresolved
                uncertain = [
                    item
                    for item in items
                    if item["intent"]["record"]["data"].get("kind") != "record_removal_planned"
                ]
                assert len(uncertain) == 1
                assert uncertain[0]["sourceOutcome"] == "unknown"
                assert uncertain[0]["intent"]["record"]["entities"] == [
                    {"family": "broker_actions", "id": pending["actionId"]}
                ]
    finally:
        if source_fenced:
            connections(True)
        if owner_api is not None:
            owner_api.close()
        if owner_tokens is not None:
            owner_tokens.close()
        operator.dispose()
        if target is not None:
            target.close()
        journal.close()
