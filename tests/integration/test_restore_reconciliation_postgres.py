"""Compare restored members with a real network service through a separate live identity."""

from __future__ import annotations

import json
import os
import platform
import secrets
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import httpx2
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.launcher_http import LauncherConnection, LauncherServer
from mycelial.launcher_jobs import Launcher
from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.network_client import NetworkClient
from mycelial.services.restore_projection import _create_projection
from mycelial.services.restore_quarantine import RestoreSettings
from mycelial.services.restore_reconciliation import (
    MAX_SUBJECTS,
    EffectAnswer,
    SentAction,
    inspect_live_observations,
    reconcile_allocations,
    reconcile_children,
    reconcile_effects,
    reconcile_memberships,
    reconcile_worker_stops,
)
from mycelial.services.settings import ServiceFault, ServiceSettings
from tests.integration.test_restricted_workers import certificates
from tools.identity_fixture import write_private
from tools.network_fixture import NETWORK_ID, NetworkFixture
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_snapshot_fixture import (
    SnapshotArchive,
    create_snapshot_archive,
    restore_snapshot_target,
)
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTORE_RECONCILIATION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires a real identity provider, network service, archive and restore target",
    ),
]
ROOTS = ("a" * 64, "b" * 64)


def _project(settings: RestoreSettings, root: str, rows: list[tuple[str, dict[str, Any]]]) -> None:
    """Store a small projection directly; other cases prove the replay that makes one."""
    engine = create_pool(settings.writer_database, 1, control=False)
    try:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "CREATE TABLE IF NOT EXISTS quarantine.recovery_state("
                    "restore_id uuid PRIMARY KEY)"
                )
            )
            restore = connection.execute(
                text("SELECT restore_id FROM quarantine.metadata")
            ).scalar_one()
            connection.execute(
                text("INSERT INTO quarantine.recovery_state VALUES(:id) ON CONFLICT DO NOTHING"),
                {"id": restore},
            )
            _create_projection(connection, settings.reader_database.role)
            connection.execute(
                text(
                    "INSERT INTO quarantine.projection_state VALUES"
                    "(:id,:root,0,0,:root,0,:root,1,0,0,0) ON CONFLICT(restore_id) "
                    "DO UPDATE SET projection_root=excluded.projection_root"
                ),
                {"id": restore, "root": root},
            )
            connection.execute(text("DELETE FROM quarantine.projection_records"))
            for ordinal, (family, record) in enumerate(rows, start=1):
                connection.execute(
                    text(
                        "INSERT INTO quarantine.projection_records "
                        "VALUES(:id,:ordinal,:family,CAST(:record AS jsonb))"
                    ),
                    {
                        "id": restore,
                        "ordinal": ordinal,
                        "family": family,
                        "record": json.dumps(record),
                    },
                )
    finally:
        engine.dispose()


def _archive(fixture: ServiceFixture, source: ServiceSettings, directory: Path) -> SnapshotArchive:
    password = fixture.directory / "reconciled-exporter.password"
    write_private(password, secrets.token_urlsafe(32))
    exporter = source.database.model_copy(
        update={"role": "reconciled_exporter", "password_file": str(password)}
    )
    provision_backup_exporter(
        fixture.operator_settings().model_copy(update={"name": source.database.name}), exporter
    )
    return create_snapshot_archive(source, exporter, directory)


def _outcomes(report: dict[str, Any]) -> dict[str, tuple[str, str]]:
    return {item["subject"]: (item["outcome"], item["reason"]) for item in report["items"]}


def test_live_membership_confirms_only_a_current_approval(tmp_path: Path) -> None:
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    target = None
    try:
        network = fixture.provision_network()
        container = fixture.run_network(network, os.environ["MYCELIAL_SERVICE_IMAGE"])
        source, _ = fixture.provision(
            "reconciled",
            owner=UUID(fixture.owner_id).int,
            agent=UUID(fixture.agent_id).int,
            network=UUID(NETWORK_ID).int,
        )
        archive = _archive(fixture, source, tmp_path / "archive")
        target = RestoreDrillDatabase.start()
        assert isinstance(target, RestoreDrillDatabase)
        settings = restore_snapshot_target(target, archive, tmp_path / "target")

        own, other, stranger = fixture.agent_id, fixture.second_agent_id, str(uuid4())
        instance = {"instance_id": own, "network_id": NETWORK_ID}

        def observed(agent: str, revision: int, *, blocked: bool = False) -> Any:
            row = {"agent_id": agent, "revision": revision, "state": "approved", "blocked": blocked}
            return "membership_observations", row

        with (
            httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as http,
            fixture.admin_login() as login,
        ):
            enrolled = fixture.agent_request(
                http,
                network,
                "POST",
                "enrollment",
                {
                    "commandId": str(uuid4()),
                    "networkId": NETWORK_ID,
                    "agentId": own,
                    "principalId": fixture.agent_principal_id,
                    "apiBaseUri": "https://agent.example.test/",
                },
            )
            assert enrolled.status_code == 202
            client = NetworkClient(
                network.public_origin,
                UUID(NETWORK_ID),
                login,
                tls=fixture.tls,
                control_origin=network.control_origin,
            )
            try:
                with pytest.raises(ServiceFault, match="restore_reconciliation_unavailable"):
                    # No journal projection exists yet, so there is nothing to compare.
                    reconcile_memberships(settings, client)
                # The restored agent never observed itself, but it needs its own approval.
                _project(settings, ROOTS[0], [("instance", instance), observed(stranger, 3)])
                report = reconcile_memberships(settings, client)
                assert _outcomes(report) == {
                    own: ("contradicted", "member_not_approved"),
                    stranger: ("contradicted", "member_unknown"),
                }
                started = time.monotonic()
                reconcile_memberships(settings, client)
                # Kept apart from the recovery time, which needs no live service.
                print(json.dumps({"liveMembershipSeconds": round(time.monotonic() - started, 3)}))
                approved = client.approve(UUID(own), 1, "restore_check", command_id=uuid4())
                report = reconcile_memberships(settings, client)
                assert _outcomes(report)[own] == ("confirmed", "member_approved")
                assert report["outcomes"] == {"confirmed": 1, "contradicted": 1, "unavailable": 0}
                assert (report["ready"], report["dispatchAllowed"]) == (False, False)

                # A restored fact that is newer than the live service shows a rollback.
                newer = observed(own, approved["revision"] + 1)
                _project(settings, ROOTS[1], [("instance", instance), newer])
                # The earlier answers belong to another projection.
                assert inspect_live_observations(settings, "membership")["items"] == []
                report = reconcile_memberships(settings, client)
                assert _outcomes(report) == {own: ("contradicted", "authority_older_than_restore")}

                # The live approval cannot end a denial of the same revision.
                denied = observed(own, approved["revision"], blocked=True)
                _project(settings, ROOTS[0], [("instance", instance), denied, observed(other, 1)])
                report = reconcile_memberships(settings, client)
                assert _outcomes(report)[own] == ("contradicted", "restored_denial")
                page = inspect_live_observations(settings, "membership", limit=1)
                following = inspect_live_observations(
                    settings, "membership", after=UUID(page["nextAfter"])
                )
                assert [*_outcomes(page), *_outcomes(following)] == sorted([own, other])

                wrong = {**instance, "network_id": str(uuid4())}
                _project(settings, ROOTS[1], [("instance", wrong)])
                with pytest.raises(ServiceFault, match="restore_reconciliation_mismatch"):
                    reconcile_memberships(settings, client)

                # A lost service replaces the earlier confirmation; nothing stays fresh.
                _project(settings, ROOTS[0], [("instance", instance), observed(own, 1)])
                assert reconcile_memberships(settings, client)["outcomes"]["confirmed"] == 1
                fixture.docker("stop", "--time", "2", container)
                report = reconcile_memberships(settings, client)
                assert _outcomes(report) == {own: ("unavailable", "authority_unavailable")}
            finally:
                client.close()

        reader = create_pool(settings.reader_database, 1, control=False)
        try:
            with pytest.raises(DBAPIError), reader.begin() as connection:
                connection.execute(text("DELETE FROM quarantine.live_observations"))
        finally:
            reader.dispose()
    finally:
        if target is not None:
            target.close()
        fixture.close()


def _check_children(settings: RestoreSettings, agent: UUID) -> None:
    """Select the restored requests from real storage; the peers here are local answers."""
    answered, silent, missing = uuid4(), uuid4(), uuid4()

    def request(provider: UUID, **record: Any) -> tuple[str, tuple[str, dict[str, Any]]]:
        action = str(uuid4())
        row = {
            "action_id": action,
            "provider_id": str(provider),
            "request_id": str(uuid4()),
            "record": {"claimId": str(uuid4()), **record},
        }
        return action, ("work_attempts", row)

    def peer(provider: UUID, read: Any) -> Any:
        return SimpleNamespace(
            provider=provider, requester=agent, origin="https://peer.test/", request=read
        )

    def refused(identifier: UUID) -> Any:
        raise ServiceFault("not_found", 404)

    requests = [
        request(answered),
        request(silent),
        request(missing),
        request(answered, childState="finished", childExternalEffectState="unknown"),
        request(answered, childState="finished", childExternalEffectState="none"),
        request(answered, childState="never_accepted"),
    ]
    _project(settings, ROOTS[0], [row for _, row in requests])
    peers = {
        answered: peer(answered, lambda identifier: {"decision": "declined"}),
        silent: peer(silent, refused),
    }
    assert _outcomes(reconcile_children(settings, peers)) == {
        requests[0][0]: ("confirmed", "never_accepted"),
        requests[1][0]: ("unavailable", "peer_unavailable"),
        requests[2][0]: ("unavailable", "peer_not_configured"),
        requests[3][0]: ("confirmed", "never_accepted"),
    }
    with pytest.raises(ServiceFault, match="restore_reconciliation_mismatch"):
        reconcile_children(settings, {silent: peers[answered]})

    def unit(provider: UUID, *, held: bool = True) -> tuple[str, tuple[str, dict[str, Any]]]:
        identifier = str(uuid4())
        binding = {
            "requestId": str(uuid4()),
            "requesterAgentId": str(uuid4()),
            "recipientAgentId": str(provider),
        }
        record = {"binding": binding, "acceptanceObservation": {"state": "unknown"}}
        row = {"allocation_id": identifier, "reservation_held": held, "record": record}
        return identifier, ("request_allocations", row)

    # A long finished history does not use the query limit of the open units.
    ended = [unit(answered, held=False) for _ in range(MAX_SUBJECTS)]
    units = [unit(answered), unit(silent), unit(missing), *ended]
    _project(settings, ROOTS[1], [row for _, row in units])
    asked: list[tuple[str, str]] = []

    def declined(identifier: UUID, *, requester: UUID) -> Any:
        asked.append((str(identifier), str(requester)))
        return {"decision": "declined"}

    def unknown(identifier: UUID, *, requester: UUID) -> Any:
        raise ServiceFault("not_found", 404)

    owners = {answered: peer(answered, declined), silent: peer(silent, unknown)}
    assert _outcomes(reconcile_allocations(settings, owners)) == {
        units[0][0]: ("confirmed", "never_accepted"),
        units[1][0]: ("unavailable", "peer_unavailable"),
        units[2][0]: ("unavailable", "peer_not_configured"),
    }
    binding = units[0][1][1]["record"]["binding"]
    assert asked == [(binding["requestId"], binding["requesterAgentId"])]


def _check_effects(settings: RestoreSettings) -> None:
    """Ask only about sent actions without a known effect, and keep failures local."""
    claimed = datetime.now(UTC) - timedelta(minutes=1)

    def action(**changed: Any) -> dict[str, Any]:
        return {
            "action_id": str(uuid4()),
            "request_sha256": uuid4().hex * 2,
            "claim_id": str(uuid4()),
            "claimed_at": claimed.isoformat(),
            "receipt": None,
        } | changed

    applied, failed, foreign = action(), action(claimed_at=None), action()
    unknown = action(receipt={"effectState": "unknown"})
    reconciled = action()
    skipped = [
        action(claim_id=None, claimed_at=None),
        action(receipt={"effectState": "confirmed_applied"}),
        reconciled,
    ]
    rows = [("broker_actions", row) for row in [applied, failed, foreign, unknown, *skipped]]
    rows.append(("action_reconciliations", {"action_id": reconciled["action_id"]}))
    _project(settings, ROOTS[1], rows)
    asked = set()

    class Query:
        def observe(self, sent: SentAction) -> EffectAnswer | None:
            asked.add(str(sent.action_id))
            if str(sent.action_id) == failed["action_id"]:
                raise RuntimeError("destination down")
            if str(sent.action_id) == foreign["action_id"]:
                return None
            effect: Any = "applied" if str(sent.action_id) == applied["action_id"] else "unknown"
            return EffectAnswer(sent.action_id, sent.request_sha256, effect, datetime.now(UTC))

    assert _outcomes(reconcile_effects(settings, {"a" * 64: Query()})) == {
        applied["action_id"]: ("confirmed", "effect_applied"),
        failed["action_id"]: ("unavailable", "adapter_unavailable"),
        foreign["action_id"]: ("unavailable", "effect_unknown"),
        unknown["action_id"]: ("unavailable", "effect_unknown"),
    }
    assert asked == {row["action_id"] for row in (applied, failed, foreign, unknown)}
    with pytest.raises(ServiceFault, match="invalid_restore_reconciliation"):
        reconcile_effects(settings, {})


def test_only_direct_evidence_confirms_a_restored_worker_stop(tmp_path: Path) -> None:
    database = RestoreDrillDatabase.start()
    assert isinstance(database, RestoreDrillDatabase)
    server = None
    try:
        agent = uuid4()
        source, _ = database.provision(
            "supervised", owner=uuid4().int, agent=agent.int, network=uuid4().int
        )
        archive = _archive(database, source, tmp_path / "archive")
        settings = restore_snapshot_target(database, archive, tmp_path / "target")
        trust = tmp_path / "launcher"
        trust.mkdir(mode=0o700)
        context, identities = certificates(trust)
        # The supervisor, its state and its TLS boundary are real. No container is needed
        # to read states, so the engine is absent.
        launcher = Launcher(
            cast(Any, SimpleNamespace(handlers={})), cast(Any, None), trust / "state"
        )
        server = LauncherServer(
            ("127.0.0.1", 0), launcher, context, {}, {identities[1][0]: str(agent)}
        )
        threading.Thread(target=server.serve_forever, daemon=True).start()
        connection = LauncherConnection(
            origin=f"https://localhost:{server.server_port}/",
            ca_file=str(trust / "ca.crt"),
            certificate=str(trust / "agent.crt"),
            private_key=str(trust / "agent.key"),
        )
        closed, active, lost, recorded = (str(uuid4()) for _ in range(4))
        launcher.close_job(str(agent), closed)
        job = {"agentId": str(agent), "jobId": active}
        launcher.jobs["token"] = cast(Any, SimpleNamespace(job=job, finished=threading.Event()))

        def restored(family: str, identifier: str, state: str) -> tuple[str, dict[str, Any]]:
            return family, {"job": {"jobId": identifier, "state": state}}

        rows = [
            restored("worker_jobs", closed, "lost"),
            restored("decision_jobs", active, "running"),
            restored("worker_history", lost, "lost"),
            # A recorded stop has its own evidence and needs no question.
            restored("worker_jobs", recorded, "stopped"),
        ]
        _project(settings, ROOTS[0], rows)
        report = reconcile_worker_stops(settings, connection)
        assert _outcomes(report) == {
            closed: ("confirmed", "never_started"),
            active: ("contradicted", "worker_running"),
            lost: ("unavailable", "stop_not_proven"),
        }
        assert report["dispatchAllowed"] is False
        # Each dependency keeps its own answers.
        assert inspect_live_observations(settings, "membership")["items"] == []
        server.shutdown()
        server.server_close()
        report = reconcile_worker_stops(settings, connection)
        assert set(_outcomes(report).values()) == {("unavailable", "supervisor_unavailable")}
        _project(settings, ROOTS[1], [rows[-1]])
        assert reconcile_worker_stops(settings, connection)["items"] == []
        _check_children(settings, agent)
        _check_effects(settings)
    finally:
        if server is not None:
            server.server_close()
        database.close()
