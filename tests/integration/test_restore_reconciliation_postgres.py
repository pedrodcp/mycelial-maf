"""Compare restored members with a real network service through a separate live identity."""

from __future__ import annotations

import json
import os
import platform
import secrets
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.backup_exporter_operator import provision_backup_exporter
from mycelial.services.database import create_pool
from mycelial.services.network_client import NetworkClient
from mycelial.services.restore_projection import _create_projection
from mycelial.services.restore_quarantine import RestoreSettings
from mycelial.services.restore_reconciliation import (
    inspect_live_observations,
    reconcile_memberships,
)
from mycelial.services.settings import ServiceFault
from tools.identity_fixture import write_private
from tools.network_fixture import NETWORK_ID, NetworkFixture
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.restore_snapshot_fixture import create_snapshot_archive, restore_snapshot_target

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
        password = fixture.directory / "reconciled-exporter.password"
        write_private(password, secrets.token_urlsafe(32))
        exporter = source.database.model_copy(
            update={"role": "reconciled_exporter", "password_file": str(password)}
        )
        provision_backup_exporter(
            fixture.operator_settings().model_copy(update={"name": source.database.name}), exporter
        )
        archive = create_snapshot_archive(source, exporter, tmp_path / "archive")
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
                approved = client.approve(UUID(own), 1, "restore_check", command_id=uuid4())
                report = reconcile_memberships(settings, client)
                assert _outcomes(report)[own] == ("confirmed", "member_approved")
                assert report["outcomes"] == {"confirmed": 1, "contradicted": 1, "unavailable": 0}
                assert (report["ready"], report["dispatchAllowed"]) == (False, False)

                # A restored fact that is newer than the live service shows a rollback.
                newer = observed(own, approved["revision"] + 1)
                _project(settings, ROOTS[1], [("instance", instance), newer])
                # The earlier answers belong to another projection.
                assert inspect_live_observations(settings)["items"] == []
                report = reconcile_memberships(settings, client)
                assert _outcomes(report) == {own: ("contradicted", "authority_older_than_restore")}

                # The live approval cannot end a denial of the same revision.
                denied = observed(own, approved["revision"], blocked=True)
                _project(settings, ROOTS[0], [("instance", instance), denied, observed(other, 1)])
                report = reconcile_memberships(settings, client)
                assert _outcomes(report)[own] == ("contradicted", "restored_denial")
                page = inspect_live_observations(settings, limit=1)
                following = inspect_live_observations(settings, after=UUID(page["nextAfter"]))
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
