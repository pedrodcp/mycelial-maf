"""Exercise storage and publisher proof through authenticated network enrollment."""

from __future__ import annotations

import json
import os
import platform
from uuid import uuid4

import httpx2
import pytest
from psycopg import sql
from sqlalchemy import text

from mycelial.services.database import create_pool
from tools.network_fixture import NetworkFixture
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_quota_fixture import release_quota_terminal
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed TLS network API, PostgreSQL and independent custody",
    ),
]


def test_pending_quota_blocks_competing_enrollment_and_exact_retry_reuses_charge() -> None:
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    journal = None
    try:
        settings = fixture.provision_network()
        journal = RecoveryJournalFixture.start(
            authority_id=settings.instance_id,
            authority_kind="network",
            total_bytes=67_108_864,
        )
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for source in registry["authorities"][0]["sources"]:
            source["scopes"] = (
                ["accounting"] if source["role"] == "producer" else ["accounting", "fencing"]
            )
        journal.replace_registry(registry)
        journal.start_custodian()
        container = start_service(
            fixture,
            settings,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            accounting_journal=journal,
            hold_publisher_quota=True,
        )
        request = {
            "commandId": str(uuid4()),
            "networkId": settings.network_id,
            "agentId": fixture.agent_id,
            "principalId": fixture.agent_principal_id,
            "apiBaseUri": "https://private-first-publisher.example.test/",
        }
        competing = request | {
            "commandId": str(uuid4()),
            "agentId": fixture.second_agent_id,
            "principalId": fixture.second_principal_id,
            "apiBaseUri": "https://private-second-publisher.example.test/",
        }
        engine = create_pool(settings.database, 1, control=False)
        try:
            with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=15) as http:
                first = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert first.status_code == 503, first.text
                with engine.begin() as connection:
                    occupied = connection.execute(
                        text("""
                        SELECT principal_id::text,control_bytes,payload_bytes
                        FROM control.publication_usage ORDER BY principal_id
                    """)
                    ).all()
                    assert len(occupied) == 1 and occupied[0][0] == fixture.agent_principal_id
                    assert (
                        connection.execute(
                            text("""
                        SELECT count(*) FROM control.recovery_accounting_changes
                        WHERE terminal_receipt IS NULL
                    """)
                        ).scalar_one()
                        == 2
                    )
                refused = fixture.agent_request(
                    http, settings, "POST", "enrollment", competing, second=True
                )
                assert refused.status_code == 503, refused.text
                with engine.begin() as connection:
                    assert (
                        connection.execute(
                            text("SELECT count(*) FROM control.memberships")
                        ).scalar_one()
                        == 1
                    )
                    assert (
                        connection.execute(
                            text("SELECT count(*) FROM control.publication_usage")
                        ).scalar_one()
                        == 1
                    )
                release_quota_terminal(fixture, container)
                acknowledged = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert acknowledged.status_code == 202, acknowledged.text
                replay = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert replay.json() == acknowledged.json()
                with engine.begin() as connection:
                    assert (
                        connection.execute(
                            text("""
                        SELECT principal_id::text,control_bytes,payload_bytes
                        FROM control.publication_usage ORDER BY principal_id
                    """)
                        ).all()
                        == occupied
                    )
                accepted = fixture.agent_request(
                    http, settings, "POST", "enrollment", competing, second=True
                )
                assert accepted.status_code == 202, accepted.text
        finally:
            engine.dispose()
        fixture.docker("stop", "--time", "1", container)
        # Only this NetworkFixture invocation owns this generated database.
        with fixture.connect() as administrator:
            administrator.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                    sql.Identifier(settings.database.name)
                )
            )
            assert (
                administrator.execute(
                    "SELECT 1 FROM pg_database WHERE datname=%s", (settings.database.name,)
                ).fetchone()
                is None
            )
        retained = read_restore_prefix(journal)
        assert "records" in retained, retained
        terminals = [
            entry["record"]["data"]
            for entry in retained["records"]
            if entry["record"]["phase"] == "commit"
        ]
        publisher_subjects = [
            entry["plan"]["subjectId"]
            for entry in terminals
            if entry["plan"]["operation"] == "publisher_adjustment"
        ]
        assert publisher_subjects == [fixture.agent_principal_id, fixture.second_principal_id]
        assert "private-first-publisher" not in json.dumps(retained)
        assert retained["checkpoint"]["coverageScopes"] == []
    finally:
        fixture.close()
        if journal is not None:
            journal.close()
