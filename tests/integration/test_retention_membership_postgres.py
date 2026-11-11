"""Retain live membership administration independently of private reason history."""

from __future__ import annotations

import os
import platform
import time
from uuid import UUID, uuid4

import pytest
from joserfc.jwk import ECKey

from mycelial.identity import ServiceTokenClient
from mycelial.services.network_client import NetworkClient
from tools.identity_fixture import CLIENT_ID
from tools.network_fixture import NetworkFixture

pytestmark = [
    pytest.mark.acceptance("A19", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RETENTION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires real PostgreSQL/OIDC membership retention qualification",
    ),
]


def test_membership_state_survives_private_reason_expiry_and_cleanup() -> None:
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    try:
        settings = fixture.provision_network().model_copy(update={"history_retention_seconds": 1})
        with fixture.connect(database=settings.database.name) as connection:
            connection.execute(
                "UPDATE control.retention_policy SET history_seconds=1 WHERE singleton"
            )
        fixture.run_network(settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        tokens = ServiceTokenClient(
            CLIENT_ID,
            f"{fixture.issuer}/protocol/openid-connect/token",
            fixture.service_key,
            ECKey.generate_key("P-256"),
            tls=fixture.tls,
        )
        agent = NetworkClient(
            settings.public_origin, UUID(settings.network_id), tokens, tls=fixture.tls
        )
        try:
            agent.enroll(
                UUID(fixture.agent_id),
                UUID(fixture.agent_principal_id),
                "https://agent.example.test/",
                command_id=uuid4(),
            )
            with fixture.admin_login() as login:
                admin = NetworkClient(
                    settings.control_origin, UUID(settings.network_id), login, tls=fixture.tls
                )
                try:
                    approved = admin.approve(
                        UUID(fixture.agent_id), 1, "private-review-explanation", command_id=uuid4()
                    )
                    time.sleep(1.1)
                    before = next(
                        row
                        for row in admin.members()["items"]
                        if row["agentId"] == fixture.agent_id
                    )
                    assert (
                        before["state"] == "approved" and before["revision"] == approved["revision"]
                    )
                    assert before["reasonAvailable"] is False
                    assert before["reasonCode"] == "reason_unavailable"
                    with fixture.connect(database=settings.database.name) as connection:
                        connection.execute(
                            "SELECT * FROM control.cleanup_expired_payloads(64)"
                        ).fetchall()
                    after = next(
                        row
                        for row in admin.members()["items"]
                        if row["agentId"] == fixture.agent_id
                    )
                    assert after == before
                finally:
                    admin.close()
        finally:
            agent.close()
            tokens.close()
    finally:
        fixture.close()
