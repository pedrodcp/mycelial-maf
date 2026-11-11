"""Qualify non-destructive owner retention preview while cleanup is blocked."""

from __future__ import annotations

import os
import platform
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from mycelial.services.origins import OriginStore
from mycelial.services.retention import RetentionStore
from mycelial.services.retention_client import RetentionClient
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_retention_postgres import retained_owner

__all__ = ["environment", "retained_owner"]
pytestmark = [
    pytest.mark.acceptance("A19", "A71", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RETENTION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL retention metadata qualification",
    ),
]


def test_expired_content_preview_never_claims_approved_cleanup(retained_owner: Environment) -> None:
    e = retained_owner
    origins = OriginStore(e.store.store)
    artifact = uuid4()
    stored = origins.register_original(
        e.identity,
        artifact,
        b"retained-private-value",
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(seconds=1),
        allow_minimal_control=True,
    )
    bound = datetime.fromisoformat(stored.retention["deleteBy"])
    time.sleep(1.1)
    with pytest.raises(ServiceFault, match="content_expired"):
        origins.read(e.identity, artifact)
    retention = RetentionStore(e.store.store)
    preview = retention.poll()
    assert any(
        item["recordKey"] == str(artifact) and item["removalBlocked"] for item in preview["items"]
    )
    assert all("value" not in item and "data" not in item for item in preview["items"])
    client = RetentionClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        status = client.status()
        assert status["requiresApproval"] and status["cleaned"] == 0
        assert status["state"] != "healthy"
        reports = client.reports()["items"]
        report = next(
            item for item in reports if item["artifactRef"]["artifactId"] == str(artifact)
        )
        assert report["localContent"] == "present"
        assert report["backups"] == "unknown" and report["remoteCopies"] == "not_sent"
        assert report["reasonCode"] == "cleanup_approval_required"
        assert client.read(UUID(report["reportId"])) == report
    finally:
        client.close()
    restarted = RetentionLedger(e.store.store)
    with e.pools.ordinary.begin() as connection:
        assert restarted.bound(connection, artifact) == bound


def test_owner_denials_and_preview_binding(retained_owner: Environment) -> None:
    e = retained_owner
    retention = RetentionStore(e.store.store)
    wrong = replace(e.identity, principal_id=uuid4())
    with pytest.raises(ServiceFault):
        retention.status(wrong)
    with pytest.raises(ServiceFault):
        retention.preview(wrong)
    with pytest.raises(ServiceFault):
        retention.read(wrong, uuid4())
    client = RetentionClient(e.settings.control_origin, uuid4(), e.session, tls=e.fixture.tls)
    try:
        with pytest.raises(ServiceFault):
            client.preview()
    finally:
        client.close()
