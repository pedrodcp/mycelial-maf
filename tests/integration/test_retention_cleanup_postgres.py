"""Qualify bounded cleanup and truthful owner reports through installed public seams."""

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
from tests.integration.pages import every_page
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


def test_expired_content_cleanup_reports_logical_removal_without_physical_erasure_claims(
    retained_owner: Environment,
) -> None:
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
        item["recordKey"] == str(artifact) and not item["removalBlocked"]
        for item in preview["items"]
    )
    assert all("value" not in item and "data" not in item for item in preview["items"])
    client = RetentionClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        status = client.status()
        assert not status["requiresApproval"] and status["cleaned"] >= 1
        assert status["state"] == "healthy"
        reports = client.reports()["items"]
        report = next(
            item for item in reports if item["artifactRef"]["artifactId"] == str(artifact)
        )
        assert report["localContent"] == "deleted"
        assert report["backups"] == "unknown" and report["remoteCopies"] == "not_sent"
        assert report["reasonCode"] == "logical_local_removal"
        shown = client.read(UUID(report["reportId"]))
        assert shown["reportId"] == report["reportId"]
        assert shown["artifactRef"] == report["artifactRef"]
        assert shown["localContent"] == "deleted"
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


def test_maintenance_progress_and_owner_pagination_reach_later_candidates(
    retained_owner: Environment,
) -> None:
    import base64
    import json

    import rfc8785
    from sqlalchemy import text

    from mycelial.services.wire import PageRequest

    e = retained_owner
    prefix = uuid4().hex
    keys = {f"{prefix}-{index:03}" for index in range(64)}
    # Synthetic legacy quarantine is provisioned by the operator; assertions use
    # only the public maintenance/owner inspection boundaries.
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.retention_quarantine(kind,record_key,reason) "
                "VALUES ('aaa_cursor',:key,'unbound_legacy_content')"
            ),
            [{"key": key} for key in keys],
        )
    artifact, second = uuid4(), uuid4()
    for value in (artifact, second):
        OriginStore(e.store.store).register_original(
            e.identity,
            value,
            b"later-private-value",
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(seconds=1),
            allow_minimal_control=True,
        )
    time.sleep(1.1)
    # The same sorted first64 can never be the only records observed. A restart
    # borrows the durable cursor and eventually reaches the later content row.
    observed: set[tuple[str, str]] = set()
    for _ in range(5):
        batch = RetentionStore(e.store.store).poll()
        observed.update((item["kind"], item["recordKey"]) for item in batch["items"])
    assert {("aaa_cursor", key) for key in keys} <= observed
    client = RetentionClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        page = client.preview(PageRequest(25))
        assert "nextCursor" in page
        first_cursor = page["nextCursor"]
        seen: list[tuple[str, str]] = []
        for _ in range(8):
            seen.extend((item["kind"], item["recordKey"]) for item in page["items"])
            if "nextCursor" not in page:
                break
            page = client.preview(PageRequest(25, page["nextCursor"]))
        else:
            pytest.fail("bounded preview pagination did not finish")
        assert len(seen) == len(set(seen))
        assert {("aaa_cursor", key) for key in keys} <= set(seen)
        assert ("registered_content", str(artifact)) not in seen
        reports = client.reports(PageRequest(100))["items"]
        listed = every_page(client.reports)
        assert len({row["reportId"] for row in listed}) == len(listed)
        assert {str(artifact), str(second)} <= {
            row["artifactRef"]["artifactId"] for row in listed if "artifactRef" in row
        }
        report = next(
            item for item in reports if item["artifactRef"]["artifactId"] == str(artifact)
        )
        assert report["localContent"] == "deleted"
        status = client.status()
        assert status["cleaned"] >= 1 and not status["requiresApproval"]
        assert "pendingTruncated" in status
        raw = base64.urlsafe_b64decode(first_cursor + "=" * (-len(first_cursor) % 4))
        value = json.loads(raw)
        value[2] = "A" * 43
        forged = base64.urlsafe_b64encode(rfc8785.dumps(value)).rstrip(b"=").decode("ascii")
        with pytest.raises(ServiceFault, match="invalid_request"):
            client.preview(PageRequest(25, forged))
        with pytest.raises(ServiceFault, match="invalid_request"):
            client.preview(PageRequest(65))
    finally:
        client.close()
