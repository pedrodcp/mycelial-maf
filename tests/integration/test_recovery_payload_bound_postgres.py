"""Capture actual owner observation, validation, and performance payload first bounds."""

from __future__ import annotations

import json
import os
import platform
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from tests.integration.record_removal_fixtures import erase_captured_records
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_PAYLOAD_BOUND_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed payload SDK, TLS PostgreSQL, and independent custody",
    ),
]

OWNERS = ("observation", "validation", "performance")
TABLES = {
    "observation": "control.observations",
    "validation": "payload.result_validations",
    "performance": "control.performance_samples",
}


def _request(h: _Harness, kind: str) -> dict[str, Any]:
    now = datetime.now(UTC)
    content = uuid4()
    with h.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:records:read') WHERE principal_id=:id"
            ),
            {"id": h.principal},
        )
    assert "error" not in h.call(
        {
            "operation": "register",
            "contentId": str(content),
            "privateValue": "42",
            "classification": "internal",
            "contentClass": "input",
            "allowControl": True,
            "deleteBy": (now + timedelta(minutes=5)).isoformat(),
        }
    )
    agent = h.settings.instance_id
    return {
        "operation": {
            "observation": "record_observation",
            "validation": "pin_validation",
            "performance": "record_performance",
        }[kind],
        "recordId": str(uuid4()),
        "contentId": str(content),
        "privateLabel": "private-" + uuid4().hex,
        "observedAt": now.isoformat(),
        "deleteBy": (now + timedelta(minutes=4)).isoformat(),
        "context": {
            "kind": "goal",
            "goalRef": {"agentId": agent, "goalId": str(uuid4())},
        },
        "taskRef": {"agentId": agent, "taskId": str(uuid4())},
        "contractRef": {
            "providerAgentId": agent,
            "name": "finite-payload",
            "version": "1",
            "sha256": "a" * 64,
        },
    }


@pytest.mark.parametrize("kind", OWNERS)
def test_owner_payload_first_clock_concurrent_retry_and_source_loss(kind: str) -> None:
    with _harness("payload_" + kind) as h:
        request = _request(h, kind)
        result = h.call(request)
        assert "error" not in result, result
        before = h.records()
        with ThreadPoolExecutor(max_workers=2) as executor:
            repeated = list(executor.map(h.call, [request, request]))
        assert repeated == [result, result]
        assert h.records() == before
        assert request["privateLabel"] not in json.dumps(before)
        with h.operator.begin() as connection:
            first = connection.execute(
                text(
                    "SELECT bound_plan,completion FROM "
                    "control.recovery_retention_records WHERE record_kind=:kind"
                ),
                {"kind": kind},
            ).one()
            assert first.completion["boundPlan"] == first.bound_plan
        if (
            kind != "observation"
            and os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1"
        ):
            before = erase_captured_records(
                h.journal, h.volume, h.operator, principal=str(h.principal), expected={kind}
            )
        h.operator.dispose()
        h.source.destroy_database_volume()
        assert read_restore_prefix(h.journal)["records"] == before


@pytest.mark.parametrize("kind", OWNERS)
def test_owner_payload_sql_abort_outage_and_publication_retry_keep_first_bound(kind: str) -> None:
    with _harness("payload_fault_" + kind) as h:
        request = _request(h, kind)
        h.journal.pause_custodian()
        try:
            assert h.call(request).get("status") == 503
        finally:
            h.journal.resume_custodian()
        with h.operator.begin() as connection:
            first = connection.execute(
                text(
                    "SELECT bound_plan FROM control.recovery_retention_records "
                    "WHERE record_kind=:kind"
                ),
                {"kind": kind},
            ).scalar_one()
            # The table comes only from this fixed fixture catalogue.
            connection.execute(
                text(
                    "CREATE FUNCTION control.abort_payload_fixture() RETURNS trigger "
                    "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$; "
                    f"CREATE TRIGGER abort_payload_fixture BEFORE INSERT ON {TABLES[kind]} "
                    "FOR EACH ROW EXECUTE FUNCTION control.abort_payload_fixture();"
                )
            )
        assert h.call(request).get("status") == 503
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(f"SELECT count(*) FROM {TABLES[kind]}")  # noqa: S608 - fixed fixture catalogue
                ).scalar_one()
                == 0
            )
            connection.execute(text(f"DROP TRIGGER abort_payload_fixture ON {TABLES[kind]}"))
        assert h.call(request | {"interruptBeforeTerminal": True, "interruptKind": kind}) == {
            "interruptedBeforeTerminal": True
        }
        result = h.call(request)
        assert "error" not in result, result
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT bound_plan FROM control.recovery_retention_records "
                        "WHERE record_kind=:kind"
                    ),
                    {"kind": kind},
                ).scalar_one()
                == first
            )
        assert h.call(request | {"omitProfile": True}).get("status") == 503
