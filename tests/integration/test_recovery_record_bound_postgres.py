"""Exercise installed command first bounds and mandatory safety during capture failure."""

from __future__ import annotations

import json
import os
import platform
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _harness
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RECORD_BOUND_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed SDK, actual PostgreSQL, and separate custody",
    ),
]


def _command(*, safety: bool = False) -> dict[str, Any]:
    return {
        "operation": "command_result",
        "command": {"commandId": str(uuid4()), "expectedRevision": 0},
        "privateValue": "private-result-" + uuid4().hex,
        "safety": safety,
    }


@pytest.mark.parametrize("safety", [False, True])
def test_command_first_clock_retry_publication_and_source_loss(safety: bool) -> None:
    with _harness("record_command_loss", captured_policy=False) as h:
        request = _command(safety=safety)
        accepted = h.call(request)
        assert accepted == {"value": request["privateValue"]}, accepted
        before = h.records()
        with h.operator.begin() as connection:
            first = connection.execute(
                text("SELECT bound_plan,completion FROM control.recovery_retention_records")
            ).one()
            assert first.completion["boundPlan"] == first.bound_plan
            assert (
                connection.execute(
                    text("SELECT cleaned FROM control.retention_health WHERE singleton")
                ).scalar_one()
                == 1
            )
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(h.call, [request, request]))
        assert results == [accepted, accepted]
        assert h.records() == before
        assert request["privateValue"] not in json.dumps(before)
        changed = dict(request, command=dict(request["command"], expectedRevision=1))
        assert h.call(changed) == {"error": "conflict", "status": 409}
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert restored["records"] == before
        assert restored["checkpoint"]["coverageScopes"] == []


def test_command_sql_abort_interrupted_publication_and_omitted_profile() -> None:
    with _harness("record_command_faults", captured_policy=False) as h:
        request = _command()
        with h.operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.abort_command_fixture() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
                CREATE TRIGGER abort_command_fixture BEFORE INSERT ON payload.command_results
                    FOR EACH ROW EXECUTE FUNCTION control.abort_command_fixture();
            """)
            )
        assert h.call(request).get("status") == 503
        before = h.records()
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT cleaned FROM control.retention_health WHERE singleton")
                ).scalar_one()
                == 0
            )
            connection.execute(
                text("DROP TRIGGER abort_command_fixture ON payload.command_results")
            )
        assert h.call(request | {"interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        assert h.records() == before
        assert h.call(request | {"omitProfile": True}).get("status") == 503
        assert h.call(request) == {"value": request["privateValue"]}
        after = h.records()
        assert after[:-1] == before
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT cleaned FROM control.retention_health WHERE singleton")
                ).scalar_one()
                == 1
            )


@pytest.mark.parametrize("fault", ["custody", "quota", "profile"])
def test_safety_control_commits_without_private_ack_when_capture_fails(fault: str) -> None:
    with _harness("record_safety_failure", captured_policy=False) as h:
        request = _command(safety=True)
        if fault == "custody":
            h.journal.pause_custodian()
        elif fault == "quota":
            with h.operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.storage_usage SET control_bytes=134217728 WHERE singleton")
                )
        else:
            # Enroll an ordinary command first, then remove its installed profile.
            assert "error" not in h.call(_command())
            request["command"]["expectedRevision"] = 1
            request["omitProfile"] = True
        try:
            result = h.call(request)
        finally:
            if fault == "custody":
                h.journal.resume_custodian()
        assert result == {"error": "journal_capture_pending", "status": 503}, result
        with h.operator.begin() as connection:
            state = connection.execute(
                text("SELECT cleaned,capture_gap FROM control.retention_health WHERE singleton")
            ).one()
            assert state.capture_gap is True
            assert state.cleaned == (2 if fault == "profile" else 1)
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.safety_command_results")
                ).scalar_one()
                == 0
            )
        fresh = _command()
        fresh["command"]["expectedRevision"] = state.cleaned
        assert h.call(fresh).get("status") == 503
        assert h.call(request).get("status") == 409
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT cleaned FROM control.retention_health WHERE singleton")
                ).scalar_one()
                == state.cleaned
            )


def test_safety_acknowledgement_sql_failure_preserves_the_single_control_mutation() -> None:
    with _harness("record_safety_ack_sql", captured_policy=False) as h:
        request = _command(safety=True)
        with h.operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.abort_safety_ack_fixture() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
                CREATE TRIGGER abort_safety_ack_fixture BEFORE INSERT
                    ON payload.safety_command_results
                    FOR EACH ROW EXECUTE FUNCTION control.abort_safety_ack_fixture();
            """)
            )
        assert h.call(request) == {"error": "journal_capture_pending", "status": 503}
        with h.operator.begin() as connection:
            state = connection.execute(
                text("SELECT cleaned,capture_gap FROM control.retention_health WHERE singleton")
            ).one()
            assert state.cleaned == 1 and state.capture_gap is True
            assert (
                connection.execute(
                    text("SELECT count(*) FROM payload.safety_command_results")
                ).scalar_one()
                == 0
            )
