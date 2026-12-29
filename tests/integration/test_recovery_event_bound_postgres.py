"""Exercise operator event-schema capture without runtime producer impersonation."""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from tests.integration.record_removal_fixtures import all_records, erase_captured_records
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tools.recovery_event_fixture import event_configuration_actor, event_configuration_call
from tools.recovery_floor_fixture import retention_operator_profile
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_EVENT_BOUND_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed event operator, TLS PG, and separate producer custody",
    ),
]


@contextmanager
def _event_harness(name: str, *, captured_policy: bool = True) -> Iterator[_Harness]:
    """Provision the event permission explicitly; default capture fixtures lack it."""
    with _harness(name, captured_policy=captured_policy) as harness:
        with harness.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET "
                    "scopes=array_append(scopes,'owner:event:publish') "
                    "WHERE principal_id=:id"
                ),
                {"id": harness.principal},
            )
        yield harness


def _request(principal: str) -> dict[str, Any]:
    return {
        "principalId": principal,
        "sourceId": "private-event-source-" + uuid4().hex,
        "typeName": "changed",
        "typeVersion": "1",
        "payloadSchema": {"enum": ["private-event-schema-" + uuid4().hex]},
    }


def _read(request: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in request.items() if key != "payloadSchema"} | {
        "operation": "read_event_configuration"
    }


def test_event_first_clock_and_private_hashes_survive_actual_source_loss() -> None:
    with (
        _event_harness("event_bound_loss") as h,
        retention_operator_profile(
            h.journal,
            h.settings,
            h.migrator,
        ) as (volume, service),
    ):
        request = _request(str(h.principal))
        result = event_configuration_call(h.journal, volume, request)
        assert result.get("registered") is True, result
        before = h.records()
        assert event_configuration_call(h.journal, volume, request) == result
        assert h.records() == before
        assert h.call(_read(request)) == {"usable": True}
        with h.operator.begin() as connection:
            plan, collected, original = connection.execute(
                text(
                    "SELECT c.bound_plan,r.collected_at,r.original_delete_by "
                    "FROM control.recovery_retention_records c "
                    "JOIN control.event_source_retention r "
                    "ON r.body_id=c.record_id WHERE r.body_id=CAST(:id AS uuid)"
                ),
                {"id": result["bodyId"]},
            ).one()
        assert datetime.fromisoformat(plan["collectedAt"]) == collected
        assert datetime.fromisoformat(plan["originalDeleteBy"]) == original
        terminal = before[-1]["record"]
        assert terminal["producerServiceId"] == service
        assert request["payloadSchema"]["enum"][0] not in json.dumps(before)
        assert request["sourceId"] not in json.dumps(before)
        if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
            erase_captured_records(
                h.journal,
                h.volume,
                h.operator,
                principal=str(h.principal),
                expected={"configuration_body", "command_result"},
            )
            published = event_configuration_call(
                h.journal, volume, request | {"operation": "publish_removals"}
            )
            assert published == {"pending": False}, published
            before = all_records(h.journal)
            removed = [
                entry["record"]
                for entry in before
                if entry["record"]["data"].get("kind") == "record_local_removed"
                and entry["record"]["data"]["removalPlan"]["firstBoundPlan"]["recordRef"][
                    "recordKind"
                ]
                == "event_configuration"
            ]
            assert len(removed) == 1 and removed[0]["producerServiceId"] == service
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert "error" not in restored, restored
        assert restored["records"] == before
        assert restored["checkpoint"]["coverageScopes"] == []


def test_interrupted_event_requires_operator_publication_and_blocks_runtime_impersonation() -> None:
    with (
        _event_harness("event_bound_publication") as h,
        retention_operator_profile(
            h.journal,
            h.settings,
            h.migrator,
        ) as (volume, _service),
    ):
        request = _request(str(h.principal))
        assert event_configuration_call(
            h.journal, volume, request | {"interruptBeforeTerminal": True}
        ) == {"interruptedBeforeTerminal": True}
        assert h.call(_read(request)) == {"error": "journal_capture_pending", "status": 503}
        assert h.call({"operation": "publish_first_bounds"}) == {"pending": True}
        with h.operator.begin() as connection:
            intent, completion = connection.execute(
                text(
                    "SELECT intent_receipt,completion FROM control.recovery_retention_records "
                    "WHERE record_kind='event_configuration'"
                )
            ).one()
        assert (
            h.call(
                {"operation": "commit_first_bound", "receipt": intent, "completion": completion}
            ).get("status")
            == 403
        )
        before = h.records()
        assert event_configuration_call(h.journal, volume, request).get("registered") is True
        assert h.call(_read(request)) == {"usable": True}
        assert h.records()[:-1] == before
        assert h.call(_read(request) | {"omitProfile": True}).get("status") == 503
        assert event_configuration_call(
            h.journal, volume, _request(str(h.principal)) | {"operation": "uncaptured_sql"}
        ) == {"refused": True}


def _first_bounds(entries: list[dict[str, Any]], phase: str) -> list[dict[str, Any]]:
    """Return each event configuration bound that custody holds in one phase."""
    return [
        entry["record"]["data"]["boundPlan"]
        for entry in entries
        if entry["record"]["phase"] == phase
        and entry["record"]["data"]["kind"].startswith("first_retention_bound")
        and entry["record"]["data"]["boundPlan"]["recordRef"]["recordKind"] == "event_configuration"
    ]


def test_event_sql_abort_and_concurrency_keep_first_proposal() -> None:
    with (
        _event_harness("event_bound_abort") as h,
        retention_operator_profile(
            h.journal,
            h.settings,
            h.migrator,
        ) as (volume, _service),
    ):
        request = _request(str(h.principal))
        with h.operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.abort_event_bound_fixture() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
                CREATE TRIGGER abort_event_bound_fixture BEFORE INSERT ON control.event_sources
                FOR EACH ROW EXECUTE FUNCTION control.abort_event_bound_fixture();
            """)
            )
        assert event_configuration_call(h.journal, volume, request).get("status") == 503
        before = h.records()
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.event_sources")).scalar_one()
                == 0
            )
            connection.execute(
                text("DROP TRIGGER abort_event_bound_fixture ON control.event_sources")
            )
        changed = request | {"payloadSchema": {"enum": ["changed-private-schema"]}}
        assert event_configuration_call(h.journal, volume, changed).get("status") == 409
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(
                executor.map(
                    lambda value: event_configuration_call(h.journal, volume, value),
                    [request, request],
                )
            )
        assert all(result.get("registered") for result in results), results
        assert results[0] == results[1]
        after = h.records()
        assert after[: len(before)] == before
        proposed = _first_bounds(before, "intent")
        assert proposed and _first_bounds(after, "intent") == proposed
        assert _first_bounds(after, "commit") == proposed


def test_event_outage_quota_omission_and_unknown_principal_cannot_admit_schema() -> None:
    with (
        _event_harness("event_bound_outage") as h,
        retention_operator_profile(
            h.journal,
            h.settings,
            h.migrator,
        ) as (volume, _service),
    ):
        request = _request(str(h.principal))
        before = h.records()
        assert (
            event_configuration_call(h.journal, volume, _request(str(uuid4()))).get("status") == 403
        )
        assert h.records() == before
        assert (
            event_configuration_call(h.journal, volume, request | {"omitProfile": True}).get(
                "status"
            )
            == 503
        )
        h.journal.pause_custodian()
        try:
            assert event_configuration_call(h.journal, volume, request).get("status") == 503
        finally:
            h.journal.resume_custodian()
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.event_sources")).scalar_one()
                == 0
            )
            plan = connection.execute(
                text(
                    "SELECT bound_plan FROM control.recovery_retention_records "
                    "WHERE record_kind='event_configuration'"
                )
            ).scalar_one()
        assert event_configuration_call(h.journal, volume, request).get("registered") is True
        assert h.records()[-1]["record"]["data"]["boundPlan"] == plan
        with h.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=134217728 WHERE singleton")
            )
        refused = event_configuration_call(h.journal, volume, _request(str(h.principal)))
        assert refused.get("status") in {429, 503}, refused
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.event_sources")).scalar_one()
                == 1
            )


def test_event_policy_decrease_denies_use_without_restarting_first_clock() -> None:
    with (
        _event_harness("event_bound_expiry") as h,
        retention_operator_profile(
            h.journal,
            h.settings,
            h.migrator,
        ) as (volume, _service),
    ):
        request = _request(str(h.principal))
        result = event_configuration_call(h.journal, volume, request)
        assert result.get("registered") is True
        before = h.records()
        with h.operator.begin() as connection:
            collected, original = connection.execute(
                text("SELECT collected_at,original_delete_by FROM control.event_source_retention")
            ).one()
            connection.execute(
                text("UPDATE control.retention_policy SET configuration_seconds=1 WHERE singleton")
            )
        remaining = (collected + timedelta(seconds=1) - datetime.now(UTC)).total_seconds()
        if remaining > 0:
            time.sleep(remaining + 0.02)
        assert datetime.now(UTC) >= collected + timedelta(seconds=1)
        h.journal.pause_custodian()
        try:
            assert h.call(_read(request)).get("status") == 410
            assert event_configuration_call(h.journal, volume, request).get("status") == 410
        finally:
            h.journal.resume_custodian()
        assert h.records() == before
        with h.operator.begin() as connection:
            assert connection.execute(
                text("SELECT collected_at,original_delete_by FROM control.event_source_retention")
            ).one() == (collected, original)


def test_event_operator_rejects_enrolled_runtime_producer_even_with_migrator_sql() -> None:
    from tools.recovery_capture_fixture import source_profile
    from tools.recovery_collection_fixture import collection_call

    with _event_harness("event_bound_runtime_profile") as h:
        before = h.records()
        request = _request(str(h.principal)) | {"operation": "register_event_configuration"}
        # This fault actor deliberately combines privileged SQL with the actual
        # runtime UID/profile. Ordinary runtime actors never receive that SQL credential.
        with source_profile(
            h.journal, h.settings.model_copy(update={"database": h.migrator})
        ) as volume:
            result = collection_call(h.journal, volume, request)
        assert result == {"error": "journal_identity_mismatch", "status": 403}
        assert h.records() == before
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM control.event_sources")).scalar_one()
                == 0
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.recovery_retention_enrollment "
                        "WHERE record_kind='event_configuration'"
                    )
                ).scalar_one()
                == 0
            )
        with retention_operator_profile(h.journal, h.settings, h.migrator) as (volume, _service):
            assert event_configuration_call(h.journal, volume, request).get("registered") is True


def test_unprofiled_event_first_enrollment_race_cannot_acknowledge_pending_capture() -> None:
    with (
        _event_harness("event_bound_enrollment_race", captured_policy=False) as h,
        retention_operator_profile(h.journal, h.settings, h.migrator) as (volume, _service),
    ):
        request = _request(str(h.principal))
        with event_configuration_actor(
            h.journal,
            volume,
            request
            | {
                "omitProfile": True,
                "pauseAfterLegacyPrepare": True,
            },
        ) as actor:
            assert actor.process.stdout is not None
            assert json.loads(actor.process.stdout.readline()) == {"preparedLegacy": True}
            assert event_configuration_call(
                h.journal, volume, request | {"interruptBeforeTerminal": True}
            ) == {"interruptedBeforeTerminal": True}
            before = h.records()
            h.journal._run("kill", "--signal", "CONT", actor.name)
            output, errors = actor.process.communicate(timeout=20)
            assert actor.process.returncode in {0, 7}, errors
            result = json.loads(output)
            assert result == {"error": "journal_profile_required", "status": 503}
            assert h.records() == before
        assert event_configuration_call(h.journal, volume, request).get("registered") is True
        assert h.call(_read(request)) == {"usable": True}


def test_concurrent_different_event_schemas_have_one_first_proposal_and_winner() -> None:
    with (
        _event_harness("event_bound_conflicting_race") as h,
        retention_operator_profile(h.journal, h.settings, h.migrator) as (volume, _service),
    ):
        request = _request(str(h.principal))
        changed = request | {"payloadSchema": {"enum": ["conflicting-private-schema"]}}
        requests = [request, changed]
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(
                executor.map(
                    lambda value: event_configuration_call(h.journal, volume, value), requests
                )
            )
        winners = [index for index, result in enumerate(results) if result.get("registered")]
        assert len(winners) == 1, results
        assert results[1 - winners[0]].get("status") == 409, results
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT payload_schema FROM control.event_sources")
                ).scalar_one()
                == requests[winners[0]]["payloadSchema"]
            )
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.recovery_retention_records "
                        "WHERE record_kind='event_configuration'"
                    )
                ).scalar_one()
                == 1
            )
