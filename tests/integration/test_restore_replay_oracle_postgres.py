"""Replay real source changes and compare each control row with the source (ticket 49)."""

from __future__ import annotations

import json
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from tests.integration.test_recovery_consent_postgres import _harness
from tests.integration.test_recovery_delivery_ingest_postgres import (
    EXPIRY_SECONDS,
    _delivery_harness,
    _receive,
    _subscribed_source,
)
from tests.integration.test_recovery_payload_planning_postgres import _setup
from tools.replay_oracle_fixture import ReplayOracle, differences

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_BASELINE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires a fenced source, TLS PostgreSQL and distinct-UID custody",
    ),
]


def test_events_replay_to_the_rows_of_the_source(tmp_path: Path) -> None:
    with _delivery_harness("replay_events") as h:
        source, _ = _subscribed_source(h)
        oracle = ReplayOracle(h.journal, h.source, h.settings, tmp_path)
        routed = _receive(h, source)
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        expired = _receive(h, source, expires_in=EXPIRY_SECONDS)
        time.sleep(EXPIRY_SECONDS + 0.5)
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        waiting = _receive(h, source)
        rows, replayed, _ = oracle.compare()
        assert differences(rows, replayed) == {
            # Custody holds no private sender names and no lease times.
            "inbox": {"claim_generation", "claim_until", "external_id", "source_id", "receipt"},
            # An event that woke a goal is processed, but the new check of the goal has no
            # record. The replay does not invent it, so the goal needs a new check.
            "goal_evaluations": {"-row"},
            "goal_events": {"-row"},
            # The time of the last pressure sample is no recorded change.
            "storage_pressure": {"observed_at"},
        }
        inbox = {
            row["receipt_id"]: (row["state"], row.get("disposition"), row["sequence"])
            for (family, _), row in replayed.items()
            if family == "inbox"
        }
        assert inbox == {
            str(routed): ("processed", None, 1),
            str(expired): ("processed", "expired_content", 2),
            str(waiting): ("pending", None, 3),
        }


def test_goals_and_plans_replay_to_the_rows_of_the_source(tmp_path: Path) -> None:
    with _harness("replay_plans", custody_bytes=67108864, capture_accounting=True) as h:
        first = _setup(h)
        oracle = ReplayOracle(h.journal, h.source, h.settings, tmp_path)
        goal_type = h.call({"operation": "goal_read", "goalId": first})["goalTypeRef"]
        second = str(uuid4())
        body = {"commandId": str(uuid4()), "goalId": second, "goalTypeRef": goal_type}
        assert h.call({"operation": "goal_submit", "body": body})["lifecycle"] == "active"
        artifact = str(uuid4())
        value = {
            "decisionMetadata": {},
            "inputDelivery": {"mode": "inline", "input": {}},
            "constraints": {},
        }
        registered = h.call(
            {
                "operation": "register",
                "contentId": artifact,
                "privateValue": json.dumps(value),
                "classification": "internal",
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
            }
        )
        assert registered.get("readable") is True, registered
        prepare = {"operation": "prepare_step", "stepId": "only", "artifactId": artifact}
        # The first goal keeps a prepared step. The second one releases it and stops.
        for goal in (first, second):
            assert "planId" in h.call({"operation": "plan", "goalId": goal})
            session = h.call(prepare | {"goalId": goal})
            assert session.get("stepId") == "only", session
        assert h.call({"operation": "abandon_step", **session}) == {"released": True}
        revision = h.call({"operation": "goal_read", "goalId": second})["revision"]
        change = {
            "commandId": str(uuid4()),
            "goalId": second,
            "expectedRevision": revision,
            "command": "suspend",
        }
        suspended = h.call({"operation": "goal_change", "goalId": second, "body": change})
        assert suspended["lifecycle"] == "suspended", suspended
        rows, replayed, _ = oracle.compare()
        assert differences(rows, replayed) == {
            "goals": {"record"},
            "plan_runs": {"condition_inputs", "method_refs"},
            "plan_steps": {"artifact_id", "step_id"},
            # A plan body is private, so its retention row does not come back either.
            "retention_bindings": {"-row"},
            # A repeated goal command conflicts with the restored goal or its revision.
            "commands": {"-row"},
            "storage_pressure": {"observed_at"},
        }
        missing = {}
        for key, row in rows.items():
            if key[0] == "goals":
                restored = replayed[key]["record"]
                missing[row["goal_id"]] = row["record"].keys() - restored.keys()
                # Every held fact is equal: budget, revision, lifecycle and clocks.
                assert restored == {name: row["record"][name] for name in restored}
        assert missing == {
            first: {"currentPlanRef"},
            # Custody first saw this goal after the baseline, so it has no public settings.
            second: {
                "currentPlanRef",
                "goalTypeRef",
                "priority",
                "satisfactionCheckRefs",
                "terminalFailureCheckRefs",
            },
        }
        steps = [row["released"] for (family, _), row in replayed.items() if family == "plan_steps"]
        assert sorted(steps) == [False, True]
