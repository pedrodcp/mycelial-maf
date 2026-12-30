"""Guard direct requester sends through the installed service (ticket 48 Q1, Q2, Q5, X4, X5).

Runs only with ``MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1`` on Linux, against the
same installed requester, OAuth peers, TLS PostgreSQL and custody topology as
``test_recovery_child_requester_postgres.py``. The requester SDK runs in the
bounded driver container of ``tools.recovery_requester_fixture``. This module
adds one fixed probe to that driver's source: every ``work.request`` that
leaves is reported on stderr as ``DELIVERY_SENT <messageId>``, and with
``loseDeliveryReply`` the 202 reply is discarded after the provider recorded
the message (a lost reply). Callers cannot supply code; the probe only wraps
the installed ``WorkClient.deliver``.

Matrix decision 18 keeps the ticket 45 A8 / ticket 46 N1 fail-closed rule: a
claimed but unsent request is never resent, and a missing receipt never proves
non-delivery.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import Engine, text

import tools.recovery_requester_fixture as requester_fixture
from mycelial.services.retention_client import RetentionClient
from tests.integration.test_recovery_history_work_postgres import CAPTURED, _setup
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tools.recovery_requester_fixture import requester_call
from tools.replay_oracle_fixture import ReplayOracle
from tools.service_fixture import ServiceFixture, start_service

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_DELIVERY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed requester, real OAuth peers, TLS PostgreSQL, and custody",
    ),
]

_ANCHOR = "settings=load_settings(Path('/service/service.toml'))\n"
# Fixed probe source; it runs inside the bounded driver as the service UID.
_PROBE = """_deliver=WorkClient.deliver
def _probe(client,message,*,disclosure_receipt=None):
    print('DELIVERY_SENT '+str(message['messageId']),file=sys.stderr,flush=True)
    receipt=_deliver(client,message,disclosure_receipt=disclosure_receipt)
    if value.get('loseDeliveryReply'):
        raise ServiceFault('temporarily_unavailable')
    return receipt
WorkClient.deliver=_probe
"""

_CLAIMS = """
    SELECT capsule->'plan'->>'operation', terminal_receipt IS NOT NULL
    FROM control.recovery_child_changes
    WHERE family='work_attempts' AND subject=:action
      AND capsule->'plan'->>'operation'='dispatch_claimed'
"""


def _probed(
    monkeypatch: pytest.MonkeyPatch,
    fixture: ServiceFixture,
    container: str,
    request: dict[str, Any],
) -> tuple[dict[str, Any], list[str]]:
    """Run the requester driver with the delivery probe; return its result and sends."""
    source = requester_fixture._SOURCE
    assert source.count(_ANCHOR) == 1
    output: list[str] = []
    run = subprocess.run

    def recorded(*args: Any, **kwargs: Any) -> Any:
        result = run(*args, **kwargs)
        if isinstance(result.stderr, str):
            output.append(result.stderr)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(requester_fixture, "_SOURCE", source.replace(_ANCHOR, _ANCHOR + _PROBE))
        patch.setattr(subprocess, "run", recorded)
        result = requester_call(fixture, container, request)
    sent = [
        line.split(" ", 1)[1]
        for text_block in output
        for line in text_block.splitlines()
        if line.startswith("DELIVERY_SENT ") and len(line) <= 64
    ]
    return result, sent


def _attempt(engine: Engine, operation: str) -> tuple[UUID, str, dict[str, Any]]:
    """Return the action ID, request message ID and control record of one operation."""
    with engine.begin() as connection:
        row = connection.execute(
            text(
                "SELECT a.action_id, p.message->>'messageId', a.record "
                "FROM control.work_attempts a JOIN payload.work_attempts p USING(action_id) "
                "WHERE a.operation_id=:operation"
            ),
            {"operation": operation},
        ).one()
    return row[0], row[1], dict(row[2])


def _received(engine: Engine, message: str) -> int:
    """Count the provider's inbox receipts for one message identity."""
    with engine.begin() as connection:
        return int(
            connection.execute(
                text(
                    "SELECT count(*) FROM control.inbox "
                    "WHERE channel='message' AND external_id=:message"
                ),
                {"message": message},
            ).scalar_one()
        )


def _disclosure(engine: Engine, action: UUID) -> tuple[str, str | None, bool]:
    with engine.begin() as connection:
        row = connection.execute(
            text(
                "SELECT state, outcome, claim_id IS NOT NULL FROM control.disclosure_sends "
                "WHERE action_id=:action"
            ),
            {"action": action},
        ).one()
    return row[0], row[1], row[2]


def _claims(engine: Engine, action: UUID) -> list[tuple[str, bool]]:
    with engine.begin() as connection:
        rows = connection.execute(text(_CLAIMS), {"action": action}).all()
    return [(row[0], row[1]) for row in rows]


@pytest.mark.parametrize("authority_environment", ["delivery_requester_lost_reply"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_lost_request_reply_leaves_one_spent_send_and_restart_never_resends(
    monkeypatch: pytest.MonkeyPatch, work_environment: WorkEnvironment
) -> None:
    """Q1 N/R, Q2, Q5, X5: a lost 202 reply stays unknown; only the decision resolves it."""
    e = work_environment
    base = e.disclosure.case[0]
    request = _setup(e)
    first, sent = _probed(
        monkeypatch,
        base.fixture,
        base.service_container,
        request | {"loseDeliveryReply": True, "once": True},
    )
    assert "error" not in first, first
    action, message, record = _attempt(base.operator, request["operationId"])
    # The request left once, after N1's terminal; the provider recorded it (V2).
    assert sent == [message]
    assert _claims(base.operator, action) == [("dispatch_claimed", True)]
    assert _received(e.operator, message) == 1
    assert "claimId" in record and record.get("attemptCharged") is True
    # Q2: the local transport outcome is unknown, never "not sent".
    assert _disclosure(base.operator, action) == ("uncertain", "unknown", True)
    # Restart: a new driver process advances the same operation to the provider's decision.
    accepted, resent = _probed(
        monkeypatch, base.fixture, base.service_container, request | {"advance": True}
    )
    assert accepted.get("state") == "accepted", accepted
    assert resent == []
    assert _claims(base.operator, action) == [("dispatch_claimed", True)]
    assert _received(e.operator, message) == 1
    # Q5: acceptance came from the provider's decision; the send evidence is unchanged.
    assert _disclosure(base.operator, action) == ("uncertain", "unknown", True)


@pytest.mark.parametrize("authority_environment", ["delivery_requester_unsent"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_claimed_but_unsent_request_is_never_resent_after_restart(
    monkeypatch: pytest.MonkeyPatch, work_environment: WorkEnvironment
) -> None:
    """Q1 S, X4, decision 18: a spent claim whose send never happened stays unsent."""
    e = work_environment
    base = e.disclosure.case[0]
    request = _setup(e)
    fault = {"point": "exit_before_publication", "operation": "dispatch_claimed"}
    exited, sent = _probed(
        monkeypatch,
        base.fixture,
        base.service_container,
        request | {"fault": fault, "once": True},
    )
    assert exited.get("exitCode") == 8, exited
    assert sent == []
    action, message, record = _attempt(base.operator, request["operationId"])
    # The source ended after the claim committed and before its terminal. The
    # live service's publication poll may already have published the retained
    # claim (historical publication only), so only its single existence is fixed.
    assert record["state"] == "uncertain" and "claimId" in record
    assert [operation for operation, _ in _claims(base.operator, action)] == ["dispatch_claimed"]
    assert _received(e.operator, message) == 0
    for _ in range(2):
        resumed, resent = _probed(
            monkeypatch,
            base.fixture,
            base.service_container,
            request | {"advance": True, "once": True},
        )
        # The resume publishes N1, but the claimed attempt is never dispatched.
        assert resumed.get("state") == "uncertain", resumed
        assert resent == []
    assert _claims(base.operator, action) == [("dispatch_claimed", True)]
    assert _received(e.operator, message) == 0
    _, _, record = _attempt(base.operator, request["operationId"])
    assert record["state"] == "uncertain" and record.get("attemptCharged") is True
    # The disclosure was prepared before the claim but never claimed or sent.
    state, outcome, claimed = _disclosure(base.operator, action)
    assert (state, outcome, claimed) == ("prepared", None, False)


@pytest.mark.parametrize("authority_environment", ["delivery_requester_report"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_deletion_report_counts_an_unknown_send_as_a_possible_remote_copy(
    monkeypatch: pytest.MonkeyPatch, work_environment: WorkEnvironment
) -> None:
    """Q2/X5: the owner reads that a copy can exist, although no answer came back."""
    e = work_environment
    base = e.disclosure.case[0]
    request = _setup(e, content_seconds=75)
    first, sent = _probed(
        monkeypatch,
        base.fixture,
        base.service_container,
        request | {"loseDeliveryReply": True, "once": True},
    )
    assert "error" not in first, first
    action, message, _ = _attempt(base.operator, request["operationId"])
    assert sent == [message]
    assert _disclosure(base.operator, action) == ("uncertain", "unknown", True)
    owner = RetentionClient(
        base.agent_settings.control_origin,
        UUID(base.agent_settings.instance_id),
        e.disclosure.policies.session,
        tls=base.fixture.tls,
    )
    try:
        deadline = time.monotonic() + 150
        while True:
            reports = {item["artifactRef"]["artifactId"]: item for item in owner.reports()["items"]}
            report = reports.get(request["contentId"])
            if report is not None and report["localContent"] == "deleted":
                break
            assert time.monotonic() < deadline, reports
            time.sleep(1)
        # The local content is gone. The report never says that nothing was sent.
        assert report["remoteCopies"] == "unconfirmed" and report["backups"] == "unknown"
        assert owner.read(UUID(report["reportId"]))["remoteCopies"] == "unconfirmed"
    finally:
        owner.close()
    assert _disclosure(base.operator, action) == ("uncertain", "unknown", True)


@pytest.mark.parametrize("authority_environment", ["delivery_requester_restore"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_a_restored_copy_keeps_the_send_spent_and_cannot_send_it_again(
    monkeypatch: pytest.MonkeyPatch, work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    """X4 L: the replayed attempt is spent and unknown, and the new source does not hold it."""
    e = work_environment
    base, journal = e.disclosure.case[0], e.recovery_journal
    assert journal is not None
    request = _setup(e)
    base.fixture.docker("stop", "--time", "1", base.service_container)
    oracle = ReplayOracle(journal, base.fixture, e.root_settings, tmp_path)
    base.service_container = start_service(
        base.fixture,
        e.root_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        accounting_journal=journal,
    )
    now = datetime.now(UTC)
    clocks = {"startedAt": 0, "acceptBy": 60, "inputDueBy": 90, "completeBy": 180}
    request |= {name: (now + timedelta(seconds=late)).isoformat() for name, late in clocks.items()}
    first, sent = _probed(
        monkeypatch,
        base.fixture,
        base.service_container,
        request | {"loseDeliveryReply": True, "once": True},
    )
    assert first.get("state") == "uncertain", first
    action, message, record = _attempt(base.operator, request["operationId"])
    assert sent == [message]
    base.fixture.docker("stop", "--time", "1", base.service_container)
    rows, replayed, _ = oracle.compare()

    def restored(family: str) -> dict[str, Any]:
        (found,) = [row for (name, _), row in replayed.items() if name == family]
        return found

    attempt = restored("work_attempts")
    assert attempt["action_id"] == str(action)
    # No refund and no answer: the claim, the charge and the unknown state stay.
    for name in ("state", "claimId", "attemptCharged", "messageSha256", "dispatchedAt"):
        assert attempt["record"][name] == record[name], name
    assert attempt["record"]["state"] == "uncertain" and attempt["record"]["attemptCharged"] is True
    assert "decision" not in attempt["record"]
    assert restored("work_searches")["record"]["attemptsUsed"] == 1
    # Custody holds only the digest of the message, so its content never comes back.
    assert "decisionMetadata" not in json.dumps(attempt)
    with oracle.successor() as (engine, report), engine.connect() as connection:
        for table in ("work_attempts", "work_searches"):
            count = connection.execute(text(f"SELECT count(*) FROM control.{table}"))  # noqa: S608
            assert count.scalar_one() == 0, table
        assert report["heldRecords"] > 0
    # Only the first message is at the provider.
    assert _received(e.operator, message) == 1
