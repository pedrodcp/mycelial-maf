"""Capture requester child transitions through the installed service (ticket 46 R1-R3, N1, N2).

Runs only with ``MYCELIAL_RECOVERY_CHILD_INTEGRATION=1`` on Linux, against the
same installed requester, OAuth peers, TLS PostgreSQL and custody topology as
``test_recovery_history_work_postgres.py``.
"""

from __future__ import annotations

import json
import os
import platform

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_child_contention_postgres import CAPTURED as CAPTURED_LONG
from tests.integration.test_recovery_child_contention_postgres import _setup as _setup_long
from tests.integration.test_recovery_history_work_postgres import CAPTURED, _setup
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tools.recovery_requester_fixture import requester_call

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHILD_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed requester, real OAuth peers, TLS PostgreSQL, and custody",
    ),
]

_OPERATIONS = """
    SELECT capsule->'plan'->>'operation' AS operation, change_id, terminal_receipt IS NOT NULL
    FROM control.recovery_child_changes WHERE family='work_attempts' ORDER BY ordinal
"""


@pytest.mark.parametrize("authority_environment", ["child_requester_publish"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_requester_publishes_each_attempt_change_before_acknowledgement(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    request = _setup(e)
    accepted = requester_call(base.fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    with base.operator.begin() as connection:
        rows = connection.execute(text(_OPERATIONS)).all()
        capsules = connection.execute(
            text("SELECT capsule FROM control.recovery_child_changes")
        ).scalars()
        encoded = json.dumps(list(capsules))
    operations = [row[0] for row in rows]
    assert operations[:3] == ["attempt_started", "attempt_prepared", "dispatch_claimed"]
    assert operations[-1] == "decision_observed"
    assert all(row[2] for row in rows)
    # Closed facts only: no request body, decision metadata or contract.
    assert '"decisionMetadata"' not in encoded and '"inputDelivery"' not in encoded
    # An exact repeat of the accepted run neither re-claims nor records again.
    again = requester_call(base.fixture, base.service_container, request | {"advance": True})
    assert again == accepted
    with base.operator.begin() as connection:
        assert connection.execute(text(_OPERATIONS)).all() == rows


@pytest.mark.parametrize("authority_environment", ["child_requester_outage"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED_LONG], indirect=True)
def test_custody_outage_denies_the_first_attempt_and_retry_reuses_its_identity(
    work_environment: WorkEnvironment,
) -> None:
    # The denied driver run, the custody resume and the retry share one
    # operation's clocks. A 60 s acceptance window can elapse before the provider
    # decides, which yields ``unfulfilled``. The 120 s profile removes that
    # fixture timing artefact; no product limit changes.
    e = work_environment
    journal = e.recovery_journal
    assert journal is not None
    base = e.disclosure.case[0]
    request = _setup_long(e)
    journal.pause_custodian()
    try:
        assert requester_call(base.fixture, base.service_container, request).get("status") == 503
    finally:
        journal.resume_custodian()
    with base.operator.begin() as connection:
        assert (
            connection.execute(text("SELECT count(*) FROM control.work_attempts")).scalar_one() == 0
        )
        assert connection.execute(text(_OPERATIONS)).all() == []
    accepted = requester_call(base.fixture, base.service_container, request)
    assert accepted.get("state") == "accepted", accepted
    with base.operator.begin() as connection:
        rows = connection.execute(text(_OPERATIONS)).all()
    assert [row[0] for row in rows].count("attempt_started") == 1
    assert [row[0] for row in rows].count("dispatch_claimed") == 1
