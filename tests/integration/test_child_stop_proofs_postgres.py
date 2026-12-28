"""Measure child stop confirmation at the subject bound on real PostgreSQL (ticket 60).

A parent with 1,024 finished children, each with one published relay, is the
largest set ``TaskCancellation.children_state`` accepts. The case seeds it with
the runtime role through the real schema and its immutability trigger, with real
signatures, and times the check while the parent task row is locked.

It needs TLS PostgreSQL only: no issuer, service container or custodian runs.
Runs only with ``MYCELIAL_RECOVERY_CHILD_INTEGRATION=1`` on Linux.
"""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, Engine, text

from mycelial.services.cancellation import TaskCancellation
from mycelial.services.database import DatabasePools, create_pool
from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS
from mycelial.services.store import ControlStore
from tools.child_relay_fixture import ChildRelayFixture
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHILD_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit real TLS PostgreSQL child-capture qualification",
    ),
]

# The lock_timeout and control statement_timeout of ``create_pool``: another
# owner that waits longer than this for the parent row is refused.
SAFETY_LOCK_SECONDS = 1.0


class DatabaseFixture(ServiceFixture):
    """Run only the TLS PostgreSQL part of the service fixture."""

    def start_issuer(self) -> None:
        """Start no issuer: this case makes no authenticated request."""


@pytest.fixture(scope="module")
def database() -> Iterator[tuple[ControlStore, Engine, ChildRelayFixture]]:
    fixture = DatabaseFixture.start()
    assert isinstance(fixture, DatabaseFixture)
    pools = operator = None
    try:
        settings, migrator = fixture.provision(
            "childproof", owner=uuid4().int, agent=uuid4().int, network=uuid4().int
        )
        relays = ChildRelayFixture.create(fixture.directory, settings.instance_id)
        settings = settings.model_copy(update={"recovery_journal_profile": str(relays.path)})
        operator = create_pool(migrator, 1, control=False)
        pools = DatabasePools(settings.database, "agent")
        store = ControlStore(pools, settings)
        store.child.enroll()
        yield store, operator, relays
    finally:
        if pools is not None:
            pools.close()
        if operator is not None:
            operator.dispose()
        fixture.close()


def _seed(
    store: ControlStore, operator: Engine, relays: ChildRelayFixture, children: int
) -> tuple[dict[str, Any], list[UUID]]:
    """Insert one parent and its finished children, then publish every relay."""
    parent, goal, operation = uuid4(), uuid4(), uuid4()
    actions = [uuid4() for _ in range(children)]
    record = {
        "revision": 1,
        "cancellation": {"state": "requested", "childrenStopState": "none"},
    }
    with operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.work_tasks(task_id,requester_id,request_id,input_received,"
                "record) VALUES(:task,:requester,:request,false,CAST(:record AS jsonb))"
            ),
            {
                "task": parent,
                "requester": uuid4(),
                "request": uuid4(),
                "record": json.dumps(record),
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.work_searches(goal_id,operation_id,scope_id,artifact_id,"
                "name,record) VALUES(:goal,:operation,:scope,:artifact,'proof',"
                "CAST(:record AS jsonb))"
            ),
            {
                "goal": goal,
                "operation": operation,
                "scope": uuid4(),
                "artifact": uuid4(),
                "record": json.dumps({"parentTaskRef": {"taskId": str(parent)}}),
            },
        )
        connection.execute(
            text(
                "INSERT INTO control.work_attempts(action_id,goal_id,operation_id,provider_id,"
                "request_id,record) VALUES(:action,:goal,:operation,:provider,:request,"
                '\'{"childState":"finished"}\')'
            ),
            [
                {
                    "action": action,
                    "goal": goal,
                    "operation": operation,
                    "provider": uuid4(),
                    "request": uuid4(),
                }
                for action in actions
            ],
        )
    with store.pools.ordinary.begin() as connection:
        digest = store.child._profile(connection).digest
    rows = [relays.finished(parent, action, profile_sha256=digest) for action in actions]
    encoded = [
        row
        | {
            name: json.dumps(row[name])
            for name in ("capsule", "intent_receipt", "terminal_receipt")
        }
        for row in rows
    ]
    # The runtime role writes the relays, as ``save`` and ``publish`` do.
    for start in range(0, len(encoded), 128):
        batch = encoded[start : start + 128]
        with store.pools.ordinary.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.recovery_child_changes(change_id,family,subject,"
                    "profile_sha256,mutation_xid,capsule,intent_receipt) VALUES(:change_id,"
                    ":family,:subject,:profile_sha256,pg_current_xact_id()::text,"
                    "CAST(:capsule AS jsonb),CAST(:intent_receipt AS jsonb))"
                ),
                batch,
            )
            connection.execute(
                text(
                    "UPDATE control.recovery_child_changes SET "
                    "terminal_receipt=CAST(:terminal_receipt AS jsonb) WHERE change_id=:change_id"
                ),
                batch,
            )
    return {"task_id": parent, "record": record}, actions


def _locked_seconds(
    connection: Connection, cancellation: TaskCancellation, parent: dict[str, Any]
) -> float:
    """Time only the aggregate, after the parent row lock is granted."""
    connection.execute(
        text("SELECT 1 FROM control.work_tasks WHERE task_id=:task FOR UPDATE"),
        {"task": parent["task_id"]},
    )
    started = time.perf_counter()
    cancellation.children_state(connection, parent)
    return time.perf_counter() - started


def test_confirming_the_largest_child_set_stays_inside_the_lock_budget(
    database: tuple[ControlStore, Engine, ChildRelayFixture],
    record_property: Any,
) -> None:
    store, operator, relays = database
    parent, actions = _seed(store, operator, relays, MAX_HISTORY_SUBJECTS)
    cancellation = TaskCancellation(cast(Any, SimpleNamespace(store=store)))
    state = parent["record"]["cancellation"]

    # After a restart nothing is remembered: every signature is checked here.
    with store.pools.control.begin() as connection:
        cold = _locked_seconds(connection, cancellation, parent)
    assert state["childrenStopState"] == "confirmed"

    store.child._proven.clear()
    started = time.perf_counter()
    cancellation.verify_children(parent["task_id"])
    early = time.perf_counter() - started
    warm = []
    for _ in range(5):
        with store.pools.control.begin() as connection:
            warm.append(_locked_seconds(connection, cancellation, parent))
    assert state["childrenStopState"] == "confirmed"
    for name, value in (("cold", cold), ("before_lock", early), ("warm_max", max(warm))):
        record_property(f"{name}_seconds", round(value, 4))
        print(f"{name}_seconds={value:.4f}")
    # The product path checks signatures first, so this is the time under the lock.
    assert max(warm) < SAFETY_LOCK_SECONDS / 2

    # One unpublished later change of any child withdraws the confirmation.
    last = relays.finished(parent["task_id"], actions[-1], profile_sha256=_digest(store))
    with store.pools.ordinary.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.recovery_child_changes(change_id,family,subject,"
                "profile_sha256,mutation_xid,capsule,intent_receipt) VALUES(:change,"
                "'work_attempts',:subject,:digest,pg_current_xact_id()::text,"
                "CAST(:capsule AS jsonb),CAST(:intent AS jsonb))"
            ),
            {
                "change": last["change_id"],
                "subject": last["subject"],
                "digest": last["profile_sha256"],
                "capsule": json.dumps(last["capsule"]),
                "intent": json.dumps(last["intent_receipt"]),
            },
        )
    with store.pools.control.begin() as connection:
        cancellation.children_state(connection, parent)
    assert state["childrenStopState"] == "unconfirmed"


def test_a_gap_keeps_a_published_child_unconfirmed(
    database: tuple[ControlStore, Engine, ChildRelayFixture],
) -> None:
    store, operator, relays = database
    parent, actions = _seed(store, operator, relays, 3)
    cancellation = TaskCancellation(cast(Any, SimpleNamespace(store=store)))
    state = parent["record"]["cancellation"]
    with store.pools.control.begin() as connection:
        cancellation.children_state(connection, parent)
        assert state["childrenStopState"] == "confirmed"
        store.child.retain_gap(connection, "work_attempts", actions[0], uuid4())
        cancellation.children_state(connection, parent)
    assert state["childrenStopState"] == "unconfirmed"


def _digest(store: ControlStore) -> str:
    with store.pools.ordinary.begin() as connection:
        return store.child._profile(connection).digest
