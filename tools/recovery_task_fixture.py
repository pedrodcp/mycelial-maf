"""Seed accepted tasks whose input bounds are observed, never independently captured.

Fixture-only operator writes. They model a task accepted before task-input
capture exists; they grant no execution, disclosure or recovery authority.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Engine, text


def stamp(value: datetime) -> str:
    """Format an explicit UTC instant the way retained metadata stores it."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def seed_accepted_task(
    operator: Engine,
    instance: str,
    *,
    collected_at: datetime,
    input_delete_by: datetime,
    provenance_delete_by: datetime,
) -> tuple[UUID, dict[str, Any]]:
    """Seed one accepted task whose input bound is observed, never captured."""
    task, requester, request, operation = uuid4(), uuid4(), uuid4(), uuid4()
    complete_by = datetime.now(UTC) + timedelta(minutes=20)
    root = {"agentId": str(requester), "goalId": str(uuid4())}
    task_ref = {"agentId": instance, "taskId": str(task)}
    record: dict[str, Any] = {
        "taskRef": task_ref,
        "requesterAgentId": str(requester),
        "lifecycle": "open",
        "acceptedTerms": {
            "rootGoalRef": root,
            "requestId": str(request),
            "operationId": str(operation),
            "completeBy": stamp(complete_by),
        },
    }
    foreign = {
        "authorityAgentId": str(requester),
        "artifactId": str(uuid4()),
        "sha256": hashlib.sha256(uuid4().bytes).hexdigest(),
        "originalOwnerId": str(uuid4()),
    }
    provenance: dict[str, Any] = {
        "originalOwnerId": foreign["originalOwnerId"],
        "collectedAt": stamp(collected_at),
        "deleteBy": stamp(provenance_delete_by),
        "classification": "requester-classification",
        "sourceRefs": [],
        "sourceDeleteBy": [],
        "originRefs": [foreign],
        "policyRef": {"name": "requester-policy", "version": "1", "sha256": "c" * 64},
    }
    with operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.work_tasks(task_id,requester_id,request_id,"
                "input_received,record,input_collected_at,input_delete_by) VALUES "
                "(:task,:requester,:request,true,CAST(:record AS jsonb),:collected,:delete_by)"
            ),
            {
                "task": task,
                "requester": requester,
                "request": request,
                "record": rfc8785.dumps(record).decode(),
                "collected": collected_at,
                "delete_by": input_delete_by,
            },
        )
        connection.execute(
            text(
                "INSERT INTO payload.work_tasks VALUES "
                "(:task,'{}',CAST(:input AS jsonb),CAST(:provenance AS jsonb))"
            ),
            {
                "task": task,
                "input": rfc8785.dumps({"value": 1}).decode(),
                "provenance": rfc8785.dumps(provenance).decode(),
            },
        )
    return task, provenance
