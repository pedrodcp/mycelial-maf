"""Retained-checkpoint lifecycle on the installed schema (ticket 47 WP4: K3, K4, K5).

These cases exercise real PostgreSQL privileges, triggers and the removal
publisher's SQL. The K1-consumed removal binding needs WP2's continuation
producer and runs in the joined branch's installed worker cases.
"""

from __future__ import annotations

import json
import os
import platform
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.services.recovery_worker_checkpoint import (
    _removal_candidates,
    _session_removals_unpublishable,
)
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_retention_postgres import retained_owner

__all__ = ["environment", "retained_owner"]
pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_SESSION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL session-capture qualification",
    ),
]

RETAINED = ("worker_checkpoints", "worker_history", "recovery_decisions", "worker_evidence")


def test_runtime_role_cannot_delete_retained_checkpoint_metadata(
    retained_owner: Environment,
) -> None:
    """K5 (decision 11): the runtime role has no deletion path for retained metadata."""
    for table in RETAINED:
        for statement in (
            f"DELETE FROM control.{table} WHERE false",  # noqa: S608 -- fixed table names.
            f"TRUNCATE control.{table}",
        ):
            with retained_owner.pools.ordinary.connect() as connection:
                with pytest.raises(DBAPIError, match="permission denied"):
                    connection.execute(text(statement))
                connection.rollback()


def test_retention_policy_shortening_never_consumes_or_deletes_a_checkpoint(
    retained_owner: Environment,
) -> None:
    """K3: the v0025 trigger only shortens ``delete_by``; it never consumes or deletes."""
    checkpoint, created = uuid4(), datetime.now(UTC) - timedelta(seconds=30)
    with retained_owner.operator.connect() as connection:
        transaction = connection.begin()
        try:
            connection.execute(
                text(
                    "INSERT INTO control.worker_checkpoints(checkpoint_id,task_id,job_id,record,"
                    "input_sha256,ledger_sha256,profile_sha256,delete_by) VALUES(:id,:task,:job,"
                    "CAST(:record AS jsonb),:digest,:digest,:digest,:delete_by)"
                ),
                {
                    "id": checkpoint,
                    "task": uuid4(),
                    "job": uuid4(),
                    "record": json.dumps({"createdAt": created.isoformat()}),
                    "digest": "a" * 64,
                    "delete_by": created + timedelta(days=30),
                },
            )
            current = connection.execute(
                text("SELECT knowledge_seconds FROM control.retention_policy WHERE singleton")
            ).scalar_one()
            seconds = min(current - 1, 60)
            connection.execute(
                text("UPDATE control.retention_policy SET knowledge_seconds=:seconds"),
                {"seconds": seconds},
            )
            row = (
                connection.execute(
                    text(
                        "SELECT c.delete_by,c.consumed,"
                        "EXISTS(SELECT FROM control.retention_removals r "
                        "WHERE r.kind='checkpoint' AND r.record_key=:key) AS removed "
                        "FROM control.worker_checkpoints c WHERE c.checkpoint_id=:id"
                    ),
                    {"id": checkpoint, "key": str(checkpoint)},
                )
                .mappings()
                .one()
            )
            assert row["delete_by"] == created + timedelta(seconds=seconds)
            assert row["consumed"] is False
            assert row["removed"] is False
        finally:
            transaction.rollback()


def test_removal_publication_queries_run_under_runtime_grants(
    retained_owner: Environment,
) -> None:
    """K4: the publisher's ticket 31 and W2 pending scans use only granted reads."""
    with retained_owner.pools.ordinary.begin() as connection:
        assert isinstance(_removal_candidates(connection), list)
        assert _session_removals_unpublishable(connection) is False
