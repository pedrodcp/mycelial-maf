"""Prove that collection relays go only after their content is removed (ticket 62 WP7)."""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tools.recovery_file_collection_fixture import file_collection_call, file_collection_volume

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RELAY_RECLAIM_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed collection SDK, TLS PG, and distinct-UID custody",
    ),
]

TABLES = {
    "collection": "recovery_collection_outbox",
    "derived_collection": "recovery_derived_collection_outbox",
    "file_collection": "recovery_file_collection_outbox",
    "file_staging": "recovery_file_staging",
}


def _counts(h: _Harness) -> dict[str, int]:
    with h.operator.begin() as connection:
        return {
            kind: int(
                connection.execute(
                    text(f"SELECT count(*) FROM control.{table}")  # noqa: S608
                ).scalar_one()
            )
            for kind, table in TABLES.items()
        }


def _control_bytes(h: _Harness) -> int:
    with h.operator.begin() as connection:
        return int(
            connection.execute(text("SELECT control_bytes FROM control.storage_usage")).scalar_one()
        )


def _register(h: _Harness, until: datetime, *sources: UUID) -> dict[str, Any]:
    return {
        "operation": "register_derived" if sources else "register",
        "contentId": str(uuid4()),
        "privateValue": "content-reclaim-" + uuid4().hex,
        "classification": "internal",
        "contentClass": "result" if sources else "input",
        "allowControl": False,
        "deleteBy": until.isoformat(),
        "sources": [str(source) for source in sources],
    }


def test_relays_go_only_after_the_removal_of_their_content_is_published() -> None:
    """Removed content gives its relays back; live content and its children keep them."""
    with _harness("content_reclaim") as h, file_collection_volume(h.journal) as files:
        long = datetime.now(UTC) + timedelta(minutes=10)
        kept = _register(h, long)
        assert h.call(kept).get("readable") is True
        kept_child = _register(h, long, UUID(kept["contentId"]))
        assert h.call(kept_child).get("readable") is True
        due = datetime.now(UTC) + timedelta(seconds=30)
        parent = _register(h, due)
        assert h.call(parent).get("readable") is True
        child = _register(h, due, UUID(parent["contentId"]))
        assert h.call(child).get("readable") is True
        upload = {
            "principalId": str(h.principal),
            "contentId": str(uuid4()),
            "privateValue": "content-reclaim-file",
            "repeat": 1,
            "classification": "internal",
            "contentClass": "input",
            "allowControl": True,
            "mediaType": "application/octet-stream",
            "context": {
                "kind": "goal",
                "goalRef": {"agentId": h.journal.authority_id, "goalId": str(uuid4())},
            },
            "deleteBy": due.isoformat(),
        }
        stored = file_collection_call(h.journal, h.volume, files, upload)
        assert stored.get("readable") is True, stored
        full = {"collection": 2, "derived_collection": 2, "file_collection": 1, "file_staging": 1}
        assert _counts(h) == full

        # While the content lives, nothing goes and the database refuses each kind.
        assert h.call({"operation": "reclaim_content"}) == {"reclaimed": True}
        assert _counts(h) == full
        keys = {
            "collection": parent["contentId"],
            "derived_collection": child["contentId"],
            "file_collection": upload["contentId"],
            "file_staging": upload["contentId"],
        }
        with h.operator.begin() as connection:
            for kind, content in keys.items():
                key = "staging_id" if kind == "file_staging" else "content_id"
                row = connection.execute(
                    text(
                        f"SELECT {key} AS key,terminal_receipt->>'recordHash' AS digest "  # noqa: S608
                        f"FROM control.{TABLES[kind]} WHERE content_id=CAST(:id AS uuid)"
                    ),
                    {"id": content},
                ).one()
                batch = {
                    "kind": kind,
                    "keys": [row.key],
                    "hashes": [row.digest],
                    "operation": uuid4(),
                }
                outer = connection.begin_nested()
                connection.execute(SAVE, batch)
                _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
                outer.rollback()

        time.sleep(max(0.0, (due - datetime.now(UTC)).total_seconds()) + 1)
        polled = file_collection_call(h.journal, h.volume, files, upload | {"operation": "poll"})
        # The local removal is done; its proof still waits for the publication.
        assert polled == {"error": "journal_capture_pending", "status": 503}, polled
        published = file_collection_call(
            h.journal, h.volume, files, upload | {"operation": "publish"}
        )
        assert published == {"pending": False}, published
        before = _control_bytes(h)
        assert h.call({"operation": "reclaim_content"}) == {"reclaimed": True}
        assert _counts(h) == {
            "collection": 1,
            "derived_collection": 1,
            "file_collection": 0,
            "file_staging": 0,
        }
        assert before - _control_bytes(h) == 16384 + 98304 + 20480 + 24576

        # Absence never reads as new: each identity stays spent.
        later = {"deleteBy": long.isoformat()}
        for request in (parent, parent | later, child, child | later):
            assert h.call(request).get("status") in {400, 409, 410}, request
        for change in ({}, later):
            again = file_collection_call(h.journal, h.volume, files, upload | change)
            assert again.get("status") in {400, 409, 410}, again
        orphan = h.call(_register(h, long, UUID(parent["contentId"])))
        assert orphan.get("status") in {409, 410}, orphan
        # Live content and its child still answer an exact retry.
        assert h.call(kept).get("readable") is True
        assert h.call(kept_child).get("readable") is True
