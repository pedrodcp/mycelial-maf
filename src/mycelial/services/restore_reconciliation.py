"""Compare restored facts with the live authorities, and keep only the comparison.

The operator gives a separately registered live identity. The restore reader, the
writer and the service roles have no such credential. A query only reads: it never
repeats a business action, and no result enables restored work. A missing answer
proves nothing, so the restored fact stays denied.
"""

from __future__ import annotations

import time
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID, uuid4

from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity import IdentityDenied
from mycelial.services.network_client import MemberStatus, NetworkClient
from mycelial.services.restore_quarantine import RestoreSettings, open_restore_target
from mycelial.services.settings import ServiceFault

Outcome = Literal["confirmed", "contradicted", "unavailable"]
MAX_SUBJECTS = 4096
QUERY_AGENTS = 50
RECONCILIATION_SECONDS = 120.0


@dataclass(frozen=True)
class _Restored:
    """Hold the restored facts of one member that a live answer must agree with."""

    agent: UUID
    revision: int
    state: str
    blocked: bool


@dataclass(frozen=True)
class _Observation:
    subject: UUID
    outcome: Outcome
    reason: str
    query: UUID
    observed_at: datetime
    revision: int | None


def _judge(restored: _Restored, live: MemberStatus) -> tuple[Outcome, str]:
    """Confirm only a live approval that cannot be older than the restored facts."""
    revision, state = live["revision"], live["state"]
    if state == "unknown":
        return "contradicted", "member_unknown"
    if revision < restored.revision:
        return "contradicted", "authority_older_than_restore"
    if revision == restored.revision and state != restored.state:
        return "contradicted", "revision_conflict"
    if state != "approved":
        return "contradicted", "member_not_approved"
    if restored.blocked and revision == restored.revision:
        # The source denied this exact revision. Only a later approval can end that.
        return "contradicted", "restored_denial"
    return "confirmed", "member_approved"


def _records(connection: Connection, restore: UUID, family: str) -> Iterator[dict[str, Any]]:
    rows = connection.execute(
        text(
            "SELECT record FROM quarantine.projection_records "
            "WHERE restore_id=:restore AND family=:family ORDER BY ordinal LIMIT :limit"
        ),
        {"restore": restore, "family": family, "limit": MAX_SUBJECTS + 1},
    ).scalars()
    for number, record in enumerate(rows):
        if number >= MAX_SUBJECTS:
            raise ServiceFault("restore_reconciliation_limit", 413)
        yield record


def _projection_root(connection: Connection, restore: UUID, *, lock: bool = False) -> str:
    statement = "SELECT projection_root FROM quarantine.projection_state WHERE restore_id=:restore"
    if lock:
        statement += " FOR SHARE"
    root = connection.execute(text(statement), {"restore": restore}).scalar_one_or_none()
    if root is None:
        raise ServiceFault("restore_projection_required", 409)
    return str(root)


def _restored_members(
    settings: RestoreSettings, network: UUID
) -> tuple[UUID, str, list[_Restored]]:
    """Read the restored agent and every member that it observed.

    The caller compares the root again before it stores an answer, so a projection
    that changes between these statements is refused.
    """
    with open_restore_target(settings) as (connection, metadata):
        restore = UUID(metadata.restore_id)
        root = _projection_root(connection, restore)
        instances = list(_records(connection, restore, "instance"))
        if (
            metadata.authority_kind != "agent"
            or len(instances) != 1
            or instances[0]["instance_id"] != metadata.authority_id
            or instances[0]["network_id"] != str(network)
        ):
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        members = {
            row["agent_id"]: _Restored(
                UUID(row["agent_id"]), row["revision"], row["state"], row["blocked"]
            )
            for row in _records(connection, restore, "membership_observations")
        }
    # The restored agent needs its own membership too, also when it never observed it.
    own = metadata.authority_id
    members.setdefault(own, _Restored(UUID(own), 0, "unknown", False))
    return restore, root, [members[agent] for agent in sorted(members)]


def _query(client: NetworkClient, members: Sequence[_Restored]) -> list[_Observation]:
    """Ask once for each group; a failed group becomes unavailable and is not retried."""
    deadline = time.monotonic() + RECONCILIATION_SECONDS
    result: list[_Observation] = []
    for offset in range(0, len(members), QUERY_AGENTS):
        group, query = members[offset : offset + QUERY_AGENTS], uuid4()
        try:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_reconciliation_limit")
            answer = client.status([member.agent for member in group], query_id=query)
        except IdentityDenied, ServiceFault:
            now = datetime.now(UTC)
            result.extend(
                _Observation(member.agent, "unavailable", "authority_unavailable", query, now, None)
                for member in group
            )
            continue
        observed = datetime.fromisoformat(answer["checkedAt"].replace("Z", "+00:00"))
        for member, live in zip(group, answer["members"], strict=True):
            outcome, reason = _judge(member, live)
            result.append(
                _Observation(member.agent, outcome, reason, query, observed, live["revision"])
            )
    return result


def _create(connection: Connection, reader: str) -> None:
    connection.execute(
        text("""
        CREATE TABLE IF NOT EXISTS quarantine.live_observations (
            restore_id uuid NOT NULL REFERENCES quarantine.projection_state(restore_id),
            dependency text NOT NULL CHECK(dependency IN ('membership')),
            subject uuid NOT NULL, source_id uuid NOT NULL,
            projection_root varchar(64) NOT NULL CHECK(projection_root ~ '^[0-9a-f]{64}$'),
            outcome text NOT NULL CHECK(outcome IN ('confirmed','contradicted','unavailable')),
            reason text NOT NULL CHECK(reason ~ '^[a-z_]{1,64}$'),
            query_id uuid NOT NULL, observed_at timestamptz NOT NULL,
            live_revision bigint CHECK(live_revision>=0),
            CHECK((outcome='unavailable')=(live_revision IS NULL)),
            PRIMARY KEY(restore_id,dependency,subject)
        )
    """)
    )
    connection.execute(text("REVOKE ALL ON quarantine.live_observations FROM PUBLIC"))
    quoted = connection.dialect.identifier_preparer.quote(reader)
    connection.exec_driver_sql(  # noqa: S608 -- protected operator identifier, dialect quoted.
        f"GRANT SELECT ON quarantine.live_observations TO {quoted}"
    )


def reconcile_memberships(settings: RestoreSettings, client: NetworkClient) -> dict[str, Any]:
    """Ask the live network about each restored member, then replace the earlier answers.

    No SQL transaction stays open during a query. The answers are refused when the
    projection changed in the meantime. An unavailable answer also replaces an earlier
    confirmation, because that one is no longer fresh.
    """
    try:
        restore, root, members = _restored_members(settings, client.network_id)
        observations = _query(client, members)
        with open_restore_target(settings, write=True) as (connection, _):
            if _projection_root(connection, restore, lock=True) != root:
                raise ServiceFault("restore_projection_changed", 409)
            _create(connection, settings.reader_database.role)
            connection.execute(
                text(
                    "DELETE FROM quarantine.live_observations "
                    "WHERE restore_id=:restore AND dependency='membership'"
                ),
                {"restore": restore},
            )
            connection.execute(
                text(
                    "INSERT INTO quarantine.live_observations VALUES(:restore,'membership',"
                    ":subject,:source,:root,:outcome,:reason,:query,:observed,:revision)"
                ),
                [
                    {
                        "restore": restore,
                        "subject": value.subject,
                        "source": client.network_id,
                        "root": root,
                        "outcome": value.outcome,
                        "reason": value.reason,
                        "query": value.query,
                        "observed": value.observed_at,
                        "revision": value.revision,
                    }
                    for value in observations
                ],
            )
        return inspect_live_observations(settings)
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("restore_reconciliation_unavailable") from None


def inspect_live_observations(
    settings: RestoreSettings, *, limit: int = 25, after: UUID | None = None
) -> dict[str, Any]:
    """Read the stored comparison with the SELECT-only role; it is evidence and no permission."""
    if type(limit) is not int or not 1 <= limit <= 64:
        raise ServiceFault("invalid_restore_inspection", 400)
    try:
        with open_restore_target(settings) as (connection, metadata):
            restore = UUID(metadata.restore_id)
            root = _projection_root(connection, restore)
            if (
                connection.execute(
                    text("SELECT to_regclass('quarantine.live_observations')")
                ).scalar_one()
                is None
            ):
                raise ServiceFault("restore_reconciliation_required", 409)
            # One statement reads every row, so two runs cannot mix in one answer.
            stored = (
                connection.execute(
                    text(
                        "SELECT * FROM quarantine.live_observations WHERE restore_id=:restore "
                        "AND projection_root=:root ORDER BY subject"
                    ),
                    {"restore": restore, "root": root},
                )
                .mappings()
                .all()
            )
            totals = {"confirmed": 0, "contradicted": 0, "unavailable": 0}
            for row in stored:
                totals[row["outcome"]] += 1
            rows = [row for row in stored if after is None or row["subject"] > after]
            result: dict[str, Any] = {
                "restoreId": metadata.restore_id,
                "projectionRoot": root,
                "outcomes": totals,
                "items": [
                    {
                        "dependency": row["dependency"],
                        "subject": str(row["subject"]),
                        "sourceId": str(row["source_id"]),
                        "outcome": row["outcome"],
                        "reason": row["reason"],
                        "queryId": str(row["query_id"]),
                        "observedAt": row["observed_at"].astimezone(UTC).isoformat(),
                        "liveRevision": row["live_revision"],
                    }
                    for row in rows[:limit]
                ],
                "ready": False,
                "dispatchAllowed": False,
                "egressAllowed": False,
            }
            if len(rows) > limit:
                result["nextAfter"] = str(rows[limit - 1]["subject"])
            return result
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("restore_reconciliation_unavailable") from None
