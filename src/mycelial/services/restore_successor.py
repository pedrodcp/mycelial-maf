"""Fill a new, empty service database with the proven closed records of a lost agent.

Unfinished work is not copied. Its identities become holds, which the gate refuses for ever,
and its records stay in quarantine. Usage, denials and tombstones are always copied. Nothing
here lets the service start, opens a class of work or proves that remote work stopped.
"""

from __future__ import annotations

import re
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.control_backup_v107 import TABLES
from mycelial.services.control_exports import control_json_value
from mycelial.services.database import require_schema
from mycelial.services.goals import timestamp
from mycelial.services.recovery_delivery_change_types import publisher_digest
from mycelial.services.restore_projection import restore_projection_status
from mycelial.services.restore_quarantine import RestoreSettings, open_restore_target
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_uncertainty import inspect_restore_uncertainty
from mycelial.services.settings import ServiceFault, ServiceSettings

type Record = dict[str, Any]
MAX_RECORDS = 100000
MAX_SECONDS = 300
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_ENDED_TASK = frozenset({"completed", "failed", "cancelled", "expired"})
_ENDED_GOAL = frozenset({"achieved", "failed", "cancelled", "expired"})
_UNCERTAIN_STOP = frozenset({"requested", "unconfirmed"})

# Usage, denials, tombstones and history. They never start work, so each row is copied.
ALWAYS = frozenset(
    """
instance principals storage_usage proof_replay commands publication_usage delivery_usage
delivery_publishers coordinator membership_observations identity_revocations membership_events
definitions activation_slots definition_activations work_capacity work_contracts
selection_cursors retention_quarantine retention_policy deletion_reports
retention_health retention_removals configuration_retention restored_holds
""".split()
)
# Authority that the operator or the owner must give again, bodies that are lost, and
# measurements of the old computer. ``goal_watches`` would wake a goal.
NEVER = frozenset(
    """
storage_pressure event_sources event_source_retention configuration_recipients
membership_publishers goal_watches goal_event_sources observations result_validations
performance_samples artifact_streams configuration_metadata
""".split()
)
# Records of a network service. An agent has none; a network service is never rebuilt here.
NETWORK = frozenset(
    """
network_authority administrator_changes memberships directory_entries capabilities
membership_receivers membership_change_events network_configuration_retention
network_configuration_commands
""".split()
)
# These names say who acted or which definition applied. They join unrelated work, so they
# are no part of a group. Every other identity joins, which can only hold more.
_ACTORS = frozenset(
    """
agent_id principal_id owner_id network_id provider_id sender_id recipient_id requester_id
receiver_id source_id
holder last_provider recipient_principal_id policy_activation_id body_id backup_id
agentId ownerId networkId principalId sourceAgentId requesterAgentId recipientAgentId
providerAgentId senderAgentId authorityAgentId claimedByAgentId reportedByAgentId
newRequestSenderAgentId grantedByPrincipalId recipientPrincipalId originalOwnerId
activatedByPrincipalId supervisorId retryProvider triedProviders policyActivationId
""".split()
)


def _closed_child(record: Record) -> bool:
    state, child = record.get("state"), record.get("childState")
    if record.get("childExternalEffectState") == "unknown":
        return False
    if child is not None:
        return child in {"never_accepted", "finished"}
    return state in {"declined", "expired", "withdrawn"}


def _closed_goal_work(row: Record) -> bool:
    record = row["record"]
    if (
        record.get("externalEffectState") == "unknown"
        or record.get("childrenStopState") == "unconfirmed"
        or record.get("cancellationState") in _UNCERTAIN_STOP
        or record.get("withdrawalState") == "requested"
    ):
        return False
    state = record.get("requestState")
    if state == "accepted":
        return record.get("taskLifecycle") in _ENDED_TASK
    return state in {"declined", "withdrawn", "expired"}


def _closed_task(row: Record) -> bool:
    record = row["record"]
    cancellation = record.get("cancellation") or {}
    return (
        record.get("lifecycle") in _ENDED_TASK
        and cancellation.get("state") not in _UNCERTAIN_STOP
        and cancellation.get("childrenStopState") != "unconfirmed"
        and (record.get("executionObservation") or {}).get("state") not in {"running", "unknown"}
    )


def _known_effect(receipt: Record | None) -> bool:
    return (receipt or {}).get("effectState") in {"confirmed_applied", "confirmed_not_applied"}


def _nothing(row: Record) -> bool:
    """Accept a record that has no state of its own; its group decides."""
    return True


# A group is closed when each of its rows says so. A family that is absent here, or a state
# that is not named, is open.
CLOSED: Mapping[str, Callable[[Record], bool]] = {
    "inbox": lambda row: row["state"] == "processed",
    "outbox": lambda row: row["state"] == "recorded",
    "broker_actions": lambda row: row["state"] == "settled" and _known_effect(row["receipt"]),
    "approvals": lambda row: row["record"].get("state") in {"consumed", "revoked", "expired"},
    "goals": lambda row: (
        row["record"].get("lifecycle") in _ENDED_GOAL and row["scope_closed_at"] is not None
    ),
    "request_allocations": lambda row: (
        row["reservation_held"] is False and row["continuation_open"] is False
    ),
    "disclosure_decisions": lambda row: (
        row["state"] in {"denied", "revoked", "expired"} or row["claim_id"] is not None
    ),
    "disclosure_sends": lambda row: (
        row["state"] == "settled" and row["outcome"] in {"delivered", "not_sent"}
    ),
    "work_searches": lambda row: (
        row["record"].get("state") in {"accepted", "unfulfilled", "withdrawn", "expired"}
    ),
    "work_attempts": lambda row: _closed_child(row["record"]),
    "work_requests": lambda row: (
        row["reserved"] is False
        and row["decision"].get("decision") in {"accepted", "declined", "withdrawn", "expired"}
    ),
    "work_tasks": _closed_task,
    "worker_jobs": lambda row: row["job"].get("state") == "stopped",
    "worker_history": lambda row: row["job"].get("state") in {"stopped", "yielded"},
    "decision_jobs": lambda row: (
        row["occupied"] is False
        and row["outcome"] not in {None, "running"}
        and row["job"].get("state") == "stopped"
    ),
    "plan_runs": lambda row: row["state"] in {"active", "superseded", "obstacle", "interrupted"},
    "plan_checks": lambda row: row["state"] in {"matched", "unverified"},
    "goal_evaluations": lambda row: row["state"] == "done",
    "goal_check_runs": lambda row: row["state"] in {"complete", "interrupted"},
    "goal_work": _closed_goal_work,
    "artifacts": lambda row: row["state"] in {"available", "failed"},
    "configuration_claims": lambda row: row["record"].get("state") in {"claimed", "denied"},
    **dict.fromkeys(
        (
            "action_reconciliations",
            "delivery_tombstones",
            "disclosure_offers",
            "goal_events",
            "goal_renewal_policies",
            "goal_renewals",
            "origin_contents",
            "plan_steps",
            "recovery_decisions",
            # A row of retained content belongs to the row of its original.
            "retained_contents",
            "retention_bindings",
            "task_limits",
            "task_scheduling",
            "work_withdrawals",
            "worker_checkpoints",
            "worker_evidence",
            "worker_result_retention",
        ),
        _nothing,
    ),
}
# The keys that a sender chose. The gate refuses each of them as one identity.
_NATURAL: Mapping[str, tuple[str, ...]] = {
    "inbox": ("principal_id", "channel", "source_id", "external_id"),
    "work_requests": ("requester_id", "request_id"),
    "disclosure_offers": ("sender_id", "action_id"),
}
_RECOVERY_REASONS = {
    "wait_for_evidence": "checkpoint_required",
    "continue_checkpoint": "validated_continuation",
    "request_new_attempt": "validated_new_attempt",
    "settled": "legacy_recovery",
}
# Each record has a plan for its later removal from the moment that it exists. Such an open
# intent says nothing about work, and a removed body does not come back here in any case.
_STANDING = frozenset({"record_removal_planned"})
# The archive leaves out each text that a person or a peer could write. A column that the
# service needs gets the word ``restored``; ``_complete`` does the same inside a record.
_LOST_TEXT = {
    "membership_observations": "reason_code",
    "identity_revocations": "reason_code",
    "retention_quarantine": "reason",
}


# The gate compares only identities of these kinds, so only these can become holds. A longer
# name, such as ``parentTaskId``, is an identity of the same kind.
# The names that a signed record gives to the two columns of a natural key.
_SIGNED_KEYS = {
    "work_requests": ("requesterAgentId", "requestId"),
    "disclosure_offers": ("senderAgentId", "actionId"),
}
_GATED = re.compile(
    r"(?:^id|^retryOf|(?:goal|request|task|job|(?<!trans)action|allocation|approval|artifact|receipt|intent|"
    r"message|disclosure|claim|activation|delivery)_?ids?)$",
    re.IGNORECASE,
)


def identities(value: Any, name: str = "") -> Iterator[tuple[str, str]]:
    """Yield the name and value of each identity that joins records of one piece of work."""
    if name in _ACTORS:
        return
    if isinstance(value, Mapping):
        for key, child in value.items():
            yield from identities(child, str(key))
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from identities(child, name)
    elif isinstance(value, str) and _UUID.fullmatch(value):
        yield name, value


def _event_names(value: Any) -> Iterator[tuple[str, str]]:
    """Yield the two digests that name an event in a signed change or intent."""
    if isinstance(value, Mapping):
        source, event = value.get("sourceSha256"), value.get("eventSha256")
        if isinstance(source, str) and isinstance(event, str):
            yield source, event
        for child in value.values():
            yield from _event_names(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from _event_names(child)


def _pairs(value: Any) -> Iterator[tuple[str, tuple[str, str]]]:
    """Yield each natural key of a request or an offer that a signed record names.

    The gate compares the whole key. The row itself can be lost.
    """
    if isinstance(value, Mapping):
        for family, names in _SIGNED_KEYS.items():
            found = tuple(value.get(name) for name in names)
            if all(isinstance(part, str) for part in found):
                yield family, (str(found[0]), str(found[1]))
        for child in value.values():
            yield from _pairs(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from _pairs(child)


class _Groups:
    """Join identities that occur in one record."""

    def __init__(self) -> None:
        self._parent: dict[str, str] = {}

    def root(self, identity: str) -> str:
        parent = self._parent.setdefault(identity, identity)
        while parent != self._parent[parent]:
            self._parent[parent] = self._parent[self._parent[parent]]
            parent = self._parent[parent]
        self._parent[identity] = parent
        return parent

    def join(self, members: list[str]) -> None:
        if members:
            first = self.root(members[0])
            for member in members[1:]:
                self._parent[self.root(member)] = first


@dataclass
class Successor:
    """Name the rows to copy and the identities to refuse for ever."""

    rows: dict[str, list[Record]] = field(default_factory=lambda: defaultdict(list))
    holds: set[tuple[str, tuple[str, ...]]] = field(default_factory=set)
    held_records: int = 0
    # Why a group stays in quarantine: ``family:open``, ``family:incomplete``,
    # ``intent:unknown`` or ``change:not_restored``.
    reasons: Counter[str] = field(default_factory=Counter)


def select_rows(
    records: Iterable[tuple[str, Record]],
    unknown: Iterable[Mapping[str, Any]],
    later: Iterable[Mapping[str, Any]],
    *,
    required: Mapping[str, frozenset[str]],
) -> Successor:
    """Copy a group only when each of its rows is closed, complete and has no open intent.

    ``unknown`` has the intents without an outcome. ``later`` has each change after the
    baseline: the projection can leave out a row that it cannot rebuild, and the identity of
    such a row must stay unusable.
    """
    result, groups = Successor(), _Groups()
    grouped: list[tuple[str, Record, list[str]]] = []
    records = list(records)
    # An entity list names the agent itself too, for example for its capacity.
    everywhere = {
        row[name]
        for family, row in records
        if family == "instance"
        for name in ("instance_id", "owner_id", "network_id")
    }
    reconciled = set()
    gated: set[str] = set()

    def join(value: Any) -> list[str]:
        """Join the identities of one record, and remember those that the gate compares."""
        found = [pair for pair in identities(value) if pair[1] not in everywhere]
        gated.update(identity for name, identity in found if _GATED.search(name))
        members = list(dict.fromkeys(identity for _, identity in found))
        groups.join(members)
        return members

    for family, record in records:
        if family in NETWORK:
            raise ServiceFault("restore_successor_unsupported", 409)
        if family in NEVER:
            continue
        if family in ALWAYS:
            result.rows[family].append(record)
            continue
        if family not in CLOSED:
            raise ServiceFault("restore_successor_unsupported", 409)
        grouped.append((family, record, join(record)))
        if family == "action_reconciliations" and _known_effect(record["receipt"]):
            reconciled.add(record["action_id"])
    open_groups = set()
    for intent in unknown:
        result.holds.update(("event_digest", names) for names in _event_names(intent))
        result.holds.update(_pairs(intent))
        if intent.get("kind") in _STANDING:
            continue
        open_groups.update(join(intent)[:1])
        result.reasons["intent:unknown"] += 1
    for family, record, members in grouped:
        closed = CLOSED[family](record) or (
            # A later proof about the same action settles an effect that was unknown.
            family == "broker_actions"
            and record["state"] == "settled"
            and record["action_id"] in reconciled
        )
        complete = all(record.get(column) is not None for column in required.get(family, ()))
        if not (closed and complete) or not members:
            open_groups.update(members[:1])
            result.reasons[f"{family}:{'incomplete' if closed else 'open'}"] += 1
    held = {groups.root(identity) for identity in open_groups}
    copied = {identity for _, _, members in grouped for identity in members}
    for change in later:
        # The names of such an event are lost. The gate compares their digests.
        result.holds.update(("event_digest", names) for names in _event_names(change))
        result.holds.update(_pairs(change))
        found = [pair for pair in identities(change) if pair[1] not in everywhere]
        lost = {value for name, value in found if _GATED.search(name) and value not in copied}
        if lost:
            # The absent row can be open, so the work that the change names stays too.
            gated.update(lost)
            held.update(groups.root(identity) for _, identity in found)
            result.reasons["change:not_restored"] += 1
    for family, record, members in grouped:
        if members and groups.root(members[0]) not in held:
            result.rows[family].append(record)
            continue
        result.held_records += 1
        natural = [record[name] for name in _NATURAL.get(family, ())]
        if natural and None not in natural:
            result.holds.add((family, tuple(str(value) for value in natural)))
        if family == "inbox" and record["channel"] == "event" and None not in natural:
            names = (publisher_digest(record["source_id"]), publisher_digest(record["external_id"]))
            result.holds.add(("event_digest", names))
    result.holds.update(
        ("identity", (identity,)) for identity in gated if groups.root(identity) in held
    )
    return result


def narrow(family: str, record: Record, restored_at: str) -> Record:
    """End each authority of a copied row; usage and history stay as they are."""
    record = dict(record)
    if family == "principals":
        record["enabled"] = False
    elif family == "coordinator":
        record.update(holder=None, expires_at="-infinity")
    elif family == "definition_activations":
        body = dict(record["record"])
        if body["state"] == "active":
            body.update(state="revoked", changedAt=restored_at)
        record["record"] = body
    elif family == "identity_revocations" and record["recorded_at"] is None:
        # The denial is certain and its clock is lost. The time of the restore is not earlier.
        record["recorded_at"] = restored_at
    return record


def _complete(family: str, record: Record, restored_at: str) -> tuple[Record, str]:
    """Give a copied row the fields that the archive never has, and the text it lost.

    Without them the service refuses its own record. Each value says that the fact is unknown,
    or follows from the other fields. None of them can permit more than the row did.
    """
    record, reason = dict(record), "restored"
    body = dict(record.get("record") or {})
    if family == "work_tasks":
        body.setdefault("schemaValidation", {"state": "absent", "reason": reason})
        body.setdefault("resultValidation", {"state": "unverified", "reason": reason})
    elif family == "deletion_reports":
        body["reasonCode"] = reason
    elif family == "recovery_decisions":
        body["reason"] = _RECOVERY_REASONS[body["mode"]]
    elif family == "request_allocations" and "inheritedLimits" in body:
        body["inheritedLimits"] = {
            **body["inheritedLimits"],
            "name": reason,
            "version": reason,
            "lastUpdatedAt": restored_at,
        }
    elif family == "membership_observations":
        if not record["blocked"]:
            reason = "membership_current"
        elif record["conflict_revision"] == record["revision"]:
            reason = "membership_conflict"
        else:
            reason = f"membership_{record['state']}"
    if body:
        record["record"] = body
    return record, reason


def _required(connection: Connection) -> dict[str, frozenset[str]]:
    """Read which archived columns the service schema cannot leave empty."""
    columns: dict[str, set[str]] = defaultdict(set)
    known = {table.name: frozenset(table.columns) for table in TABLES}
    for name, column in connection.execute(
        text(
            "SELECT c.relname,a.attname FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid "
            "WHERE c.relnamespace='control'::regnamespace AND c.relkind='r' "
            "AND a.attnum>0 AND NOT a.attisdropped AND a.attnotnull"
        )
    ):
        if column in known.get(name, ()):
            columns[name].add(column)
    return {name: frozenset(values) for name, values in columns.items()}


def _order(connection: Connection, families: Iterable[str]) -> list[str]:
    """Put each referenced table before the tables that refer to it."""
    parents: dict[str, set[str]] = {family: set() for family in families}
    for child, parent in connection.execute(
        text(
            "SELECT c.relname,p.relname FROM pg_constraint f "
            "JOIN pg_class c ON c.oid=f.conrelid JOIN pg_class p ON p.oid=f.confrelid "
            "WHERE f.contype='f' AND c.relnamespace='control'::regnamespace "
            "AND p.relnamespace='control'::regnamespace AND c.oid<>p.oid"
        )
    ):
        if child in parents and parent in parents:
            parents[child].add(parent)
    ordered: list[str] = []
    while parents:
        ready = sorted(name for name, needs in parents.items() if not needs - set(ordered))
        if not ready:
            raise ServiceFault("restore_successor_incompatible")
        ordered.extend(ready)
        for name in ready:
            del parents[name]
    return ordered


_SINGLETONS = frozenset(
    {
        "storage_usage",
        "delivery_usage",
        "coordinator",
        "work_capacity",
        "retention_policy",
        "retention_health",
    }
)
_COLUMNS = {table.name: table.columns for table in TABLES}


def _insert(connection: Connection, family: str, records: list[Record], restored: str) -> None:
    columns = list(_COLUMNS[family])
    lost = _LOST_TEXT.get(family)
    names = ",".join([*columns, *([lost] if lost else [])])
    values = ",".join([*(f"r.{column}" for column in columns), *([":reason"] if lost else [])])
    # Each name is one of this module's fixed catalogue; the record is a bound value.
    if family in _SINGLETONS:
        changes = ",".join(f"{column}=r.{column}" for column in columns if column != "singleton")
        statement = (
            f"UPDATE control.{family} t SET {changes} "  # noqa: S608
            f"FROM jsonb_populate_record(NULL::control.{family},CAST(:record AS jsonb)) r "
            "WHERE t.singleton"
        )
    else:
        statement = (
            f"INSERT INTO control.{family}({names}) SELECT {values} "  # noqa: S608
            f"FROM jsonb_populate_record(NULL::control.{family},CAST(:record AS jsonb)) r"
        )
    for record in records:
        complete, reason = _complete(family, narrow(family, record, restored), restored)
        values_bound = {"record": rfc8785.dumps(complete).decode()}
        if lost:
            values_bound["reason"] = reason
        if connection.execute(text(statement), values_bound).rowcount != 1:
            raise ServiceFault("restore_successor_incompatible")


def _verify(connection: Connection, plan: Successor, restored: str) -> None:
    """Read each copied row back through the classified view and compare all of it."""
    # The view of proofs leaves out ended rows. The holds get new rows. The pressure is a
    # sample of the old computer.
    for table in TABLES:
        if table.name in {"proof_replay", "restored_holds", "storage_pressure"}:
            continue
        expected = sorted(
            rfc8785.dumps(_canonical(narrow(table.name, row, restored)))
            for row in plan.rows.get(table.name, ())
        )
        stored = connection.execute(
            text(f"SELECT {','.join(table.columns)} FROM backup.{table.name}")  # noqa: S608
        ).mappings()
        found = sorted(rfc8785.dumps(_canonical(control_json_value(dict(row)))) for row in stored)
        if found != expected:
            raise ServiceFault("restore_successor_incompatible")


def _canonical(value: Any) -> Any:
    """Give one instant one spelling."""
    if isinstance(value, dict):
        return {key: _canonical(child) for key, child in value.items()}
    if isinstance(value, list):
        return [_canonical(child) for child in value]
    if isinstance(value, str) and re.match(r"^\d{4}-\d\d-\d\dT", value):
        try:
            moment = datetime.fromisoformat(value)
        except ValueError:
            return value
        if moment.tzinfo is not None:
            return moment.astimezone(UTC).isoformat(timespec="microseconds")
    return value


def _read(settings: RestoreSettings) -> tuple[dict[str, Any], list[tuple[str, Record]]]:
    """Read one projection that agrees with the accepted head."""
    status = restore_projection_status(settings)
    if not status["matchesAcceptedJournalHead"]:
        raise ServiceFault("restore_successor_incomplete", 409)
    with open_restore_target(settings) as (connection, metadata):
        if metadata.authority_kind != "agent":
            raise ServiceFault("restore_successor_unsupported", 409)
        rows = connection.execute(
            text(
                "SELECT p.family,p.record,s.projection_root FROM quarantine.projection_records p "
                "JOIN quarantine.projection_state s USING(restore_id) "
                "WHERE p.restore_id=:restore ORDER BY p.ordinal LIMIT :limit"
            ),
            {"restore": UUID(metadata.restore_id), "limit": MAX_RECORDS + 1},
        ).all()
        if len(rows) != status["projectedRecords"] or {row.projection_root for row in rows} != {
            status["projectionRoot"]
        }:
            raise ServiceFault("restore_projection_conflict", 409)
        return status | {"backupId": metadata.backup_id}, [
            (row.family, validate_control_record(row.family, row.record)) for row in rows
        ]


def _unknown(settings: RestoreSettings, status: dict[str, Any]) -> list[dict[str, Any]]:
    """Read every durable intent that has no outcome in the accepted history."""
    result: list[dict[str, Any]] = []
    cursor = None
    while True:
        page = inspect_restore_uncertainty(settings, limit=64, cursor=cursor)
        if page["acceptedHeadHash"] != status["acceptedHeadHash"]:
            raise ServiceFault("restore_projection_conflict", 409)
        result.extend(item["intent"]["record"]["data"] for item in page["items"])
        cursor = page.get("nextCursor")
        if cursor is None:
            break
    if len(result) != status["unresolvedCount"]:
        raise ServiceFault("restore_successor_incomplete", 409)
    return result


def _raise_usage(plan: Successor, unknown: Iterable[Mapping[str, Any]]) -> None:
    """Keep the usage at least as high as the state that an open charge started from."""
    for intent in unknown:
        if intent.get("kind") != "accounting_change_planned":
            continue
        change = intent["plan"]
        before = change["before"] or {}
        if before.get("kind") not in {"storage", "publisher"}:
            continue
        family = "storage_usage" if before["kind"] == "storage" else "publication_usage"
        subject = None if family == "storage_usage" else change["subjectId"]
        rows = [row for row in plan.rows[family] if subject in {None, row.get("principal_id")}]
        if not rows:
            rows = [{"principal_id": subject, "control_bytes": 0, "payload_bytes": 0}]
            plan.rows[family].extend(rows)
        for row in rows:
            row["control_bytes"] = max(row["control_bytes"], before["controlBytes"])
            row["payload_bytes"] = max(row["payload_bytes"], before["payloadBytes"])


def _count_proofs(connection: Connection) -> None:
    """Count the sign-in proofs that are copied, on top of the usage of all other records.

    The archive does not have this size. The service subtracts the size of each expired
    proof, so without this count the first clean-up would stop each sign-in.
    """
    connection.execute(
        text(
            "UPDATE control.storage_usage SET proof_replay_bytes=p.size,"
            "control_bytes=control_bytes+p.size "
            "FROM (SELECT coalesce(sum(logical_bytes),0) AS size FROM control.proof_replay) p "
            "WHERE singleton"
        )
    )


def _later(settings: RestoreSettings, status: dict[str, Any]) -> list[dict[str, Any]]:
    """Read each accepted change after the baseline, also those that the projection left out."""
    with open_restore_target(settings) as (connection, metadata):
        rows = (
            connection.execute(
                text(
                    "SELECT signed_record->'record'->'data' FROM quarantine.recovery_records "
                    "WHERE restore_id=:restore AND sequence>:cut AND sequence<=:head "
                    "AND signed_record->'record'->>'phase'='commit' ORDER BY sequence"
                ),
                {
                    "restore": UUID(metadata.restore_id),
                    "cut": status["baselineHeadSequence"],
                    "head": status["acceptedHeadSequence"],
                },
            )
            .scalars()
            .all()
        )
    return list(rows)


def prepare_successor(
    settings: RestoreSettings, engine: Engine, service: ServiceSettings, *, closed_epoch: int
) -> dict[str, Any]:
    """Fill the migrated empty database of ``engine`` in one transaction (step R1).

    ``engine`` connects as the migrator that owns the tables. The runtime role gets no right
    here, so the service cannot start on this database.
    """
    started = time.monotonic()
    status, records = _read(settings)
    unknown, later = _unknown(settings, status), _later(settings, status)
    restored = timestamp(datetime.now(UTC))
    try:
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout='120s'"))
            require_schema(connection, runtime=False)
            _require_empty(connection)
            plan = select_rows(records, unknown, later, required=_required(connection))
            _raise_usage(plan, unknown)
            instance = plan.rows["instance"]
            if service.kind != "agent" or [
                (row["instance_id"], row["kind"], row["owner_id"], row["network_id"])
                for row in instance
            ] != [(service.instance_id, "agent", service.owner_id, service.network_id)]:
                raise ServiceFault("restore_successor_mismatch", 409)
            _copy(connection, plan, restored)
            if time.monotonic() - started > MAX_SECONDS:
                raise ServiceFault("restore_successor_limit", 413)
            _verify(connection, plan, restored)
            _count_proofs(connection)
            connection.execute(
                text(
                    "INSERT INTO control.restore_state(restore_id,backup_id,closed_epoch,"
                    "head_sequence,head_sha256,projection_sha256,restored_at) VALUES "
                    "(:restore,:backup,:epoch,:sequence,:head,:root,CAST(:restored AS timestamptz))"
                ),
                {
                    "restore": UUID(status["restoreId"]),
                    "backup": UUID(status["backupId"]),
                    "epoch": closed_epoch,
                    "sequence": status["acceptedHeadSequence"],
                    "head": status["acceptedHeadHash"],
                    "root": status["projectionRoot"],
                    "restored": restored,
                },
            )
            holds = connection.execute(
                text("SELECT count(*) FROM control.restored_holds")
            ).scalar_one()
    except SQLAlchemyError:
        raise ServiceFault("restore_successor_failed") from None
    return {
        "restoreId": status["restoreId"],
        "projectionRoot": status["projectionRoot"],
        "copiedRecords": sum(len(rows) for rows in plan.rows.values()),
        "heldRecords": plan.held_records,
        "heldReasons": dict(sorted(plan.reasons.items())),
        "deferredTransitions": status["deferredTransitions"],
        "heldIdentities": int(holds),
        # Each principal is disabled now. These could sign in before the loss.
        "enabledBeforeLoss": sorted(
            row["principal_id"] for row in plan.rows["principals"] if row["enabled"]
        ),
        "state": "prepared",
        "ready": False,
        "dispatchAllowed": False,
        "egressAllowed": False,
    }


def _require_empty(connection: Connection) -> None:
    """Refuse a database that has served, or that a restore has filled before."""
    for table in ("instance", "principals", "restore_state", "restored_holds", "commands"):
        if connection.execute(
            text(f"SELECT EXISTS(SELECT FROM control.{table})")  # noqa: S608
        ).scalar_one():
            raise ServiceFault("restore_successor_not_empty", 409)


def _copy(connection: Connection, plan: Successor, restored: str) -> None:
    """Insert with the foreign keys on and the triggers of new work off."""
    families = [family for family, rows in plan.rows.items() if rows]
    tables = [f"control.{family}" for family in families]
    changed = connection.execute(
        text(
            "SELECT count(*) FROM pg_trigger t WHERE NOT t.tgisinternal AND t.tgenabled<>'O' "
            "AND t.tgrelid=ANY(CAST(:tables AS regclass[]))"
        ),
        {"tables": tables},
    ).scalar_one()
    if changed:
        raise ServiceFault("restore_successor_incompatible")
    # A capture trigger would record each copied row as a new change of the source.
    for table in tables:
        connection.execute(text(f"ALTER TABLE {table} DISABLE TRIGGER USER"))
    deliveries = {row["receipt_id"] for row in plan.rows["inbox"]}
    deliveries |= {row["intent_id"] for row in plan.rows["outbox"]}
    deliveries |= {row["delivery_id"] for row in plan.rows["delivery_tombstones"]}
    if deliveries:
        # The body is lost. The row only keeps the identity that other rows refer to.
        connection.execute(
            text("INSERT INTO payload.deliveries(id,body) VALUES (:id,NULL)"),
            [{"id": UUID(identity)} for identity in sorted(deliveries)],
        )
    for family in _order(connection, families):
        _insert(connection, family, plan.rows[family], restored)
    if plan.holds:
        connection.execute(
            text(
                "INSERT INTO control.restored_holds SELECT :kind,"
                "control.restored_identity(VARIADIC CAST(:parts AS text[])) "
                "ON CONFLICT DO NOTHING"
            ),
            [{"kind": kind, "parts": list(parts)} for kind, parts in sorted(plan.holds)],
        )
    for table in tables:
        connection.execute(text(f"ALTER TABLE {table} ENABLE TRIGGER USER"))
