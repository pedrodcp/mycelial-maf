"""Compare restored facts with the live authorities, and keep only the comparison.

The operator gives a separately registered live identity. The restore reader, the
writer and the service roles have no such credential. A query only reads: it never
repeats a business action, and no result enables restored work. A missing answer
proves nothing, so the restored fact stays denied.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity import IdentityDenied
from mycelial.launcher_http import LauncherClient, LauncherConnection
from mycelial.services.allocations import accepted_binding
from mycelial.services.configuration_claim_client import ConfigurationClaimClient
from mycelial.services.delegation import task_settled, task_stopped
from mycelial.services.network_client import MemberStatus, NetworkClient
from mycelial.services.restore_quarantine import RestoreSettings, open_restore_target
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.work_client import WorkClient

Outcome = Literal["confirmed", "contradicted", "unavailable"]
Dependency = Literal[
    "membership", "worker_stop", "child", "allocation", "external_effect", "configuration_copy"
]
# Only open subjects count toward the query limit; a long finished history does not.
MAX_SUBJECTS = 4096
MAX_ROWS = 100000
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
    revision: int | None = None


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
        {"restore": restore, "family": family, "limit": MAX_ROWS + 1},
        execution_options={"yield_per": 500},
    ).scalars()
    for number, record in enumerate(rows):
        if number >= MAX_ROWS:
            raise ServiceFault("restore_reconciliation_limit", 413)
        yield record


def _bounded[Subject](subjects: list[Subject]) -> list[Subject]:
    """Refuse a run that cannot ask about every open subject."""
    if len(subjects) > MAX_SUBJECTS:
        raise ServiceFault("restore_reconciliation_limit", 413)
    return subjects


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
    return restore, root, _bounded([members[agent] for agent in sorted(members)])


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
            dependency text NOT NULL CHECK(dependency ~ '^[a-z_]{1,32}$'),
            subject uuid NOT NULL,
            source text NOT NULL CHECK(source ~ '^[0-9a-f-]{36,64}$'),
            projection_root varchar(64) NOT NULL CHECK(projection_root ~ '^[0-9a-f]{64}$'),
            outcome text NOT NULL CHECK(outcome IN ('confirmed','contradicted','unavailable')),
            reason text NOT NULL CHECK(reason ~ '^[a-z_]{1,64}$'),
            query_id uuid NOT NULL, observed_at timestamptz NOT NULL,
            live_revision bigint CHECK(live_revision>=0),
            CHECK(outcome<>'unavailable' OR live_revision IS NULL),
            PRIMARY KEY(restore_id,dependency,subject)
        )
    """)
    )
    connection.execute(text("REVOKE ALL ON quarantine.live_observations FROM PUBLIC"))
    quoted = connection.dialect.identifier_preparer.quote(reader)
    connection.exec_driver_sql(  # noqa: S608 -- protected operator identifier, dialect quoted.
        f"GRANT SELECT ON quarantine.live_observations TO {quoted}"
    )


def _store(
    settings: RestoreSettings,
    restore: UUID,
    root: str,
    dependency: str,
    source: str,
    observations: Sequence[_Observation],
) -> None:
    """Replace every earlier answer of one dependency, unless the projection changed."""
    with open_restore_target(settings, write=True) as (connection, _):
        if _projection_root(connection, restore, lock=True) != root:
            raise ServiceFault("restore_projection_changed", 409)
        _create(connection, settings.reader_database.role)
        connection.execute(
            text(
                "DELETE FROM quarantine.live_observations "
                "WHERE restore_id=:restore AND dependency=:dependency"
            ),
            {"restore": restore, "dependency": dependency},
        )
        if not observations:
            return
        connection.execute(
            text(
                "INSERT INTO quarantine.live_observations VALUES(:restore,:dependency,"
                ":subject,:source,:root,:outcome,:reason,:query,:observed,:revision)"
            ),
            [
                {
                    "restore": restore,
                    "dependency": dependency,
                    "subject": value.subject,
                    "source": source,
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


def reconcile_memberships(settings: RestoreSettings, client: NetworkClient) -> dict[str, Any]:
    """Ask the live network about each restored member, then replace the earlier answers.

    No SQL transaction stays open during a query. The answers are refused when the
    projection changed in the meantime. An unavailable answer also replaces an earlier
    confirmation, because that one is no longer fresh.
    """
    try:
        restore, root, members = _restored_members(settings, client.network_id)
        _store(
            settings,
            restore,
            root,
            "membership",
            str(client.network_id),
            _query(client, members),
        )
        return inspect_live_observations(settings, "membership")
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("restore_reconciliation_unavailable") from None


def _unproven_jobs(settings: RestoreSettings) -> tuple[UUID, str, list[UUID]]:
    """Read every restored job that has no recorded stop, also when its channel is revoked."""
    with open_restore_target(settings) as (connection, metadata):
        if metadata.authority_kind != "agent":
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        restore = UUID(metadata.restore_id)
        root = _projection_root(connection, restore)
        jobs = {
            UUID(row["job"]["jobId"])
            for family in ("worker_jobs", "worker_history", "decision_jobs")
            for row in _records(connection, restore, family)
            if row["job"]["state"] != "stopped"
        }
    return restore, root, _bounded(sorted(jobs))


# An absent job proves nothing. A delayed launch can still arrive, and the supervisor
# can have lost its own state.
_STOPS: dict[str, tuple[Outcome, str]] = {
    "stopped": ("confirmed", "stop_observed"),
    "never_started": ("confirmed", "never_started"),
    "running": ("contradicted", "worker_running"),
}


def _observe_jobs(client: LauncherClient, jobs: Sequence[UUID]) -> list[_Observation]:
    deadline = time.monotonic() + RECONCILIATION_SECONDS
    result = []
    for job in jobs:
        outcome: tuple[Outcome, str] = ("unavailable", "supervisor_unavailable")
        try:
            if time.monotonic() < deadline:
                answer = client.call("observe", {"jobId": str(job)})
                state = answer.get("observation") if set(answer) == {"observation"} else None
                outcome = _STOPS.get(str(state), ("unavailable", "stop_not_proven"))
        except ServiceFault:
            pass
        # The query has no payload, so this ID names only the local observation.
        result.append(_Observation(job, *outcome, uuid4(), datetime.now(UTC)))
    return result


def reconcile_worker_stops(
    settings: RestoreSettings, connection: LauncherConnection
) -> dict[str, Any]:
    """Ask the installed supervisor about each restored job without a recorded stop.

    ``connection`` needs an observer certificate, which can start and stop nothing. Only
    direct stop evidence confirms. No result releases capacity or ends a job.
    """
    try:
        restore, root, jobs = _unproven_jobs(settings)
        client = LauncherClient(connection)
        authority = _read_file(Path(connection.ca_file), 65536, private=False, integrity=True)
        source = hashlib.sha256(connection.origin.encode() + b"\x00" + authority).hexdigest()
        _store(settings, restore, root, "worker_stop", source, _observe_jobs(client, jobs))
        return inspect_live_observations(settings, "worker_stop")
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("restore_reconciliation_unavailable") from None


@dataclass(frozen=True)
class _Child:
    """Name one restored request to a peer by its original identity."""

    action: UUID
    provider: UUID
    request: UUID
    task: str | None


def _open_children(settings: RestoreSettings) -> tuple[UUID, str, str, list[_Child]]:
    """Read every restored request that may still hold a reservation at a peer."""
    with open_restore_target(settings) as (connection, metadata):
        if metadata.authority_kind != "agent":
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        restore = UUID(metadata.restore_id)
        root = _projection_root(connection, restore)
        children = []
        for row in _records(connection, restore, "work_attempts"):
            record = row["record"]
            # A request without a claim was never sent. A stopped child can still have
            # an unknown effect, and that also holds the reservation.
            ended = record.get("childState") == "never_accepted" or (
                record.get("childState") == "finished"
                and record.get("childExternalEffectState", "unknown") != "unknown"
            )
            if "claimId" not in record or ended:
                continue
            reference = record.get("childTaskRef") or record.get("decision", {}).get("taskRef")
            children.append(
                _Child(
                    UUID(row["action_id"]),
                    UUID(row["provider_id"]),
                    UUID(row["request_id"]),
                    reference["taskId"] if reference is not None else None,
                )
            )
    return restore, root, metadata.authority_id, _bounded(children)


def _judge_child(client: WorkClient, child: _Child) -> tuple[Outcome, str]:
    """Read the peer's decision and task; send no message, stop or second request."""
    return _judge_decision(client, client.request(child.request), child.task)


def _judge_decision(
    client: WorkClient, decision: dict[str, Any], known: str | None
) -> tuple[Outcome, str]:
    if decision["decision"] == "pending":
        return "contradicted", "request_open"
    if decision["decision"] != "accepted":
        if known is not None:
            return "contradicted", "identity_conflict"
        return "confirmed", "never_accepted"
    task = decision["taskRef"]["taskId"]
    if known is not None and known != task:
        return "contradicted", "identity_conflict"
    view = client.task(UUID(task))
    if not task_stopped(view):
        return "contradicted", "child_active"
    if not task_settled(view):
        return "contradicted", "child_effect_unknown"
    return "confirmed", "child_settled"


@dataclass(frozen=True)
class _Allocation:
    """Name one restored unit to its provider by the original request identity."""

    action: UUID
    provider: UUID
    requester: UUID
    binding: dict[str, Any]
    task: str | None


def _held_allocations(settings: RestoreSettings) -> tuple[UUID, str, str, list[_Allocation]]:
    """Read every unit of this root authority that still holds its reservation."""
    with open_restore_target(settings) as (connection, metadata):
        if metadata.authority_kind != "agent":
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        restore = UUID(metadata.restore_id)
        root = _projection_root(connection, restore)
        held = []
        for row in _records(connection, restore, "request_allocations"):
            if not row["reservation_held"]:
                continue
            binding = row["record"]["binding"]
            reference = row["record"]["acceptanceObservation"].get("taskRef")
            held.append(
                _Allocation(
                    UUID(row["allocation_id"]),
                    UUID(binding["recipientAgentId"]),
                    UUID(binding["requesterAgentId"]),
                    binding,
                    reference["taskId"] if reference is not None else None,
                )
            )
    return restore, root, metadata.authority_id, _bounded(held)


def _judge_allocation(client: WorkClient, held: _Allocation) -> tuple[Outcome, str]:
    """Read the provider's own decision as the root owner; charge and claim nothing."""
    decision = client.request(UUID(held.binding["requestId"]), requester=held.requester)
    if decision["decision"] == "accepted" and not accepted_binding(
        decision["acceptedTerms"], held.action, held.binding
    ):
        return "contradicted", "identity_conflict"
    return _judge_decision(client, decision, held.task)


def reconcile_children(
    settings: RestoreSettings, peers: Mapping[UUID, WorkClient]
) -> dict[str, Any]:
    """Ask each named peer about the restored requests that have no recorded end.

    ``peers`` has one operator-configured client for each provider. The peer accepts
    only the requester of the original request. A peer that does not know a request
    proves nothing, so the reservation stays held.
    """
    return _reconcile_peers(settings, peers, "child", _open_children, _judge_child)


def reconcile_allocations(
    settings: RestoreSettings, peers: Mapping[UUID, WorkClient]
) -> dict[str, Any]:
    """Ask each provider about the units that this restored root authority still holds.

    The provider lets the owner of the root goal read the original request. The query
    does not use the reconcile operation of the authority, because that one records a
    new observation. No answer releases a unit or gives one back.
    """
    return _reconcile_peers(settings, peers, "allocation", _held_allocations, _judge_allocation)


def _reconcile_peers[Subject: (_Child, _Allocation)](
    settings: RestoreSettings,
    peers: Mapping[UUID, WorkClient],
    dependency: Dependency,
    read: Callable[[RestoreSettings], tuple[UUID, str, str, list[Subject]]],
    judge: Callable[[WorkClient, Subject], tuple[Outcome, str]],
) -> dict[str, Any]:
    """Ask within one deadline; a failed or missing peer changes only its own answers."""
    try:
        restore, root, authority, children = read(settings)
        if any(
            provider != client.provider or str(client.requester) != authority
            for provider, client in peers.items()
        ):
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        deadline = time.monotonic() + RECONCILIATION_SECONDS
        observations = []
        for child in children:
            client = peers.get(child.provider)
            outcome: tuple[Outcome, str] = (
                "unavailable",
                "peer_unavailable" if client is not None else "peer_not_configured",
            )
            if client is not None and time.monotonic() < deadline:
                try:
                    outcome = judge(client, child)
                except IdentityDenied, ServiceFault:
                    pass
            observations.append(_Observation(child.action, *outcome, uuid4(), datetime.now(UTC)))
        source = hashlib.sha256(
            rfc8785.dumps(sorted([str(key), value.origin] for key, value in peers.items()))
        ).hexdigest()
        _store(settings, restore, root, dependency, source, observations)
        return inspect_live_observations(settings, dependency)
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("restore_reconciliation_unavailable") from None


@dataclass(frozen=True)
class SentAction:
    """Name one action that the restored agent may have sent, without its private input."""

    action_id: UUID
    request_sha256: str
    claimed_at: datetime | None


@dataclass(frozen=True)
class EffectAnswer:
    """Repeat the original identity, so that an answer about another action is refused."""

    action_id: UUID
    request_sha256: str
    effect: Literal["applied", "not_applied", "unknown"]
    observed_at: datetime


class EffectQuery(Protocol):
    """Read what the destination knows about one original action, and send nothing again.

    The operator installs the query with the original destination and account. It returns
    ``None`` for an action of another adapter. A successful status alone is no evidence,
    and "not found" is ``unknown`` unless the destination guarantees a final answer.
    """

    def observe(self, action: SentAction) -> EffectAnswer | None:
        """Look up the original action within a short time limit of its own."""
        ...


def _unknown_effects(settings: RestoreSettings) -> tuple[UUID, str, list[SentAction]]:
    """Read every sent action whose effect the source never learned."""
    with open_restore_target(settings) as (connection, metadata):
        if metadata.authority_kind != "agent":
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        restore = UUID(metadata.restore_id)
        root = _projection_root(connection, restore)
        known = {
            row["action_id"] for row in _records(connection, restore, "action_reconciliations")
        }
        actions = [
            SentAction(
                UUID(row["action_id"]),
                row["request_sha256"],
                datetime.fromisoformat(row["claimed_at"]) if row["claimed_at"] else None,
            )
            for row in _records(connection, restore, "broker_actions")
            if row["claim_id"] is not None
            and row["action_id"] not in known
            and (row["receipt"] or {}).get("effectState", "unknown") == "unknown"
        ]
    return restore, root, _bounded(actions)


def _judge_effect(action: SentAction, answers: Sequence[EffectAnswer]) -> tuple[Outcome, str]:
    """Accept one known effect of this exact action; two different ones prove nothing."""
    now = datetime.now(UTC)
    for answer in answers:
        if (answer.action_id, answer.request_sha256) != (action.action_id, action.request_sha256):
            return "contradicted", "identity_conflict"
        if (
            answer.effect not in {"applied", "not_applied", "unknown"}
            or answer.observed_at > now
            or (action.claimed_at is not None and answer.observed_at < action.claimed_at)
        ):
            return "unavailable", "effect_answer_invalid"
    known = {answer.effect for answer in answers} - {"unknown"}
    if len(known) > 1:
        return "contradicted", "effect_conflict"
    if not known:
        return "unavailable", "effect_unknown"
    return "confirmed", f"effect_{known.pop()}"


def reconcile_effects(
    settings: RestoreSettings, queries: Mapping[str, EffectQuery]
) -> dict[str, Any]:
    """Ask the installed adapters about each sent action that has an unknown effect.

    ``queries`` names each query by the SHA-256 of its reviewed definition. The backup does
    not hold the adapter of an action, so each query decides which actions are its own.
    """
    try:
        if not 1 <= len(queries) <= 64:
            raise ServiceFault("invalid_restore_reconciliation", 400)
        source = hashlib.sha256(rfc8785.dumps(sorted(queries))).hexdigest()
        restore, root, actions = _unknown_effects(settings)
        deadline = time.monotonic() + RECONCILIATION_SECONDS
        observations = []
        for action in actions:
            outcome: tuple[Outcome, str] = ("unavailable", "adapter_unavailable")
            if time.monotonic() < deadline:
                try:
                    answers = [query.observe(action) for query in queries.values()]
                    outcome = _judge_effect(action, [value for value in answers if value])
                except Exception:  # noqa: BLE001 -- one failed adapter proves nothing.
                    outcome = ("unavailable", "adapter_unavailable")
            observations.append(
                _Observation(action.action_id, *outcome, uuid4(), datetime.now(UTC))
            )
        _store(settings, restore, root, "external_effect", source, observations)
        return inspect_live_observations(settings, "external_effect")
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("restore_reconciliation_unavailable") from None


def _copies(
    settings: RestoreSettings,
) -> tuple[UUID, str, str, list[dict[str, Any]], set[str]]:
    """Read every restored configuration copy, and the copies that the source quarantined."""
    with open_restore_target(settings) as (connection, metadata):
        if metadata.authority_kind != "network":
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        restore = UUID(metadata.restore_id)
        root = _projection_root(connection, restore)
        copies = list(_records(connection, restore, "network_configuration_retention"))
        quarantined = {
            row["record_key"]
            for row in _records(connection, restore, "retention_quarantine")
            if row["kind"] == "network_configuration"
        }
    return restore, root, metadata.authority_id, _bounded(copies), quarantined


def _judge_copy(copy: dict[str, Any], live: dict[str, Any]) -> tuple[Outcome, str]:
    """Require the original owner, recipient and clocks; the owner can only shorten them."""
    if live["originalOwnerId"] != copy["source_owner_id"]:
        return "contradicted", "owner_changed"
    if live["recipientPrincipalId"] != copy["recipient_principal_id"]:
        return "contradicted", "recipient_conflict"
    for name, column in (
        ("originalCollectedAt", "source_collected_at"),
        ("originalDeleteBy", "source_original_delete_by"),
    ):
        # A copy or an owner without a known clock has no provable end.
        if live[name] is None or copy[column] is None:
            return "contradicted", "clock_unknown"
        if datetime.fromisoformat(live[name]) != datetime.fromisoformat(copy[column]):
            return "contradicted", "clock_conflict"
    now = datetime.now(UTC)
    if live["state"] == "expired" or now >= min(
        datetime.fromisoformat(live["deleteBy"]),
        datetime.fromisoformat(copy["effective_delete_by"]),
    ):
        return "contradicted", "copy_expired"
    if live["state"] != "active":
        return "contradicted", "copy_not_active"
    return "confirmed", "copy_active"


def reconcile_configuration_copies(
    settings: RestoreSettings, owners: Mapping[UUID, ConfigurationClaimClient]
) -> dict[str, Any]:
    """Ask each original owner whether the restored network may still hold its copy.

    ``owners`` has one operator-configured client for each source agent, with the identity
    of the registered network service. The query reads the retention bounds. It makes no
    copy claim, so a later publication still needs a fresh permission from the owner.
    """
    try:
        restore, root, network, copies, quarantined = _copies(settings)
        if any(agent != client.agent for agent, client in owners.items()):
            raise ServiceFault("restore_reconciliation_mismatch", 409)
        deadline = time.monotonic() + RECONCILIATION_SECONDS
        observations = []
        for copy in copies:
            client = owners.get(UUID(copy["agent_id"]))
            outcome: tuple[Outcome, str] = (
                "unavailable",
                "owner_unavailable" if client is not None else "owner_not_configured",
            )
            if copy["body_id"] in quarantined:
                outcome = ("contradicted", "restored_quarantine")
            elif client is not None and time.monotonic() < deadline:
                request = {
                    "networkId": network,
                    "configurationRef": {key: copy[key] for key in ("name", "version", "sha256")},
                }
                try:
                    outcome = _judge_copy(copy, client.retention(request, deadline=deadline))
                except IdentityDenied, ServiceFault:
                    pass
            subject = UUID(copy["body_id"])
            observations.append(_Observation(subject, *outcome, uuid4(), datetime.now(UTC)))
        source = hashlib.sha256(
            rfc8785.dumps(sorted(client.base for client in owners.values()))
        ).hexdigest()
        _store(settings, restore, root, "configuration_copy", source, observations)
        return inspect_live_observations(settings, "configuration_copy")
    except SQLAlchemyError, OSError, ValueError, TypeError, KeyError:
        raise ServiceFault("restore_reconciliation_unavailable") from None


def inspect_live_observations(
    settings: RestoreSettings,
    dependency: Dependency,
    *,
    limit: int = 25,
    after: UUID | None = None,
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
                        "AND projection_root=:root AND dependency=:dependency ORDER BY subject"
                    ),
                    {"restore": restore, "root": root, "dependency": dependency},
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
                        "source": row["source"],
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
