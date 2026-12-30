"""Broker bounded inline disclosure through every original authority exactly once.

This installed compatibility seam accepts no caller-supplied authority assertions
or endpoints. Production worker/session and physical streaming adapters remain
with their owning tickets. A retained offer or repeated online claim is history,
not a new dispatch permit: only a durable local non-reclaimable claim starts I/O.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, cast
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.disclosure import disclosure_digest
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import bounded_model
from mycelial.services.approvals import ApprovalStore
from mycelial.services.authority import LiveAuthority, MembershipPermit
from mycelial.services.contracts import validate_record
from mycelial.services.disclosure_client import DisclosureClient
from mycelial.services.history_retention import pin_history, require_history
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.peer_access import require_peer
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_action_change_base import action_clock
from mycelial.services.recovery_disclosure_changes import (
    DisclosureActionCapture,
    disclosure_plan_clock,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    publish_records,
    require_record,
)
from mycelial.services.restore_gate import require_restored_class
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, check_disk

if TYPE_CHECKING:
    from mycelial.services.artifacts import ArtifactStore

DECISION_RESERVE_BYTES = 65536
SEND_CONTROL_BYTES = 8192
CHUNK_BYTES = 65536
_ACTION_FAMILY: Final = "disclosure_sends"


def _digest(value: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _timestamp(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class OriginalAuthorityPermit:
    """Expire the entire online guard, including later membership and local checks."""

    expires_at: datetime
    started: float

    def assert_current(self) -> None:
        """Never release bytes using an early original check older than five seconds."""
        if time.monotonic() - self.started >= 5 or datetime.now(UTC) >= self.expires_at:
            raise ServiceFault("authority_expired", 403)


@dataclass(frozen=True)
class DisclosureScope:
    """Project fresh authority from an installed adapter's actual durable context.

    The adapter authenticates the opaque session and reads current context on
    every call. Start/end and scope identity belong to the original authority,
    never a retry instant. No HTTP/worker message can construct this object.
    """

    scope_id: UUID
    identity: AuthenticatedIdentity
    context: dict[str, Any]
    recipient_agent_id: UUID
    started_at: datetime
    ends_at: datetime
    artifact_ids: frozenset[UUID]
    purposes: frozenset[str]
    inherited_limits: tuple[dict[str, int], ...] = ()
    dispatch_allowed: bool = True


ContextAuthority = Callable[[Connection, object], DisclosureScope]


@dataclass(frozen=True)
class DisclosureOffer:
    """Carry bounded control bindings and decision references, never raw content or permission."""

    _binding: bytes = field(repr=False)
    _decisions: bytes = field(repr=False)

    @property
    def binding(self) -> dict[str, Any]:
        """Return an independent copy; receiver/sender recheck it at original authorities."""
        return cast(dict[str, Any], json.loads(self._binding))

    @property
    def decisions(self) -> list[dict[str, Any]]:
        """Return minimal original-authority identities and exact decision references."""
        return cast(list[dict[str, Any]], json.loads(self._decisions))


class AuthorityClients:
    """Pin operator/directory-selected TLS clients; received records never select URLs."""

    def __init__(self, clients: Mapping[UUID, DisclosureClient]) -> None:
        """Snapshot a finite trusted mapping with exact original-agent bindings."""
        if len(clients) > 64 or any(key != client.agent for key, client in clients.items()):
            raise ValueError("invalid_disclosure_authorities")
        self.clients = MappingProxyType(dict(clients))

    def client(self, agent: str) -> DisclosureClient:
        """Unknown authority waits rather than fetching a peer-selected endpoint."""
        client = self.clients.get(UUID(agent))
        if client is None:
            raise ServiceFault("disclosure_authority_unavailable")
        return client


def _request(binding: dict[str, Any], origin: dict[str, Any]) -> dict[str, Any]:
    request = {
        key: binding[key]
        for key in (
            "transferId",
            "actionId",
            "senderAgentId",
            "recipientAgentId",
            "context",
            "dataSha256",
            "purpose",
            "deleteBy",
            "completeBy",
        )
    }
    request["originRef"] = origin
    validate_record("DisclosureRequest", request)
    return request


def _check_decision(
    offer: DisclosureOffer, decision: dict[str, Any], record: dict[str, Any], *, claimed: bool
) -> None:
    expected = _request(offer.binding, decision["originRef"])
    if (
        record["request"] != expected
        or record["disclosureId"] != decision["disclosureId"]
        or record["requestSha256"] != decision["requestSha256"]
        or disclosure_digest(expected) != decision["requestSha256"]
    ):
        raise ServiceFault("disclosure_binding_changed", 403)
    if claimed and (
        record["state"] != "approved"
        or record["claimState"] != "claimed"
        or record["claimedByAgentId"] != offer.binding["recipientAgentId"]
        or datetime.now(UTC) >= datetime.fromisoformat(record["expiresAt"])
    ):
        raise ServiceFault("disclosure_unavailable", 403)


def _check_origins(offer: DisclosureOffer) -> None:
    expected = {rfc8785.dumps(origin) for origin in offer.binding["originRefs"]}
    observed = {rfc8785.dumps(decision["originRef"]) for decision in offer.decisions}
    if (
        not expected
        or len(expected) > 64
        or expected != observed
        or len(expected) != len(offer.binding["originRefs"])
        or len(observed) != len(offer.decisions)
    ):
        raise ServiceFault("disclosure_binding_changed", 403)


class DisclosureRecipient:
    """Claim each permission with the recipient's own credentials, not sender assertions."""

    def __init__(self, agent_id: UUID, clients: Mapping[UUID, DisclosureClient]) -> None:
        """Use the recipient's own registered agent identity and trusted authority map."""
        self.agent_id, self.authorities = agent_id, AuthorityClients(clients)

    def claim(self, offer: DisclosureOffer) -> datetime:
        """Verify every origin online; claiming neither accepts work nor fetches input."""
        return self._check(offer, claim=True)

    def verify(self, offer: DisclosureOffer) -> datetime:
        """Read every current original claim again; a saved receipt is never authority."""
        return self._check(offer, claim=False)

    def _check(self, offer: DisclosureOffer, *, claim: bool) -> datetime:
        _check_origins(offer)
        if offer.binding["recipientAgentId"] != str(self.agent_id):
            raise ServiceFault("forbidden", 403)
        binding = offer.binding
        ends = min(datetime.fromisoformat(binding[key]) for key in ("completeBy", "deleteBy"))
        if binding["context"]["kind"] == "task":
            ends = min(ends, datetime.fromisoformat(binding["context"]["completeBy"]))
        started = time.monotonic()
        deadline = started + 5

        def inspect(decision: dict[str, Any]) -> datetime:
            if time.monotonic() >= deadline or datetime.now(UTC) >= ends:
                raise ServiceFault("authority_expired", 403)
            client = self.authorities.client(decision["originRef"]["authorityAgentId"])
            request = _request(binding, decision["originRef"])
            if disclosure_digest(request) != decision["requestSha256"]:
                raise ServiceFault("disclosure_binding_changed", 403)
            if claim:
                # The owning claim checks current authority and returns the exact
                # retained decision atomically. A preceding read adds a second
                # network round trip without preserving authority across it.
                record = client.claim(UUID(decision["disclosureId"]), request, deadline=deadline)
            else:
                record = client.read(UUID(decision["disclosureId"]), deadline=deadline)
            _check_decision(offer, decision, record, claimed=True)
            return datetime.fromisoformat(record["expiresAt"])

        # Independent authorities may be slow without being unavailable. Bound
        # fan-out to four; token exchange and HTTP share ONE absolute deadline.
        # No receipt or bytes can escape unless every result passes its binding.
        decisions = offer.decisions
        with ThreadPoolExecutor(max_workers=min(4, len(decisions))) as checks:
            expiries = list(checks.map(inspect, decisions))
        ends = min(ends, *expiries)
        if time.monotonic() - started >= 5 or datetime.now(UTC) >= ends:
            raise ServiceFault("authority_expired", 403)
        return ends


class DisclosureStream(Protocol):
    """Expose only bounded guarded bytes/provenance to an installed recipient transport."""

    position: int

    @property
    def retention(self) -> dict[str, Any]:
        """Return guarded original-authority provenance."""
        ...

    @property
    def complete(self) -> bool:
        """Report whether every declared byte was handed off."""
        ...

    def read(self, size: int = CHUNK_BYTES) -> bytes:
        """Return at most one chunk after fresh authority checks."""
        ...

    def close(self) -> None:
        """Release transport resources without granting another dispatch."""
        ...


class InlineDisclosureStream:
    """Hand off bounded immutable bytes only after a fresh guard at each read boundary."""

    def __init__(self, data: bytes, retention: dict[str, Any], guard: Callable[[], None]) -> None:
        """Keep the private buffer inside the installed transport boundary."""
        self._data, self._retention, self._guard = data, rfc8785.dumps(retention), guard
        self.position = 0

    @property
    def retention(self) -> dict[str, Any]:
        """Apply the same permission fence before exposing private lineage/classification."""
        self._guard()
        return cast(dict[str, Any], json.loads(self._retention))

    @property
    def complete(self) -> bool:
        """Report local handoff progress without claiming remote durable processing."""
        return self.position == len(self._data)

    def read(self, size: int = CHUNK_BYTES) -> bytes:
        """Recheck current authority before each bounded disclosure; never refresh its age."""
        if type(size) is not int or not 1 <= size <= CHUNK_BYTES:
            raise ServiceFault("invalid_request", 400)
        self._guard()
        data = self._data[self.position : self.position + size]
        self.position += len(data)
        return data

    def close(self) -> None:
        """Inline streams own no descriptors or transfer-pool reservations."""


@dataclass(frozen=True)
class DisclosureTarget:
    """Bind a reviewed installed transport to exactly one recipient; never load it from input."""

    agent_id: UUID
    deliver: Callable[[DisclosureOffer, DisclosureStream], None] = field(repr=False)


@dataclass(frozen=True)
class DisclosureSendRecord:
    """Separate durable dispatch evidence from task outcomes or data recall."""

    action_id: UUID
    transfer_id: UUID
    state: str
    outcome: str | None
    dispatch_claim_id: UUID | None


class DisclosureBroker:
    """Serialize exact local intent and one dispatch; every original authority must agree."""

    def __init__(
        self,
        store: ControlStore,
        clients: Mapping[UUID, DisclosureClient],
        *,
        target: DisclosureTarget | None = None,
        authority: LiveAuthority | None = None,
        context_authority: ContextAuthority | None = None,
        compatibility_only: bool = False,
        artifacts: ArtifactStore | None = None,
    ) -> None:
        """Remain closed until an installed caller supplies authenticated current context."""
        self.store, self.target, self.authority = store, target, authority
        self.artifacts = artifacts
        self.context_authority, self.compatibility_only = context_authority, compatibility_only
        self.authorities = AuthorityClients(clients)
        self.origins, self.policy, self.approvals = (
            OriginStore(store),
            PolicyStore(store),
            ApprovalStore(store),
        )
        self.actions = DisclosureActionCapture(store, _ACTION_FAMILY)

    def _scope(self, connection: Connection, session: object) -> DisclosureScope:
        if not self.compatibility_only or self.context_authority is None or self.target is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        self.origins.lock(connection)
        scope = self.context_authority(connection, session)
        validate_record("ExecutionContext", bounded_model(scope.context))
        require_peer(
            self.store,
            connection,
            scope.identity,
            "peer:disclosure:request",
            agent=self.store.settings.instance_id,
        )
        if (
            scope.recipient_agent_id != self.target.agent_id
            or scope.started_at.tzinfo is None
            or scope.ends_at.tzinfo is None
            or scope.started_at > datetime.now(UTC)
            or len(scope.artifact_ids) > 64
            or len(scope.purposes) > 64
            or len(scope.inherited_limits) > 8
        ):
            raise ServiceFault("context_unavailable", 403)
        return replace(
            scope,
            context=bounded_model(scope.context),
            artifact_ids=frozenset(scope.artifact_ids),
            purposes=frozenset(scope.purposes),
            inherited_limits=tuple(
                cast(dict[str, int], bounded_model(values)) for values in scope.inherited_limits
            ),
        )

    def _load(self, connection: Connection, action: UUID, scope: DisclosureScope) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT s.*,p.body,p.decisions FROM control.disclosure_sends s LEFT JOIN "
                    "payload.disclosure_sends p USING(action_id) WHERE s.action_id=:id"
                ),
                {"id": action},
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or row["scope_id"] != scope.scope_id
            or row["principal_id"] != scope.identity.principal_id
        ):
            raise ServiceFault("not_found", 404)
        result = dict(row)
        require_record(self.store, connection, "disclosure_send", str(action))
        require_history(
            connection,
            row["created_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            origin=row["artifact_id"],
        )
        if row["body"] is None or _digest(dict(row["body"])) != row["body_sha256"]:
            raise ServiceFault("content_expired", 410)
        self.actions.require(connection, result)
        return result

    def _publish_existing(
        self,
        session: object,
        action: UUID,
        *,
        transfer: UUID | None = None,
        artifact: UUID | None = None,
    ) -> None:
        """Publish only the current authorized source relay, with no external dispatch."""
        with self.store.pools.ordinary.begin() as connection:
            scope = self._scope(connection, session)
            row = connection.execute(
                text(
                    "SELECT scope_id,principal_id,body_sha256,recovery_action_change_id,"
                    "approval_id,transfer_id,artifact_id FROM control.disclosure_sends "
                    "WHERE action_id=:id"
                ),
                {"id": action},
            ).one_or_none()
            if row is None:
                return
            if row.scope_id != scope.scope_id or row.principal_id != scope.identity.principal_id:
                raise ServiceFault("not_found", 404)
            if (transfer is not None and row.transfer_id != transfer) or (
                artifact is not None and row.artifact_id != artifact
            ):
                raise ServiceFault("conflict", 409)
        records = (RecordAdmission("disclosure_send", str(action), row.body_sha256),)
        publish_records(self.store, records)
        if row.approval_id is not None:
            self.approvals.publish(row.approval_id)
        if row.recovery_action_change_id is not None:
            self.actions.publish(row.recovery_action_change_id)

    @staticmethod
    def _offer(row: dict[str, Any]) -> DisclosureOffer:
        if row["decisions"] is None:
            raise ServiceFault("disclosure_not_prepared", 409)
        body = {
            key: row["body"][key]
            for key in (
                "actionId",
                "transferId",
                "senderAgentId",
                "recipientAgentId",
                "context",
                "dataSha256",
                "purpose",
                "deleteBy",
                "completeBy",
                "originRefs",
            )
        }
        offer = DisclosureOffer(rfc8785.dumps(body), rfc8785.dumps(row["decisions"]))
        _check_origins(offer)
        return offer

    @staticmethod
    def _record(row: dict[str, Any]) -> DisclosureSendRecord:
        return DisclosureSendRecord(
            row["action_id"], row["transfer_id"], row["state"], row["outcome"], row["claim_id"]
        )

    def _binding(self, row: dict[str, Any]) -> dict[str, Any]:
        body = row["body"]
        return {
            "ownerId": self.store.settings.owner_id,
            "agentId": self.store.settings.instance_id,
            "actionId": str(row["action_id"]),
            "context": body["context"],
            "recipientRef": f"disclosure-send:{row['action_id']}:{row['recipient_id']}",
            "operationKind": "share.input",
            "parametersSha256": row["body_sha256"],
            "dataSha256": body["dataSha256"],
            "policyRef": row["policy_ref"],
            "authorityEndsAt": body["completeBy"],
        }

    def _guard(
        self,
        connection: Connection,
        row: dict[str, Any],
        scope: DisclosureScope,
        *,
        phase: Literal["prepare", "claim", "io"],
    ) -> tuple[datetime, RegisteredContent]:
        body = row["body"]
        if phase in {"claim", "io"}:
            if scope.dispatch_allowed is not True:
                raise ServiceFault("enclosing_action_unclaimed", 403)
            check_disk(connection, dispatch=True)
        if row["artifact_id"] not in scope.artifact_ids or body["purpose"] not in scope.purposes:
            raise ServiceFault("context_unavailable", 403)
        source = self.origins.describe(connection, row["artifact_id"])
        if (
            body["purpose"] not in scope.purposes
            or body["context"] != scope.context
            or body["authorityStartedAt"] != _timestamp(scope.started_at)
            or body["recipientAgentId"] != str(scope.recipient_agent_id)
            or body["dataSha256"] != source.origin_ref["sha256"]
            or body["retentionSha256"] != _digest(source.retention)
            or not source.control_retention_allowed
        ):
            raise ServiceFault("context_unavailable", 403)
        limits = self.policy.limits(connection, list(scope.inherited_limits))
        ends = min(
            datetime.fromisoformat(body["completeBy"]),
            scope.ends_at,
            scope.started_at + timedelta(seconds=limits["completionSeconds"]),
            datetime.fromisoformat(source.retention["deleteBy"]),
        )
        if datetime.now(UTC) >= ends:
            raise ServiceFault("authority_expired", 403)
        self.policy.require_inline_input(connection, body["purpose"])
        snapshot = self.policy.decide(
            connection,
            "share.input",
            {
                "/data/classification": source.retention["classification"],
                "/identity/ownerId": self.store.settings.owner_id,
                "/identity/agentId": self.store.settings.instance_id,
                "/recipient/agentId": str(scope.recipient_agent_id),
                "/context/completeBy": _timestamp(ends),
            },
        )
        if (
            snapshot.activation_id != row["policy_activation_id"]
            or snapshot.revision != row["policy_revision"]
        ):
            raise ServiceFault("policy_changed", 403)
        if row["approval_id"] is None:
            self.policy.assert_current(connection, snapshot)
        elif snapshot.decision.effect != "require_approval":
            raise ServiceFault("policy_changed", 403)
        elif phase == "claim":
            if not self.approvals.ready(connection, row["approval_id"], self._binding(row)):
                raise ServiceFault("approval_pending", 403)
        elif phase == "io":
            ends = min(
                ends,
                self.approvals.assert_consumed(
                    connection,
                    row["approval_id"],
                    self._binding(row),
                    row["claim_id"],
                    approval_seconds=limits["approvalSeconds"],
                ),
            )
        return ends, source

    def prepare(
        self, session: object, action: UUID, transfer: UUID, artifact: UUID, *, purpose: str
    ) -> DisclosureOffer:
        """Resolve original retention authority before retaining exact local send intent.

        Original-authority requests are themselves idempotent by exact action and
        origin. No protected byte is dispatched until a separate durable local
        claim, so a crash during these lookups needs no speculative local tombstone.
        """
        try:
            self._publish_existing(session, action, transfer=transfer, artifact=artifact)
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                if artifact not in scope.artifact_ids or purpose not in scope.purposes:
                    raise ServiceFault("context_unavailable", 403)
                source = self.origins.describe(connection, artifact)
                existing = connection.execute(
                    text("SELECT action_id FROM control.disclosure_sends WHERE action_id=:id"),
                    {"id": action},
                ).scalar_one_or_none()
                prior = self._load(connection, action, scope) if existing is not None else None
                limits = self.policy.limits(connection, list(scope.inherited_limits))
                ends = (
                    min(
                        scope.ends_at,
                        scope.started_at + timedelta(seconds=limits["completionSeconds"]),
                        datetime.fromisoformat(source.retention["deleteBy"]),
                    )
                    if prior is None
                    else datetime.fromisoformat(prior["body"]["completeBy"])
                )
                body = {
                    "actionId": str(action),
                    "transferId": str(transfer),
                    "artifactId": str(artifact),
                    "senderAgentId": self.store.settings.instance_id,
                    "recipientAgentId": str(scope.recipient_agent_id),
                    "context": bounded_model(scope.context),
                    "authorityStartedAt": _timestamp(scope.started_at),
                    "dataSha256": source.origin_ref["sha256"],
                    "retentionSha256": _digest(source.retention),
                    "purpose": purpose,
                    "deleteBy": source.retention["deleteBy"],
                    "completeBy": _timestamp(ends),
                    "originRefs": source.retention["originRefs"],
                }
                _request(body, source.retention["originRefs"][0])
                if prior is not None:
                    if prior["body_sha256"] != _digest(body):
                        raise ServiceFault("conflict", 409)
                    self._guard(connection, prior, scope, phase="prepare")
                    return self._offer(prior)
                current, _ = self.policy.current(connection, "policy")
                snapshot = self.policy.decide(
                    connection,
                    "share.input",
                    {
                        "/data/classification": source.retention["classification"],
                        "/identity/ownerId": self.store.settings.owner_id,
                        "/identity/agentId": self.store.settings.instance_id,
                        "/recipient/agentId": str(scope.recipient_agent_id),
                        "/context/completeBy": _timestamp(ends),
                    },
                )
                if snapshot.decision.effect == "deny":
                    raise ServiceFault("policy_denied", 403)
                row = {
                    "action_id": action,
                    "scope_id": scope.scope_id,
                    "principal_id": scope.identity.principal_id,
                    "artifact_id": artifact,
                    "transfer_id": transfer,
                    "recipient_id": scope.recipient_agent_id,
                    "body_sha256": _digest(body),
                    "policy_activation_id": snapshot.activation_id,
                    "policy_revision": snapshot.revision,
                    "policy_ref": current["definitionRef"],
                    "approval_id": UUID(
                        bytes=uuid5(action, "disclosure-send-approval").bytes, version=4
                    )
                    if snapshot.decision.effect == "require_approval"
                    else None,
                    "claim_id": None,
                    "state": "prepared",
                    "outcome": None,
                    "revision": 1,
                    "body": body,
                    "decisions": None,
                    "recovery_action_change_id": None,
                }
                self._guard(connection, row, scope, phase="prepare")
            decisions = []
            for origin in body["originRefs"]:
                expected = _request(body, origin)
                record = self.authorities.client(origin["authorityAgentId"]).request(expected)
                if record["request"] != expected or record["requestSha256"] != disclosure_digest(
                    expected
                ):
                    raise ServiceFault("disclosure_binding_changed", 403)
                if record["state"] not in {"approved", "pending"}:
                    raise ServiceFault("disclosure_unavailable", 403)
                decisions.append(
                    {
                        "originRef": origin,
                        "disclosureId": record["disclosureId"],
                        "requestSha256": record["requestSha256"],
                    }
                )
            encoded = rfc8785.dumps(decisions)
            if len(encoded) > DECISION_RESERVE_BYTES:
                raise ServiceFault("payload_too_large", 413)
            records = (
                RecordAdmission(
                    "disclosure_send", str(action), row["body_sha256"], 1048576, (ends,), decisions
                ),
            )

            def authorize(connection: Connection) -> None:
                fresh_scope = self._scope(connection, session)
                self._guard(connection, row, fresh_scope, phase="prepare")

            prepare_records(self.store, records, authorize)
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                self._guard(connection, row, scope, phase="prepare")
                existing = connection.execute(
                    text("SELECT action_id FROM control.disclosure_sends WHERE action_id=:id"),
                    {"id": action},
                ).scalar_one_or_none()
                if existing is not None:
                    prior = self._load(connection, action, scope)
                    if prior["body_sha256"] != row["body_sha256"]:
                        raise ServiceFault("conflict", 409)
                    return self._offer(prior)
                bind_quota_owner(connection, uuid5(action, "disclosure-send"), row["body_sha256"])
                now = datetime.now(UTC)
                if now >= ends:
                    raise ServiceFault("authority_expired", 403)
                row.update(decisions=decisions, created_at=now)
                prepared = self.actions.prepare(connection, row, "disclosure_send_prepared", now)
                if prepared is not None:
                    row["created_at"] = disclosure_plan_clock(prepared)
                    if row["created_at"] > now or datetime.now(UTC) >= ends:
                        raise ServiceFault("authority_expired", 403)
                if row["approval_id"] is not None:
                    self.approvals.propose(
                        connection, row["approval_id"], self._binding(row), snapshot
                    )
                charge(
                    connection,
                    SEND_CONTROL_BYTES,
                    len(rfc8785.dumps(body)) + DECISION_RESERVE_BYTES,
                )
                row["history_delete_by"] = pin_history(
                    connection, row["created_at"], self.store.settings.history_retention_seconds
                )
                first_until = complete_record(
                    self.store,
                    connection,
                    "disclosure_send",
                    str(action),
                    rfc8785.dumps({"body": body, "decisions": decisions}),
                    decisions,
                    until=min(ends, row["history_delete_by"]),
                )
                if first_until is not None:
                    row["history_delete_by"] = min(row["history_delete_by"], first_until)
                connection.execute(
                    text(
                        "INSERT INTO control.disclosure_sends(action_id,scope_id,principal_id,"
                        "artifact_id,transfer_id,recipient_id,body_sha256,policy_activation_id,"
                        "policy_revision,policy_ref,approval_id,claim_id,state,outcome,revision,"
                        "created_at,history_delete_by,recovery_action_change_id) "
                        "VALUES (:action_id,:scope_id,"
                        ":principal_id,:artifact_id,:transfer_id,:recipient_id,:body_sha256,"
                        ":policy_activation_id,:policy_revision,CAST(:policy_ref AS jsonb),"
                        ":approval_id,:claim_id,:state,:outcome,:revision,:created_at,"
                        ":history_delete_by,:recovery_action_change_id)"
                    ),
                    {**row, "policy_ref": rfc8785.dumps(row["policy_ref"]).decode()},
                )
                connection.execute(
                    text(
                        "INSERT INTO payload.disclosure_sends VALUES "
                        "(:id,CAST(:body AS jsonb),CAST(:refs AS jsonb))"
                    ),
                    {"id": action, "body": rfc8785.dumps(body).decode(), "refs": encoded.decode()},
                )
                self.actions.record(connection, prepared, row)
            self._publish_existing(session, action)
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                current = self._load(connection, action, scope)
                self._guard(connection, current, scope, phase="prepare")
                return self._offer(current)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _online(self, offer: DisclosureOffer) -> OriginalAuthorityPermit:
        started = time.monotonic()
        if self.target is None:
            raise ServiceFault("execution_boundary_unavailable", 403)
        ends = DisclosureRecipient(self.target.agent_id, self.authorities.clients).verify(offer)
        permit = OriginalAuthorityPermit(ends, started)
        permit.assert_current()
        return permit

    def _membership(self) -> MembershipPermit:
        if self.authority is None or self.target is None:
            raise ServiceFault("disclosure_authority_unavailable")
        return self.authority.verify(UUID(self.store.settings.instance_id), self.target.agent_id)

    def dispatch(self, session: object, action: UUID) -> DisclosureSendRecord:
        """Claim once before I/O; uncertain/failed attempts never create a retry permit."""
        try:
            self._publish_existing(session, action)
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                row = self._load(connection, action, scope)
                if row["claim_id"] is not None:
                    return self._record(row)
                if row["state"] != "prepared":
                    raise ServiceFault("disclosure_not_prepared", 409)
                self._guard(connection, row, scope, phase="claim")
                offer = self._offer(row)
            online_ends = self._online(offer)
            permit = self._membership()
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                row = self._load(connection, action, scope)
                if row["claim_id"] is not None:
                    return self._record(row)
                ends, content = self._guard(connection, row, scope, phase="claim")
                ends = min(ends, online_ends.expires_at)
                online_ends.assert_current()
                if datetime.now(UTC) >= ends:
                    raise ServiceFault("authority_expired", 403)
                if self.authority is None:
                    raise ServiceFault("disclosure_authority_unavailable")
                self.authority.assert_current(connection, permit)
                before = row.copy()
                now = datetime.now(UTC)
                if now >= ends:
                    raise ServiceFault("authority_expired", 403)
                claim = UUID(bytes=uuid5(action, "disclosure-dispatch-claim").bytes, version=4)
                row.update(
                    claim_id=claim,
                    state="uncertain",
                    outcome="unknown",
                    revision=row["revision"] + 1,
                )
                approval = row["approval_id"]
                approval_seconds = self.policy.limits(connection, list(scope.inherited_limits))[
                    "approvalSeconds"
                ]
                consumption = None
                if approval is not None and self.actions.active(connection):
                    consumption = self.approvals.consumption_plan(
                        connection,
                        approval,
                        self._binding(row),
                        approval_seconds=approval_seconds,
                    )
                    ends = min(ends, action_clock(consumption.expiresAt))
                prepared = self.actions.prepare(
                    connection,
                    row,
                    "disclosure_send_claimed",
                    now,
                    before=before,
                    approval=consumption,
                    claim_ends=ends,
                )
                if datetime.now(UTC) >= ends:
                    raise ServiceFault("authority_expired", 403)
                observed = None
                if approval is not None:
                    ends = min(
                        ends,
                        self.approvals.consume(
                            connection,
                            approval,
                            self._binding(row),
                            claim,
                            approval_seconds=approval_seconds,
                        ),
                    )
                    if consumption is not None:
                        observed = self.approvals.observe_consumption(
                            connection, consumption, claim
                        )
                self._save_transition(connection, row)
                self.actions.record(connection, prepared, row, observed)
            if row["recovery_action_change_id"] is not None:
                self.actions.publish(row["recovery_action_change_id"])

            def guard() -> None:
                if datetime.now(UTC) >= ends:
                    raise ServiceFault("authority_expired", 403)
                remote_ends = self._online(offer)
                fresh = self._membership()
                with self.store.pools.ordinary.begin() as connection:
                    current_scope = self._scope(connection, session)
                    current = self._load(connection, action, current_scope)
                    if current["claim_id"] != claim:
                        raise ServiceFault("dispatch_claim_unavailable", 403)
                    local_ends, _ = self._guard(connection, current, current_scope, phase="io")
                    if self.authority is None:
                        raise ServiceFault("disclosure_authority_unavailable")
                    self.authority.assert_current(connection, fresh)
                    require_restored_class(connection, "disclose")
                    remote_ends.assert_current()
                    if datetime.now(UTC) >= min(ends, remote_ends.expires_at, local_ends):
                        raise ServiceFault("authority_expired", 403)

            # Claim and guard construction precede file I/O. Stream-open failure
            # is a failed consumed dispatch, never permission to retry this action.
            stream: DisclosureStream | None = None
            entered_transport = False
            outcome: Literal["delivered", "not_sent", "unknown"]
            try:
                if content.external:
                    if self.artifacts is None:
                        raise ServiceFault("artifact_stream_unavailable", 403)
                    stream = self.artifacts.open_disclosure(content.artifact_id, guard)
                else:
                    stream = InlineDisclosureStream(content.data, content.retention, guard)
                guard()
                if self.target is None:
                    raise ServiceFault("execution_boundary_unavailable", 403)
                entered_transport = True
                self.target.deliver(offer, stream)
                outcome = "delivered" if stream.complete else "unknown"
            except Exception:
                # No exception or untrusted/private payload escapes through receipts.
                outcome = "unknown" if entered_transport else "not_sent"
            finally:
                if stream is not None:
                    stream.close()
            return self._observe(session, row, outcome)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    @staticmethod
    def _save_transition(connection: Connection, row: dict[str, Any]) -> None:
        updated = connection.execute(
            text(
                "UPDATE control.disclosure_sends SET claim_id=:claim,state=:state,outcome=:outcome,"
                "revision=:revision,recovery_action_change_id=:marker WHERE action_id=:id "
                "AND revision=:before AND (claim_id IS NULL OR claim_id=:claim) "
                "RETURNING action_id"
            ),
            {
                "claim": row["claim_id"],
                "state": row["state"],
                "outcome": row["outcome"],
                "revision": row["revision"],
                "before": row["revision"] - 1,
                "marker": row["recovery_action_change_id"],
                "id": row["action_id"],
            },
        ).scalar_one_or_none()
        if updated is None:
            raise ServiceFault("journal_capture_pending")

    def _observe(
        self,
        session: object,
        row: dict[str, Any],
        outcome: Literal["delivered", "not_sent", "unknown"],
    ) -> DisclosureSendRecord:
        """Record only local transport evidence. A spent send has no replay permission."""
        with self.store.pools.ordinary.begin() as connection:
            self.origins.lock(connection)
            self.actions.require(connection, row)
            before = row.copy()
            row.update(
                state="uncertain" if outcome == "unknown" else "settled",
                outcome=outcome,
                revision=row["revision"] + 1,
            )
            prepared = self.actions.prepare(
                connection, row, "disclosure_send_observed", datetime.now(UTC), before=before
            )
            self._save_transition(connection, row)
            self.actions.record(connection, prepared, row)
        if row["recovery_action_change_id"] is not None:
            self.actions.publish(row["recovery_action_change_id"])
            with self.store.pools.ordinary.begin() as connection:
                scope = self._scope(connection, session)
                row = self._load(connection, row["action_id"], scope)
        return self._record(row)
