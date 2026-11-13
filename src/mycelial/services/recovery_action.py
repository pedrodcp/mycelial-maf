"""Retain policy-allowed broker claims independently before their HTTPS effects.

This bounded slice covers first claims without approvals. It grants no action
scope completeness or effect knowledge. Source claim and immutable relay commit
together; failures before terminal publication deny acknowledgement and sending.
Nothing here repeats a source mutation or an uncertain external operation.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.services.policy import PolicySnapshot
from mycelial.services.recovery_journal import (
    ActionClaimedCapsule,
    AppendReceipt,
    ClientProfile,
    EntityRef,
    IntentRequest,
    JournalClient,
    action_claim_transaction_id,
    protected_json,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.broker import ProtectedBroker

RELAY_BYTES = 16384
MAX_CLAIMS = 4096


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class PreparedActionClaim:
    """Join one immutable source plan to its independently durable reservation."""

    profile: _Profile
    capsule: ActionClaimedCapsule
    intent: AppendReceipt


def _profile(store: ControlStore, connection: Connection) -> _Profile:
    if store.settings.recovery_journal_profile is None:
        raise ServiceFault("journal_profile_required")
    path = Path(store.settings.recovery_journal_profile)
    try:
        value = ClientProfile.model_validate(protected_json(path, 65536))
        digest = hashlib.sha256(rfc8785.dumps(value.model_dump())).hexdigest()
    except OSError, ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    actual = tuple(
        connection.execute(
            text(
                "SELECT kind,instance_id::text,owner_id::text,network_id::text "
                "FROM control.instance WHERE singleton"
            )
        ).one()
    )
    enrolled = connection.execute(
        text("SELECT profile_sha256 FROM control.recovery_action_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if (
        actual
        != ("agent", store.settings.instance_id, store.settings.owner_id, store.settings.network_id)
        or (value.authorityRef.kind, value.authorityRef.id) != (actual[0], actual[1])
        or (enrolled is not None and enrolled != digest)
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    return _Profile(path, value, digest)


def require_action_profile(store: ControlStore, connection: Connection) -> bool:
    """Reject an omitted or substituted custody profile after source enrollment."""
    enrolled = (
        connection.execute(
            text("SELECT 1 FROM control.recovery_action_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is not None
    )
    if enrolled:
        _profile(store, connection)
    return enrolled


def require_action_publication(store: ControlStore, connection: Connection, action: UUID) -> None:
    """Deny acknowledgement and sending until the claimed action has terminal custody."""
    enrolled = require_action_profile(store, connection)
    captured = connection.execute(
        text(
            "SELECT terminal_receipt IS NOT NULL FROM control.recovery_action_claims "
            "WHERE action_id=:id"
        ),
        {"id": action},
    ).scalar_one_or_none()
    if captured is False:
        raise ServiceFault("journal_capture_pending")
    if (
        captured is None
        and enrolled
        and connection.execute(
            text(
                "SELECT 1 FROM control.broker_actions WHERE action_id=:id AND claim_id IS NOT NULL"
            ),
            {"id": action},
        ).scalar_one_or_none()
        is not None
    ):
        raise ServiceFault("action_capture_unavailable", 409)


class ActionClaimCapture:
    """Attach independent claim custody to the existing broker transaction boundary."""

    def __init__(self, broker: ProtectedBroker) -> None:
        """Reuse the actual source's policy, membership and installed-context checks."""
        self.broker, self.store = broker, broker.store

    def _plan(
        self, row: dict[str, Any], body: dict[str, Any], snapshot: PolicySnapshot
    ) -> ActionClaimedCapsule:
        intent = body["intent"]
        if intent.get("approvalRef") is not None:
            raise ServiceFault("action_capture_approval_required", 409)
        return ActionClaimedCapsule(
            kind="action_claimed",
            intentHash="0" * 64,
            actionId=str(row["action_id"]),
            claimId=str(row["action_id"]),
            jobId=str(row["job_id"]),
            taskId=str(row["task_id"]),
            operationId=str(row["operation_id"]),
            generation=row["generation"],
            actionKeySha256=row["action_key_sha256"],
            requestSha256=row["request_sha256"],
            bodySha256=row["body_sha256"],
            parametersSha256=intent["parametersSha256"],
            adapterSha256=hashlib.sha256(rfc8785.dumps(intent["adapterRef"])).hexdigest(),
            policyActivationId=str(snapshot.activation_id),
            policyRevision=snapshot.revision,
            policySha256=snapshot.sha256,
            actionCreatedAt=intent["createdAt"],
            completeBy=intent["completeBy"],
        )

    def prepare(
        self, session: object, action: UUID, body: dict[str, Any]
    ) -> PreparedActionClaim | None:
        """Persist source enrollment, then reserve the stable claim outside SQL locks."""
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            enrolled = require_action_profile(self.store, connection)
            if self.store.settings.recovery_journal_profile is None and not enrolled:
                return None
        permit = self.broker._permit(body)
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            enrolled = require_action_profile(self.store, connection)
            context = self.broker._context(connection, session)
            record, current, row = self.broker._owned(connection, context, action)
            if current != body or not record.content_available or row["claim_id"] is not None:
                raise ServiceFault("action_capture_unavailable", 409)
            _, snapshot, _ = self.broker._guard(connection, context, body, permit, phase="claim")
            profile = _profile(self.store, connection)
            if (
                connection.execute(
                    text("SELECT count(*) FROM control.recovery_action_claims")
                ).scalar_one()
                >= MAX_CLAIMS
            ):
                raise ServiceFault("journal_capacity_exceeded", 429)
            if not enrolled:
                charge(connection, 4096, 0, safety=True, admission=False)
                connection.execute(
                    text("INSERT INTO control.recovery_action_enrollment VALUES (true,:profile)"),
                    {"profile": profile.sha256},
                )
            capsule = self._plan(dict(row), body, snapshot)
        with JournalClient(profile.path) as client:
            intent = client.reserve_intent(
                IntentRequest(
                    transactionId=action_claim_transaction_id(
                        profile.value.authorityRef,
                        profile.value.streamId,
                        profile.value.epoch,
                        profile.value.serviceId,
                        profile.value.keyId,
                        str(action),
                    ),
                    bindingSha256=capsule.transition_binding(),
                    scopes=["action"],
                    entities=[EntityRef(family="broker_actions", id=str(action))],
                )
            )
        return PreparedActionClaim(profile, capsule, intent)

    def record(
        self,
        connection: Connection,
        prepared: PreparedActionClaim,
        row: dict[str, Any],
        body: dict[str, Any],
        snapshot: PolicySnapshot,
    ) -> None:
        """Commit this relay in the exact source transaction that claims the action."""
        if _profile(self.store, connection).sha256 != prepared.profile.sha256 or (
            self._plan(row, body, snapshot) != prepared.capsule
        ):
            raise ServiceFault("action_capture_stale", 409)
        if (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_action_claims")
            ).scalar_one()
            >= MAX_CLAIMS
        ):
            raise ServiceFault("journal_capacity_exceeded", 429)
        charge(connection, RELAY_BYTES, 0, safety=True, admission=False)
        connection.execute(
            text(
                "INSERT INTO control.recovery_action_claims VALUES "
                "(:id,CAST(:capsule AS jsonb),CAST(:intent AS jsonb),NULL)"
            ),
            {
                "id": row["action_id"],
                "capsule": prepared.capsule.model_dump_json(),
                "intent": prepared.intent.model_dump_json(),
            },
        )

    def _assert_committed(self, connection: Connection, prepared: PreparedActionClaim) -> None:
        """Bind the immutable relay to this source's actual spent claim before marking progress."""
        if _profile(self.store, connection).sha256 != prepared.profile.sha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        capsule, intent, profile = prepared.capsule, prepared.intent, prepared.profile.value
        row = self.broker._control_row(connection, UUID(capsule.actionId))
        retained = connection.execute(
            text(
                "SELECT capsule,intent_receipt FROM control.recovery_action_claims "
                "WHERE action_id=:id"
            ),
            {"id": row["action_id"]},
        ).one_or_none()
        if retained is None or (
            ActionClaimedCapsule.model_validate(retained.capsule) != capsule
            or AppendReceipt.model_validate(retained.intent_receipt) != intent
            or capsule.intentHash != "0" * 64
            or intent.phase != "intent"
            or intent.bindingSha256 != capsule.transition_binding()
            or intent.authorityRef != profile.authorityRef
            or intent.streamId != profile.streamId
            or intent.epoch != profile.epoch
            or intent.transactionId
            != action_claim_transaction_id(
                profile.authorityRef,
                profile.streamId,
                profile.epoch,
                profile.serviceId,
                profile.keyId,
                capsule.actionId,
            )
            or str(row["claim_id"]) != capsule.claimId
            or row["claimed_at"] is None
            or str(row["job_id"]) != capsule.jobId
            or str(row["task_id"]) != capsule.taskId
            or str(row["operation_id"]) != capsule.operationId
            or row["generation"] != capsule.generation
            or row["action_key_sha256"] != capsule.actionKeySha256
            or row["request_sha256"] != capsule.requestSha256
            or row["body_sha256"] != capsule.bodySha256
        ):
            raise ServiceFault("journal_capture_pending")

    def publish_existing(self, action: UUID) -> None:
        """Resume only an existing committed relay, without source mutation or sending.

        The owning caller authenticates its context before and after publication.
        This historical evidence needs no private body or renewed execution grant.
        Source identity/profile and every immutable claim binding remain required.
        """
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            enrolled = require_action_profile(self.store, connection)
            saved = connection.execute(
                text(
                    "SELECT capsule,intent_receipt,terminal_receipt "
                    "FROM control.recovery_action_claims "
                    "WHERE action_id=:id"
                ),
                {"id": action},
            ).one_or_none()
            if saved is None or saved.terminal_receipt is not None:
                return
            if not enrolled:
                raise ServiceFault("journal_capture_pending")
            try:
                prepared = PreparedActionClaim(
                    _profile(self.store, connection),
                    ActionClaimedCapsule.model_validate(saved.capsule),
                    AppendReceipt.model_validate(saved.intent_receipt),
                )
                self._assert_committed(connection, prepared)
            except ValueError, TypeError, ValidationError:
                raise ServiceFault("journal_invalid_request", 400) from None
        self.publish(prepared)

    def publish(self, prepared: PreparedActionClaim) -> None:
        """Publish the source's spent claim; no context or dispatch is recreated."""
        with JournalClient(prepared.profile.path) as client:
            terminal = client.commit_intent(
                prepared.intent,
                prepared.capsule.model_copy(update={"intentHash": prepared.intent.recordHash}),
            )
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            self._assert_committed(connection, prepared)
            connection.execute(
                text(
                    "UPDATE control.recovery_action_claims "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE action_id=:id AND terminal_receipt IS NULL"
                ),
                {"id": UUID(prepared.capsule.actionId), "receipt": terminal.model_dump_json()},
            )
            recorded = connection.execute(
                text(
                    "SELECT terminal_receipt FROM control.recovery_action_claims "
                    "WHERE action_id=:id"
                ),
                {"id": UUID(prepared.capsule.actionId)},
            ).scalar_one()
            if AppendReceipt.model_validate(recorded) != terminal:
                raise ServiceFault("journal_capture_pending")
