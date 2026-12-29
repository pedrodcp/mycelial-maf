"""Retain broker claims and finite observed receipts through independent custody.

This bounded slice covers policy-allowed and exact owner-approved first claims,
then their observed source receipts. It grants no action scope completeness or
business-effect knowledge. Owning claim/consumption or receipt mutations commit
atomically with immutable relays; terminal publication precedes the corresponding
acknowledgement or dependent sending. Nothing here repeats a source mutation or
an uncertain external operation.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid5

import rfc8785
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, text

from mycelial.services.policy import PolicySnapshot
from mycelial.services.recovery_broker_changes import (
    require_broker_outcome,
    require_broker_proposal,
)
from mycelial.services.recovery_journal import (
    ActionClaimCapsule,
    ActionClaimedCapsule,
    ActionClaimPlan,
    ActionObservationPlan,
    ActionObservedCapsule,
    AppendReceipt,
    ApprovalConsumption,
    ApprovalConsumptionPlan,
    ApprovedActionClaimedCapsule,
    ApprovedActionClaimPlan,
    ClientProfile,
    EntityRef,
    IntentRequest,
    JournalClient,
    action_claim_transaction_id,
    action_observation_transaction_id,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_relay_reclaim import (
    RelayCandidate,
    RelayKind,
    RelayPage,
    retained_head,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

if TYPE_CHECKING:
    from mycelial.services.broker import ProtectedBroker

RELAY_BYTES = 16384
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 512 KiB of each kind is held.
MIN_RECLAIM_RELAYS = 32
MAX_CLAIMS = 4096
_CAPSULE = TypeAdapter(ActionClaimCapsule)


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class PreparedActionClaim:
    """Join one immutable source plan to its independently durable reservation."""

    profile: _Profile
    capsule: ActionClaimPlan
    intent: AppendReceipt


def _profile(store: ControlStore, connection: Connection) -> _Profile:
    configured = _profile_path(store)
    if configured is None:
        raise ServiceFault("journal_profile_required")
    path = Path(configured)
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


def _profile_path(store: ControlStore) -> str | None:
    """Keep the enrolled first-claim identity when both profiles are configured."""
    return store.settings.recovery_journal_profile or store.settings.recovery_action_journal_profile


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


def _published_claim(
    store: ControlStore, connection: Connection, action: UUID
) -> AppendReceipt | None:
    """Authenticate a saved claim pair before acknowledgement or dependent use.

    Local progress is not independent custody. This verifies retained evidence
    only; it does not repeat the claim, consume a grant or send an operation.
    """
    row = connection.execute(
        text(
            "SELECT capsule,intent_receipt,terminal_receipt FROM control.recovery_action_claims "
            "WHERE action_id=:id"
        ),
        {"id": action},
    ).one_or_none()
    if row is None:
        return None
    profile = _profile(store, connection).value
    try:
        capsule = _CAPSULE.validate_python(row.capsule)
        intent = AppendReceipt.model_validate(row.intent_receipt)
        terminal = (
            AppendReceipt.model_validate(row.terminal_receipt)
            if row.terminal_receipt is not None
            else None
        )
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile, intent)
    if terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, terminal)
    if (
        capsule.actionId != str(action)
        or capsule.intentHash != "0" * 64
        or intent.phase != "intent"
        or intent.bindingSha256 != capsule.transition_binding()
        or intent.transactionId
        != action_claim_transaction_id(
            profile.authorityRef,
            profile.streamId,
            profile.identity_epoch,
            profile.serviceId,
            profile.keyId,
            str(action),
        )
        or terminal.phase != "commit"
        or terminal.transactionId != intent.transactionId
        or terminal.bindingSha256 != intent.bindingSha256
        or terminal.sequence <= intent.sequence
    ):
        raise ServiceFault("journal_capture_pending")
    return terminal


def _published_observation(
    store: ControlStore, connection: Connection, action: UUID, claim: AppendReceipt | None
) -> AppendReceipt | None:
    """Authenticate retained outcome evidence without inferring a business effect."""
    row = connection.execute(
        text(
            "SELECT capsule,intent_receipt,terminal_receipt "
            "FROM control.recovery_action_observations "
            "WHERE action_id=:id"
        ),
        {"id": action},
    ).one_or_none()
    if row is None:
        return None
    if claim is None:
        raise ServiceFault("action_capture_unavailable", 409)
    profile = _profile(store, connection).value
    try:
        capsule = ActionObservedCapsule.model_validate(row.capsule)
        intent = AppendReceipt.model_validate(row.intent_receipt)
        terminal = (
            AppendReceipt.model_validate(row.terminal_receipt)
            if row.terminal_receipt is not None
            else None
        )
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile, intent)
    if terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, terminal)
    actual = connection.execute(
        text(
            "SELECT claim_id,receipt,response_status,result_sha256 FROM control.broker_actions "
            "WHERE action_id=:id"
        ),
        {"id": action},
    ).one_or_none()
    if (
        capsule.actionId != str(action)
        or capsule.intentHash != "0" * 64
        or capsule.claimRecordHash != claim.recordHash
        or intent.phase != "intent"
        or intent.bindingSha256 != capsule.transition_binding()
        or intent.transactionId
        != action_observation_transaction_id(
            profile.authorityRef,
            profile.streamId,
            profile.identity_epoch,
            profile.serviceId,
            profile.keyId,
            str(action),
        )
        or terminal.phase != "commit"
        or terminal.transactionId != intent.transactionId
        or terminal.bindingSha256 != intent.bindingSha256
        or terminal.sequence <= intent.sequence
        or actual is None
        or str(actual.claim_id) != capsule.claimId
        or actual.receipt is None
        or hashlib.sha256(rfc8785.dumps(actual.receipt)).hexdigest() != capsule.receiptSha256
        or actual.response_status != capsule.responseStatus
        or actual.result_sha256 != capsule.resultSha256
    ):
        raise ServiceFault("journal_capture_pending")
    return terminal


@dataclass(frozen=True)
class ObservedAction:
    """Keep the few claim facts that a guard still needs after a reclaim."""

    claimRecordHash: str
    adapterSha256: str
    parametersSha256: str


def observed_action(
    store: ControlStore, connection: Connection, action: UUID
) -> ObservedAction | None:
    """Return the signed end of an observed action whose relays were reclaimed.

    A guard must ask this before it reads "no relay" as "never captured". The
    owning row must still hold the exact observation that custody confirmed.
    """
    if not require_action_profile(store, connection):
        return None
    profile = _profile(store, connection).value
    marker = retained_head(
        connection,
        "action_observation",
        action,
        profile,
        lambda key: action_observation_transaction_id(
            profile.authorityRef,
            profile.streamId,
            profile.identity_epoch,
            profile.serviceId,
            profile.keyId,
            str(key),
        ),
    )
    if marker is None:
        return None
    actual = connection.execute(
        text(
            "SELECT claim_id,receipt,response_status,result_sha256 FROM control.broker_actions "
            "WHERE action_id=:id"
        ),
        {"id": action},
    ).one_or_none()
    facts = marker.facts or {}
    if (
        marker.head_change_key != action
        or actual is None
        or actual.claim_id != action
        or actual.receipt is None
        or hashlib.sha256(rfc8785.dumps(actual.receipt)).hexdigest() != facts.get("receiptSha256")
        or actual.response_status != facts.get("responseStatus")
        or actual.result_sha256 != facts.get("resultSha256")
    ):
        raise ServiceFault("journal_capture_pending")
    return ObservedAction(
        facts["claimRecordHash"], facts["adapterSha256"], facts["parametersSha256"]
    )


def require_action_publication(
    store: ControlStore, connection: Connection, action: UUID
) -> str | None:
    """Deny claim/receipt acknowledgement and sending with pending terminal custody.

    Returns the record hash of the published claim.
    """
    enrolled = require_action_profile(store, connection)
    actual = (
        connection.execute(
            text("SELECT * FROM control.broker_actions WHERE action_id=:id"), {"id": action}
        )
        .mappings()
        .one_or_none()
    )
    if actual is None:
        raise ServiceFault("not_found", 404)
    source = dict(actual)
    require_broker_proposal(store, connection, source)
    captured = _published_claim(store, connection, action)
    ended = observed_action(store, connection, action)
    if ended is not None:
        if captured is not None and captured.recordHash != ended.claimRecordHash:
            raise ServiceFault("journal_capture_pending")
        require_broker_outcome(store, connection, source)
        return ended.claimRecordHash
    claim = actual["claim_id"]
    legacy = claim is not None and claim != action and store.actions.active(connection)
    if captured is None and enrolled and claim is not None and not legacy:
        raise ServiceFault("action_capture_unavailable", 409)
    observation = _published_observation(store, connection, action, captured)
    if (
        observation is None
        and enrolled
        and claim is not None
        and actual["receipt"] is not None
        and not legacy
    ):
        raise ServiceFault("action_observation_capture_unavailable", 409)
    require_broker_outcome(store, connection, source)
    return captured.recordHash if captured is not None else None


class ActionClaimCapture:
    """Attach independent claim custody to the existing broker transaction boundary."""

    def __init__(self, broker: ProtectedBroker) -> None:
        """Reuse the actual source's policy, membership and installed-context checks."""
        self.broker, self.store = broker, broker.store

    def _facts(
        self, row: dict[str, Any], body: dict[str, Any], snapshot: PolicySnapshot
    ) -> dict[str, Any]:
        intent = body["intent"]
        return dict(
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

    def _plan(
        self,
        connection: Connection,
        row: dict[str, Any],
        body: dict[str, Any],
        snapshot: PolicySnapshot,
        approval_binding: dict[str, Any] | None,
        approval_seconds: int,
    ) -> ActionClaimPlan:
        facts = self._facts(row, body, snapshot)
        approval_id = body["intent"].get("approvalRef")
        if approval_id is None:
            return ActionClaimedCapsule(kind="action_claimed", **facts)
        if approval_binding is None or not self.broker.approvals.ready(
            connection, UUID(approval_id), approval_binding
        ):
            raise ServiceFault("approval_unavailable", 403)
        grant = self.broker.approvals._load(connection, UUID(approval_id))
        record = grant["record"]
        expires = self.broker.approvals._effective_expiry(record, approval_seconds)
        if datetime.now(UTC) >= expires:
            raise ServiceFault("approval_unavailable", 403)
        return ApprovedActionClaimPlan(
            kind="approved_action_claimed",
            **facts,
            approval=ApprovalConsumptionPlan(
                approvalId=approval_id,
                bindingSha256=grant["binding_sha256"],
                beforeRevision=record["revision"],
                afterRevision=record["revision"] + 1,
                beforeRecordSha256=hashlib.sha256(rfc8785.dumps(record)).hexdigest(),
                grantedAt=record["grantedAt"],
                expiresAt=expires.isoformat().replace("+00:00", "Z"),
            ),
        )

    def prepare(
        self, session: object, action: UUID, body: dict[str, Any]
    ) -> PreparedActionClaim | None:
        """Persist source enrollment, then reserve the stable claim outside SQL locks."""
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            enrolled = require_action_profile(self.store, connection)
            if _profile_path(self.store) is None and not enrolled:
                return None
        permit = self.broker._permit(body)
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            enrolled = require_action_profile(self.store, connection)
            context = self.broker._context(connection, session)
            record, current, row = self.broker._owned(connection, context, action)
            if current != body or not record.content_available or row["claim_id"] is not None:
                raise ServiceFault("action_capture_unavailable", 409)
            require_broker_proposal(self.store, connection, row, fresh=True)
            _, snapshot, approval_seconds = self.broker._guard(
                connection, context, body, permit, phase="claim"
            )
            profile = _profile(self.store, connection)
            if (
                connection.execute(
                    text("SELECT count(*) FROM control.recovery_action_claims")
                ).scalar_one()
                >= MAX_CLAIMS
            ):
                raise ServiceFault("journal_capacity_exceeded", 429)
            if not enrolled:
                bind_quota_owner(
                    connection,
                    uuid5(UUID(self.store.settings.instance_id), "action-capture-enrollment"),
                    profile.sha256,
                )
                charge(connection, 4096, 0, admission=False)
                connection.execute(
                    text("INSERT INTO control.recovery_action_enrollment VALUES (true,:profile)"),
                    {"profile": profile.sha256},
                )
            binding = (
                self.broker._approval_binding(connection, context, body)
                if body["intent"].get("approvalRef") is not None
                else None
            )
            capsule = self._plan(connection, dict(row), body, snapshot, binding, approval_seconds)
        with JournalClient(profile.path) as client:
            intent = client.reserve_intent(
                IntentRequest(
                    transactionId=action_claim_transaction_id(
                        profile.value.authorityRef,
                        profile.value.streamId,
                        profile.value.identity_epoch,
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

    def validate_claim(
        self,
        connection: Connection,
        prepared: PreparedActionClaim,
        row: dict[str, Any],
        body: dict[str, Any],
        snapshot: PolicySnapshot,
        approval_binding: dict[str, Any] | None,
        approval_seconds: int,
    ) -> None:
        """Recheck the exact before-state under the owning lock immediately before mutation."""
        if _profile(self.store, connection).sha256 != prepared.profile.sha256 or (
            self._plan(connection, row, body, snapshot, approval_binding, approval_seconds)
            != prepared.capsule
        ):
            raise ServiceFault("action_capture_stale", 409)

    def record(
        self,
        connection: Connection,
        prepared: PreparedActionClaim,
        row: dict[str, Any],
        body: dict[str, Any],
        snapshot: PolicySnapshot,
    ) -> PreparedActionClaim:
        """Retain the actual claim/consumption after-state atomically with its owning SQL."""
        plan = prepared.capsule
        if _profile(self.store, connection).sha256 != prepared.profile.sha256 or (
            self._facts(row, body, snapshot) != plan.model_dump(exclude={"kind", "approval"})
        ):
            raise ServiceFault("action_capture_stale", 409)
        if isinstance(plan, ApprovedActionClaimPlan):
            grant = self.broker.approvals._load(connection, UUID(plan.approval.approvalId))
            record = grant["record"]
            if (
                grant["consumed_claim_id"] != UUID(plan.claimId)
                or record["state"] != "consumed"
                or record["revision"] != plan.approval.afterRevision
                or grant["binding_sha256"] != plan.approval.bindingSha256
                or record["grantedAt"] != plan.approval.grantedAt
            ):
                raise ServiceFault("action_capture_stale", 409)
            capsule: ActionClaimCapsule = ApprovedActionClaimedCapsule(
                **plan.model_dump(exclude={"approval"}),
                approval=ApprovalConsumption(
                    **plan.approval.model_dump(),
                    consumedAt=record["consumedAt"],
                    afterRecordSha256=hashlib.sha256(rfc8785.dumps(record)).hexdigest(),
                ),
            )
        else:
            capsule = plan
        if capsule.transition_binding() != prepared.intent.bindingSha256:
            raise ServiceFault("action_capture_stale", 409)
        if (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_action_claims")
            ).scalar_one()
            >= MAX_CLAIMS
        ):
            raise ServiceFault("journal_capacity_exceeded", 429)
        bind_quota_owner(
            connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256
        )
        charge(connection, RELAY_BYTES, 0, admission=False)
        connection.execute(
            text(
                "INSERT INTO control.recovery_action_claims VALUES "
                "(:id,CAST(:capsule AS jsonb),CAST(:intent AS jsonb),NULL)"
            ),
            {
                "id": row["action_id"],
                "capsule": capsule.model_dump_json(),
                "intent": prepared.intent.model_dump_json(),
            },
        )
        return PreparedActionClaim(prepared.profile, capsule, prepared.intent)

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
            _CAPSULE.validate_python(retained.capsule) != capsule
            or AppendReceipt.model_validate(retained.intent_receipt) != intent
            or capsule.intentHash != "0" * 64
            or intent.phase != "intent"
            or intent.bindingSha256 != capsule.transition_binding()
            or intent.authorityRef != profile.authorityRef
            or intent.streamId != profile.streamId
            or intent.epoch > profile.epoch
            or intent.transactionId
            != action_claim_transaction_id(
                profile.authorityRef,
                profile.streamId,
                profile.identity_epoch,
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
        if isinstance(capsule, ApprovedActionClaimedCapsule):
            grant = self.broker.approvals._load(connection, UUID(capsule.approval.approvalId))
            record = grant["record"]
            if (
                grant["consumed_claim_id"] != UUID(capsule.claimId)
                or record["state"] != "consumed"
                or record["revision"] != capsule.approval.afterRevision
                or record["consumedAt"] != capsule.approval.consumedAt
                or grant["binding_sha256"] != capsule.approval.bindingSha256
                or hashlib.sha256(rfc8785.dumps(record)).hexdigest()
                != capsule.approval.afterRecordSha256
            ):
                raise ServiceFault("journal_capture_pending")

    def committed_binding(
        self, connection: Connection, row: dict[str, Any]
    ) -> ActionClaimCapsule | ObservedAction | None:
        """Authenticate source claim bindings before recovering the exact terminal."""
        ended = observed_action(self.store, connection, row["action_id"])
        if ended is not None:
            return ended
        saved = connection.execute(
            text(
                "SELECT capsule,intent_receipt FROM control.recovery_action_claims "
                "WHERE action_id=:id"
            ),
            {"id": row["action_id"]},
        ).one_or_none()
        if saved is None:
            if row["claim_id"] == row["action_id"]:
                raise ServiceFault("action_capture_unavailable", 409)
            return None
        profile = _profile(self.store, connection)
        try:
            capsule = _CAPSULE.validate_python(saved.capsule)
            intent = AppendReceipt.model_validate(saved.intent_receipt)
        except ValueError:
            raise ServiceFault("journal_capture_pending") from None
        verify_append_receipt(profile.value, intent)
        self._assert_committed(connection, PreparedActionClaim(profile, capsule, intent))
        return capsule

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
                    _CAPSULE.validate_python(saved.capsule),
                    AppendReceipt.model_validate(saved.intent_receipt),
                )
                self._assert_committed(connection, prepared)
            except ValueError, TypeError, ValidationError:
                raise ServiceFault("journal_invalid_request", 400) from None
        self.publish(prepared)

    def publish(self, prepared: PreparedActionClaim) -> None:
        """Publish the source's spent claim; no context or dispatch is recreated."""
        capsule = prepared.capsule
        if not isinstance(capsule, (ActionClaimedCapsule, ApprovedActionClaimedCapsule)):
            raise ServiceFault("journal_capture_pending")
        publish_storage_quota(self.store, UUID(prepared.intent.transactionId))
        with JournalClient(prepared.profile.path) as client:
            terminal = client.commit_intent(
                prepared.intent,
                capsule.model_copy(update={"intentHash": prepared.intent.recordHash}),
            )
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            if observed_action(self.store, connection, UUID(prepared.capsule.actionId)) is not None:
                return  # Another publisher finished it, and then a reclaim deleted it.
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


@dataclass(frozen=True)
class PreparedActionObservation:
    """Join one proposed or actual receipt observation to its durable intent."""

    profile: _Profile
    capsule: ActionObservationPlan
    intent: AppendReceipt


class ActionObservationCapture:
    """Retain claimed-action observations without reissuing grants or business effects."""

    def __init__(self, broker: ProtectedBroker) -> None:
        """Use the same actual source/profile and immutable spent-claim authority."""
        self.broker, self.store = broker, broker.store

    def _claim(self, connection: Connection, action: UUID) -> AppendReceipt:
        """Revalidate the original committed claim, including any consumed grant."""
        receipt = _published_claim(self.store, connection, action)
        if receipt is None:
            raise ServiceFault("action_capture_unavailable", 409)
        saved = connection.execute(
            text(
                "SELECT capsule,intent_receipt,terminal_receipt "
                "FROM control.recovery_action_claims WHERE action_id=:id"
            ),
            {"id": action},
        ).one_or_none()
        if saved is None or saved.terminal_receipt is None:
            raise ServiceFault("action_capture_unavailable", 409)
        prepared = PreparedActionClaim(
            _profile(self.store, connection),
            _CAPSULE.validate_python(saved.capsule),
            AppendReceipt.model_validate(saved.intent_receipt),
        )
        ActionClaimCapture(self.broker)._assert_committed(connection, prepared)
        return receipt

    def _plan(
        self,
        connection: Connection,
        action: UUID,
        claim: UUID,
        outcome: str,
        effect: str,
        status: int | None,
    ) -> ActionObservationPlan:
        row = self.broker._control_row(connection, action)
        if row["claim_id"] != claim:
            raise ServiceFault("action_capture_stale", 409)
        receipt = self._claim(connection, action)
        return ActionObservationPlan.model_validate(
            {
                "kind": "action_observed",
                "intentHash": "0" * 64,
                "actionId": str(action),
                "claimId": str(claim),
                "claimRecordHash": receipt.recordHash,
                "outcome": outcome,
                "effectState": effect,
                "responseStatus": status,
            }
        )

    def prepare(
        self,
        action: UUID,
        claim: UUID | None,
        outcome: str,
        effect: str,
        status: int | None,
    ) -> PreparedActionObservation | None:
        """Reserve known finite facts outside SQL before writing a usable receipt."""
        # Historical publication belongs to the explicit execute/resume retry
        # paths. Preparation only snapshots/reserves this proposed observation.
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            if claim != action and self.store.actions.active(connection):
                return None
            enrolled = require_action_profile(self.store, connection)
            if not enrolled and _profile_path(self.store) is None:
                return None
            profile = _profile(self.store, connection)
            row = self.broker._control_row(connection, action)
            if (
                row["claim_id"] != claim
                or row["receipt"] is not None
                or (row["result_sha256"] is not None)
            ):
                require_action_publication(self.store, connection, action)
                return None
            if claim is None:
                raise ServiceFault("action_capture_unavailable", 409)
            capsule = self._plan(connection, action, claim, outcome, effect, status)
        with JournalClient(profile.path) as client:
            intent = client.reserve_intent(
                IntentRequest(
                    transactionId=action_observation_transaction_id(
                        profile.value.authorityRef,
                        profile.value.streamId,
                        profile.value.identity_epoch,
                        profile.value.serviceId,
                        profile.value.keyId,
                        str(action),
                    ),
                    bindingSha256=capsule.transition_binding(),
                    scopes=["action"],
                    entities=[EntityRef(family="broker_actions", id=str(action))],
                )
            )
        return PreparedActionObservation(profile, capsule, intent)

    def record(
        self,
        connection: Connection,
        prepared: PreparedActionObservation,
    ) -> PreparedActionObservation:
        """Commit the actual receipt and immutable relay in the same owning transaction."""
        plan = prepared.capsule
        action = UUID(plan.actionId)
        if (
            _profile(self.store, connection).sha256 != prepared.profile.sha256
            or self._plan(
                connection,
                action,
                UUID(plan.claimId),
                plan.outcome,
                plan.effectState,
                plan.responseStatus,
            )
            != plan
        ):
            raise ServiceFault("action_capture_stale", 409)
        row = self.broker._control_row(connection, action)
        receipt = row["receipt"]
        if receipt is None or (
            receipt["outcome"] != plan.outcome
            or receipt["effectState"] != plan.effectState
            or row["response_status"] != plan.responseStatus
        ):
            raise ServiceFault("action_capture_stale", 409)
        capsule = ActionObservedCapsule(
            **plan.model_dump(),
            receiptId=receipt["receiptId"],
            observedAt=receipt["observedAt"],
            receiptSha256=hashlib.sha256(rfc8785.dumps(receipt)).hexdigest(),
            resultSha256=row["result_sha256"],
        )
        if (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_action_observations")
            ).scalar_one()
            >= MAX_CLAIMS
        ):
            raise ServiceFault("journal_capacity_exceeded", 429)
        bind_quota_owner(
            connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256
        )
        charge(connection, RELAY_BYTES, 0, safety=True, admission=False)
        connection.execute(
            text(
                "INSERT INTO control.recovery_action_observations VALUES "
                "(:id,CAST(:capsule AS jsonb),CAST(:intent AS jsonb),NULL)"
            ),
            {
                "id": action,
                "capsule": capsule.model_dump_json(),
                "intent": prepared.intent.model_dump_json(),
            },
        )
        return PreparedActionObservation(prepared.profile, capsule, prepared.intent)

    def _assert_committed(
        self,
        connection: Connection,
        prepared: PreparedActionObservation,
    ) -> None:
        """Check exact source receipt/claim evidence, not private payload availability."""
        capsule, intent = prepared.capsule, prepared.intent
        if not isinstance(capsule, ActionObservedCapsule):
            raise ServiceFault("journal_capture_pending")
        profile = _profile(self.store, connection)
        action = UUID(capsule.actionId)
        row = self.broker._control_row(connection, action)
        saved = connection.execute(
            text(
                "SELECT capsule,intent_receipt FROM control.recovery_action_observations "
                "WHERE action_id=:id"
            ),
            {"id": action},
        ).one_or_none()
        if saved is None or (
            profile.sha256 != prepared.profile.sha256
            or ActionObservedCapsule.model_validate(saved.capsule) != capsule
            or AppendReceipt.model_validate(saved.intent_receipt) != intent
            or intent.phase != "intent"
            or capsule.intentHash != "0" * 64
            or intent.bindingSha256 != capsule.transition_binding()
            or intent.authorityRef != profile.value.authorityRef
            or intent.streamId != profile.value.streamId
            or intent.epoch > profile.value.epoch
            or intent.transactionId
            != action_observation_transaction_id(
                profile.value.authorityRef,
                profile.value.streamId,
                profile.value.identity_epoch,
                profile.value.serviceId,
                profile.value.keyId,
                str(action),
            )
            or str(row["claim_id"]) != capsule.claimId
            or row["receipt"] is None
            or hashlib.sha256(rfc8785.dumps(row["receipt"])).hexdigest() != capsule.receiptSha256
            or row["receipt"]["receiptId"] != capsule.receiptId
            or row["receipt"]["observedAt"] != capsule.observedAt
            or row["receipt"]["outcome"] != capsule.outcome
            or row["receipt"]["effectState"] != capsule.effectState
            or row["response_status"] != capsule.responseStatus
            or row["result_sha256"] != capsule.resultSha256
            or self._claim(connection, action).recordHash != capsule.claimRecordHash
        ):
            raise ServiceFault("journal_capture_pending")

    def publish_existing(self, action: UUID) -> None:
        """Recover only an existing exact receipt relay, outside every SQL transaction."""
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            enrolled = require_action_profile(self.store, connection)
            saved = connection.execute(
                text(
                    "SELECT capsule,intent_receipt,terminal_receipt "
                    "FROM control.recovery_action_observations WHERE action_id=:id"
                ),
                {"id": action},
            ).one_or_none()
            if saved is None or saved.terminal_receipt is not None:
                return
            if not enrolled:
                raise ServiceFault("journal_capture_pending")
            prepared = PreparedActionObservation(
                _profile(self.store, connection),
                ActionObservedCapsule.model_validate(saved.capsule),
                AppendReceipt.model_validate(saved.intent_receipt),
            )
            self._assert_committed(connection, prepared)
        self.publish(prepared)

    def publish(self, prepared: PreparedActionObservation) -> None:
        """Publish exact observed metadata, never repeat a send or regenerate a receipt."""
        if not isinstance(prepared.capsule, ActionObservedCapsule):
            raise ServiceFault("journal_capture_pending")
        publish_storage_quota(self.store, UUID(prepared.intent.transactionId))
        with JournalClient(prepared.profile.path) as client:
            terminal = client.commit_intent(
                prepared.intent,
                prepared.capsule.model_copy(update={"intentHash": prepared.intent.recordHash}),
            )
        with self.store.pools.ordinary.begin() as connection:
            self.broker._lock(connection)
            if observed_action(self.store, connection, UUID(prepared.capsule.actionId)) is not None:
                return  # Another publisher finished it, and then a reclaim deleted it.
            self._assert_committed(connection, prepared)
            connection.execute(
                text(
                    "UPDATE control.recovery_action_observations "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE action_id=:id AND terminal_receipt IS NULL"
                ),
                {"id": UUID(prepared.capsule.actionId), "receipt": terminal.model_dump_json()},
            )
            saved = connection.execute(
                text(
                    "SELECT terminal_receipt FROM control.recovery_action_observations "
                    "WHERE action_id=:id"
                ),
                {"id": UUID(prepared.capsule.actionId)},
            ).scalar_one()
            if AppendReceipt.model_validate(saved) != terminal:
                raise ServiceFault("journal_capture_pending")


def _page(
    store: ControlStore,
    connection: Connection,
    kind: RelayKind,
    query: str,
    after: int,
    limit: int,
) -> RelayPage:
    if store.settings.kind != "agent" or not require_action_profile(store, connection):
        return RelayPage(Path(), (), None)
    profile = _profile(store, connection)
    actions = (
        connection.execute(
            text(query + " ORDER BY c.action_id OFFSET :after LIMIT :limit"),
            {"after": after, "limit": limit},
        )
        .scalars()
        .all()
    )
    if len(actions) < MIN_RECLAIM_RELAYS:
        return RelayPage(profile.path, (), None)
    candidates = []
    for place, action in enumerate(actions, start=after + 1):
        terminal = _published_claim(store, connection, action)
        if kind == "action_observation":
            terminal = _published_observation(store, connection, action, terminal)
        if terminal is None:
            raise ServiceFault("journal_capture_pending")
        candidates.append(
            RelayCandidate(
                action,
                place,
                terminal.transactionId,
                terminal,
                RELAY_BYTES,
                kind == "action_observation",
            )
        )
    return RelayPage(
        profile.path, tuple(candidates), after + limit if len(actions) == limit else None
    )


class BrokerObservationRelays:
    """Offer the published action observations; a marker replaces each one (ticket 62)."""

    kind: RelayKind = "action_observation"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validators as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published observations; the receipt of an action never changes.

        An unknown effect can still get evidence later. The marker keeps the
        claim facts which that reconciliation compares, so it still works.
        ``after`` is a position in a fixed order. A page below
        ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        return _page(
            self._store,
            connection,
            self.kind,
            """
                SELECT c.action_id FROM control.recovery_action_observations c
                    JOIN control.recovery_action_claims p USING(action_id)
                    JOIN control.broker_actions a USING(action_id)
                WHERE c.terminal_receipt IS NOT NULL AND p.terminal_receipt IS NOT NULL
                    AND a.receipt IS NOT NULL
            """,
            after,
            limit,
        )


class BrokerClaimRelays:
    """Offer the claims of actions that already have a marker (ticket 62)."""

    kind: RelayKind = "action_claim"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validators as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return the claims of marked actions, in a fixed order."""
        return _page(
            self._store,
            connection,
            self.kind,
            """
                SELECT c.action_id FROM control.recovery_action_claims c
                WHERE c.terminal_receipt IS NOT NULL
                    AND EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='action_observation' AND s.subject=c.action_id)
            """,
            after,
            limit,
        )
