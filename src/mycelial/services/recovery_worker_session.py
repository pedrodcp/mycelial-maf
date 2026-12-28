"""Capture exact supervisor channel replacement without reissuing a spent credential.

Every retained generation is authenticated before fresh channel use. Historical
publication can describe a replacement after source loss/revocation, but never
recreates its token, launches work or releases an uncertain capacity hold.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_journal import (
    AppendReceipt,
    EntityRef,
    JournalClient,
    ReservedWorkerSessionReplacement,
    TransactionState,
    WorkerLaunchClaimedCapsule,
    WorkerSessionReplacedCapsule,
    WorkerSessionReplacementIntent,
    WorkerSessionReplacementPlan,
    validate_worker_session_parent,
    verify_append_receipt,
    worker_session_transaction_id,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.recovery_work import (
    WorkCaptureProfile,
    require_work_profile,
    work_capture_profile,
)
from mycelial.services.recovery_worker_launch import launch_evidence, launch_record_hashes
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_REPLACEMENTS = 4096
RELAY_BYTES = 24576
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 768 KiB is held.
MIN_RECLAIM_RELAYS = 32


def _hash(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


@dataclass(frozen=True)
class ReplacementProposal:
    """Carry exact source CAS and first next public identity to independent custody."""

    profile: WorkCaptureProfile
    plan: WorkerSessionReplacementPlan


@dataclass(frozen=True)
class PreparedReplacement:
    """Hold one independently durable reservation without any channel secret."""

    proposal: ReplacementProposal
    intent: AppendReceipt


@dataclass(frozen=True)
class _Relay:
    capsule: WorkerSessionReplacedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _records(connection: Connection, job: UUID) -> list[_Relay]:
    rows = (
        connection.execute(
            text(
                "SELECT * FROM control.recovery_worker_sessions WHERE job_id=:job "
                "ORDER BY before_generation LIMIT :limit"
            ),
            {"job": job, "limit": MAX_REPLACEMENTS + 1},
        )
        .mappings()
        .all()
    )
    if len(rows) > MAX_REPLACEMENTS:
        raise ServiceFault("journal_capacity_exceeded", 429)
    return [_relay(row) for row in rows]


def _relay(row: Any) -> _Relay:
    """Parse one row and require its keys to be those of its capsule and intent."""
    try:
        cap = WorkerSessionReplacedCapsule.model_validate(row["capsule"])
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        if (
            cap.jobId != str(row["job_id"])
            or cap.taskRef.taskId != str(row["task_id"])
            or cap.nextSessionId != str(row["next_session_id"])
            or cap.beforeGeneration != row["before_generation"]
            or intent.transactionId != str(row["transaction_id"])
        ):
            raise ValueError("invalid_worker_session_key")
        saved = row["terminal_receipt"]
        return _Relay(
            cap, intent, AppendReceipt.model_validate(saved) if saved is not None else None
        )
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _require_reclaimed_parent(
    relay: _Relay, initial: WorkerLaunchClaimedCapsule, initial_hash: str
) -> None:
    """Accept the oldest retained generation when a reclaim deleted its parents.

    A reclaim (ticket 62) deletes only the oldest generations, and only below a
    published one. The custodian compared this replacement with its own copy of
    the parent before it signed, so a signed terminal proves that link. Without
    a terminal nothing proves it, and the generation is refused. The links to
    the launch are still checked here.
    """
    cap = relay.capsule
    if (
        relay.terminal is None
        or cap.beforeGeneration < 2
        or cap.initialLaunchRecordHash != initial_hash
        or cap.providerAgentId != initial.providerAgentId
        or cap.taskRef != initial.taskRef
        or cap.jobId != initial.jobId
        or cap.attemptId != initial.attemptId
        or cap.resultId != initial.resultId
        or cap.supervisorId != initial.supervisorId
        or cap.coordinatorGeneration != initial.coordinatorGeneration
        or cap.jobCreatedAt != initial.createdAt
        or cap.expiresAt != initial.completeBy
    ):
        raise ValueError("journal_worker_session_parent_mismatch")


def _verify(profile: WorkCaptureProfile, relay: _Relay, *, pending: bool = False) -> None:
    try:
        ReservedWorkerSessionReplacement(
            intentReceipt=relay.intent, replacement=relay.capsule.plan()
        )
        TransactionState(
            state="committed" if relay.terminal else "pending",
            intentReceipt=relay.intent,
            terminalReceipt=relay.terminal,
        )
        if relay.capsule.intentHash != relay.intent.recordHash:
            raise ValueError("invalid_worker_session_intent")
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile.value, relay.intent)
    if relay.terminal is not None:
        verify_append_receipt(profile.value, relay.terminal)
    elif not pending:
        raise ServiceFault("journal_capture_pending")


def verify_session_history(
    profile: WorkCaptureProfile,
    connection: Connection,
    initial: WorkerLaunchClaimedCapsule,
    initial_hash: str | None,
    row: Any,
    *,
    pending: WorkerSessionReplacedCapsule | None = None,
) -> tuple[str | None, WorkerSessionReplacedCapsule | None]:
    """Authenticate the retained chain and current source, including old pending history.

    Only historical publication may supply its exact pending capsule. That path
    reports an already committed source mutation and does not return a credential.
    """
    records = _records(connection, UUID(initial.jobId))
    head_hash, previous = initial_hash, None
    try:
        for relay in records:
            cap = relay.capsule
            _verify(profile, relay, pending=pending == cap)
            if initial_hash is None or head_hash is None:
                raise ValueError("missing_worker_session_parent")
            if previous is None and cap.beforeGeneration > 1:
                _require_reclaimed_parent(relay, initial, initial_hash)
            else:
                validate_worker_session_parent(
                    cap.plan(), initial, previous, initial_hash, head_hash
                )
            head_hash = relay.terminal.recordHash if relay.terminal is not None else None
            previous = cap
        expected_generation = previous.afterGeneration if previous is not None else 1
        expected_session = previous.nextSessionId if previous is not None else initial.sessionId
        if (
            row["job"]["generation"] != expected_generation
            or row["session"]["generation"] != expected_generation
            or row["session"]["sessionId"] != expected_session
            or row["session"]["issuedAt"]
            != (previous.replacedAt if previous is not None else initial.createdAt)
            or row["session"]["state"] not in {"active", "revoked"}
            or row["session_active"] is not (row["session"]["state"] == "active")
            or launch_record_hashes(row, initial)
            != (initial.initialJobSha256, initial.initialSessionSha256)
        ):
            raise ValueError("worker_session_source_conflict")
        if previous is not None:
            job, session = dict(row["job"]), dict(row["session"])
            job.update(state=previous.beforeJobState, updatedAt=previous.replacedAt)
            job.pop("supervisorEvidenceRef", None)
            session["state"] = "active"
            session.pop("revokedAt", None)
            if (
                _hash(job) != previous.afterJobSha256
                or _hash(session) != previous.afterSessionSha256
            ):
                raise ValueError("worker_session_source_conflict")
    except ValueError, TypeError, KeyError:
        raise ServiceFault("worker_session_evidence_conflict", 409) from None
    return head_hash, previous


def propose_replacement(
    store: ControlStore,
    connection: Connection,
    row: Any,
    limits: tuple[dict[str, Any], ...],
    prepared: PreparedReplacement | None,
) -> ReplacementProposal:
    """Pin one exact active generation under the original authority locks."""
    profile = work_capture_profile(store, connection)
    initial, initial_hash = launch_evidence(store, connection, row["task_id"])
    head_hash, _ = verify_session_history(profile, connection, initial, initial_hash, row)
    if head_hash is None:
        raise ServiceFault("journal_capture_pending")
    policy, _ = PolicyStore(store).current(connection, "policy")
    job, session = row["job"], row["session"]
    plan = WorkerSessionReplacementPlan(
        providerAgentId=store.settings.instance_id,
        taskRef=initial.taskRef,
        jobId=initial.jobId,
        attemptId=initial.attemptId,
        resultId=initial.resultId,
        supervisorId=initial.supervisorId,
        coordinatorGeneration=initial.coordinatorGeneration,
        initialLaunchRecordHash=initial_hash,
        previousRecordHash=head_hash,
        beforeGeneration=job["generation"],
        afterGeneration=job["generation"] + 1,
        previousSessionId=session["sessionId"],
        nextSessionId=str(uuid4()),
        beforeJobSha256=_hash(job),
        beforeSessionSha256=_hash(session),
        beforeJobState=job["state"],
        jobCreatedAt=job["createdAt"],
        previousIssuedAt=session["issuedAt"],
        expiresAt=session["expiresAt"],
        policyActivationId=policy["activationId"],
        policyRevision=policy["revision"],
        policySha256=policy["definitionRef"]["sha256"],
        inheritedLimitsSha256=_hash(list(limits)),
    )
    if prepared is not None:
        if (
            profile.sha256 != prepared.proposal.profile.sha256
            or plan.stable_binding() != prepared.proposal.plan.stable_binding()
        ):
            raise ServiceFault("worker_session_plan_stale", 409)
        plan = prepared.proposal.plan
    return ReplacementProposal(profile, plan)


def reserve_replacement(proposal: ReplacementProposal) -> PreparedReplacement:
    """Reserve outside SQL; ambiguous replies recover the first next session identity."""
    plan, profile = proposal.plan, proposal.profile
    with JournalClient(profile.path) as client:
        value = client.reserve_worker_session_replacement(
            WorkerSessionReplacementIntent(
                transactionId=worker_session_transaction_id(profile.value.authorityRef, plan),
                bindingSha256=plan.transition_binding(),
                requestBindingSha256=plan.stable_binding(),
                scopes=["session"],
                entities=[EntityRef(family="worker_jobs", id=plan.jobId)],
                replacement=plan,
            )
        )
    return PreparedReplacement(ReplacementProposal(profile, value.replacement), value.intentReceipt)


def retain_replacement(
    store: ControlStore,
    connection: Connection,
    prepared: PreparedReplacement,
    row: Any,
    job: dict[str, Any],
    session: dict[str, Any],
) -> None:
    """Commit exact replacement observation atomically with the old verifier's removal."""
    plan, profile = prepared.proposal.plan, prepared.proposal.profile
    if work_capture_profile(store, connection).sha256 != profile.sha256 or (
        job["jobId"] != plan.jobId
        or job["generation"] != plan.afterGeneration
        or session["generation"] != plan.afterGeneration
        or session["sessionId"] != plan.nextSessionId
        or session["expiresAt"] != plan.expiresAt
        or job["completeBy"] != plan.expiresAt
        or session["state"] != "active"
        or job["state"] != plan.beforeJobState
        or session["issuedAt"] != job["updatedAt"]
        or str(row["holder"]) != plan.supervisorId
        or row["coordinator_generation"] != plan.coordinatorGeneration
    ):
        raise ServiceFault("worker_session_plan_stale", 409)
    if (
        connection.execute(
            text("SELECT count(*) FROM control.recovery_worker_sessions")
        ).scalar_one()
        >= MAX_REPLACEMENTS
    ):
        raise ServiceFault("journal_capacity_exceeded", 429)
    cap = WorkerSessionReplacedCapsule(
        **plan.model_dump(),
        kind="worker_session_replaced",
        intentHash=prepared.intent.recordHash,
        replacedAt=session["issuedAt"],
        afterJobSha256=_hash(job),
        afterSessionSha256=_hash(session),
    )
    bind_quota_owner(connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256)
    charge(connection, RELAY_BYTES, 0)
    connection.execute(
        text(
            "INSERT INTO control.recovery_worker_sessions "
            "(job_id,task_id,before_generation,next_session_id,"
            "transaction_id,capsule,intent_receipt) "
            "VALUES(:job,:task,:before,:next,:tx,CAST(:cap AS jsonb),CAST(:intent AS jsonb))"
        ),
        {
            "job": UUID(plan.jobId),
            "task": UUID(plan.taskRef.taskId),
            "before": plan.beforeGeneration,
            "next": UUID(plan.nextSessionId),
            "tx": UUID(prepared.intent.transactionId),
            "cap": cap.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


def publish_replacements(store: ControlStore, job: UUID) -> None:
    """Publish retained historical rotations in order, without recreating channel secrets."""
    with store.pools.ordinary.begin() as connection:
        profile = work_capture_profile(store, connection)
        records = _records(connection, job)
    for relay in records:
        if relay.terminal is not None:
            _verify(profile, relay)
            continue
        cap = relay.capsule
        with store.pools.ordinary.begin() as connection:
            if work_capture_profile(store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            initial, initial_hash = launch_evidence(store, connection, UUID(cap.taskRef.taskId))
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id"), {"id": job}
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise ServiceFault("worker_session_evidence_conflict", 409)
            verify_session_history(profile, connection, initial, initial_hash, row, pending=cap)
        publish_storage_quota(store, UUID(relay.intent.transactionId))
        with JournalClient(profile.path) as client:
            receipt = client.commit_intent(relay.intent, cap)
        with store.pools.ordinary.begin() as connection:
            if work_capture_profile(store, connection).sha256 != profile.sha256:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "UPDATE control.recovery_worker_sessions "
                    "SET terminal_receipt=CAST(:receipt AS jsonb) "
                    "WHERE job_id=:job AND before_generation=:before AND terminal_receipt IS NULL"
                ),
                {"job": job, "before": cap.beforeGeneration, "receipt": receipt.model_dump_json()},
            )
            initial, initial_hash = launch_evidence(store, connection, UUID(cap.taskRef.taskId))
            row = (
                connection.execute(
                    text("SELECT * FROM control.worker_jobs WHERE job_id=:id"), {"id": job}
                )
                .mappings()
                .one()
            )
            verify_session_history(profile, connection, initial, initial_hash, row)


def publish_pending_replacement(store: ControlStore) -> None:
    """Retry one historical job chain after mandatory interruption, before fresh work."""
    with store.pools.ordinary.begin() as connection:
        job = connection.execute(
            text(
                "SELECT job_id FROM control.recovery_worker_sessions "
                "WHERE terminal_receipt IS NULL ORDER BY job_id,before_generation LIMIT 1"
            )
        ).scalar_one_or_none()
    if job is not None:
        publish_replacements(store, job)


class WorkerSessionRelays:
    """Offer the oldest channel generations of a job to the reclaimer (ticket 62)."""

    kind: RelayKind = "worker_session"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published generations below a published one, from the oldest up.

        The latest generation stays until the finished job has its marker, so
        nothing seals here. A generation that a checkpoint names stays, with each
        later one, until then too. The table has no ordinal, so ``after`` is a position in
        a fixed order. A page below ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        if self._store.settings.kind != "agent" or not require_work_profile(
            self._store, connection
        ):
            return RelayPage(Path(), (), None)
        profile = work_capture_profile(self._store, connection)
        rows = (
            connection.execute(
                text("""
                    SELECT c.*,row_number() OVER(ORDER BY c.job_id,c.before_generation) AS place,
                        (SELECT count(*) FROM control.recovery_worker_sessions e
                            WHERE e.job_id=c.job_id AND e.before_generation<c.before_generation)
                            AS generations_before
                    FROM control.recovery_worker_sessions c
                    WHERE EXISTS(SELECT FROM control.recovery_relay_tombstones s
                            WHERE s.relay_kind='worker_stop' AND s.subject=c.job_id)
                        OR EXISTS(SELECT FROM control.recovery_worker_sessions n
                            WHERE n.job_id=c.job_id AND n.before_generation>c.before_generation
                                AND n.terminal_receipt IS NOT NULL)
                        AND NOT EXISTS(SELECT FROM control.recovery_worker_sessions p
                            WHERE p.job_id=c.job_id AND p.before_generation<=c.before_generation
                                AND (p.terminal_receipt IS NULL OR EXISTS(
                                    SELECT FROM control.recovery_worker_checkpoints k
                                    WHERE k.job_id=p.job_id AND
                                        (k.capsule->>'generation')::bigint=p.before_generation+1)))
                    ORDER BY place OFFSET :after LIMIT :limit
                """),
                {"after": after, "limit": limit},
            )
            .mappings()
            .all()
        )
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(profile.path, (), None)
        candidates = []
        chosen: set[UUID] = set()
        for row in rows:
            relay = _relay(row)
            _verify(profile, relay)
            if relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            if row["job_id"] not in chosen and row["generations_before"]:
                # An earlier generation is still here but not in this page.
                continue
            chosen.add(row["job_id"])
            candidates.append(
                RelayCandidate(
                    row["transaction_id"],
                    int(row["place"]),
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES,
                )
            )
        cursor = int(rows[-1]["place"]) if len(rows) == limit else None
        return RelayPage(profile.path, tuple(candidates), cursor)
