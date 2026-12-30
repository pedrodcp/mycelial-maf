"""Retain first worker launch authority before execution; never recreate a spent session.

The journal contains safe identities, hashes and queue observations. Neither the
opaque session token nor its authentication verifier enters custody. Publication
retries report the original launch reservation; they never run a process.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.goals import timestamp
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_journal import (
    AppendReceipt,
    JournalClient,
    ObservationTaskRef,
    ReservedWorkerLaunch,
    TransactionState,
    WorkerCapacity,
    WorkerLaunchClaimedCapsule,
    WorkerLaunchIntent,
    WorkerLaunchPlan,
    verify_append_receipt,
    worker_launch_entities,
    worker_launch_transaction_id,
)
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.recovery_session_change_types import JobRootLink
from mycelial.services.recovery_session_changes import JobChain
from mycelial.services.recovery_work import (
    WorkCaptureProfile,
    require_work_profile,
    work_capture_profile,
)
from mycelial.services.restore_gate import restored_closed_task
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge
from mycelial.services.worker_launch_controls import (
    LaunchControlObservation,
    LaunchRecoveryFacts,
    LaunchStorage,
    task_control_row,
)

MAX_LAUNCHES = 4096
RELAY_BYTES = 32768
RECOVERABLE_RELAY_BYTES = 98304
# These relays are large, so a small batch already holds at most 768 KiB.
MIN_RECLAIM_LAUNCHES = 8


def _hash(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


@dataclass(frozen=True)
class LaunchProposal:
    """Carry checked first-launch facts across the external custody boundary."""

    profile: WorkCaptureProfile
    plan: WorkerLaunchPlan


@dataclass(frozen=True)
class PreparedLaunch:
    """Carry independently reserved identities, never worker channel credentials."""

    proposal: LaunchProposal
    intent: AppendReceipt


def propose_launch(
    store: ControlStore,
    connection: Connection,
    task: dict[str, Any],
    request: dict[str, Any],
    registration: dict[str, Any],
    references: tuple[dict[str, Any], ...],
    limits: dict[str, Any],
    deadline: datetime,
    prepared: PreparedLaunch | None,
) -> LaunchProposal | None:
    """Pin first IDs after ordinary admission, then repeat exact source CAS after I/O."""
    if not require_work_profile(store, connection):
        if prepared is not None:
            raise ServiceFault("journal_identity_mismatch", 403)
        return None
    profile = work_capture_profile(store, connection)
    policy, _ = PolicyStore(store).current(connection, "policy")
    handler = connection.execute(
        text(
            "SELECT record FROM control.definition_activations "
            "WHERE record->>'kind'='custom_handler' "
            "AND record->'definitionRef'=CAST(:ref AS jsonb) "
            "ORDER BY (record->>'revision')::bigint DESC LIMIT 1"
        ),
        {"ref": rfc8785.dumps(registration["handlerRef"]).decode()},
    ).scalar_one_or_none()
    if handler is None or handler["state"] != "active" or not request["reserved"]:
        raise ServiceFault("worker_launch_unavailable", 409)
    view = task["record"]
    plan = WorkerLaunchPlan(
        providerAgentId=store.settings.instance_id,
        taskRef=ObservationTaskRef.model_validate(view["taskRef"]),
        jobId=str(uuid4()),
        attemptId=str(uuid4()),
        sessionId=str(uuid4()),
        resultId=str(uuid4()),
        beforeTaskRevision=view["revision"],
        beforeTaskSha256=_hash(view),
        acceptedTermsSha256=_hash(view["acceptedTerms"]),
        inputSha256=_hash(task["input"]),
        inputProvenanceSha256=_hash(task["provenance"]),
        inputReferencesSha256=_hash(list(references)),
        handlerSha256=_hash(registration),
        handlerActivationId=handler["activationId"],
        handlerActivationRevision=handler["revision"],
        policyActivationId=policy["activationId"],
        policyRevision=policy["revision"],
        policySha256=policy["definitionRef"]["sha256"],
        inheritedLimitsSha256=_hash({key: val for key, val in limits.items() if type(val) is int}),
        acceptedAt=request["decision"]["decidedAt"],
        taskCompleteBy=view["acceptedTerms"]["completeBy"],
        inputCollectedAt=timestamp(task["input_collected_at"]),
        inputDeleteBy=timestamp(task["input_delete_by"]),
        completeBy=timestamp(deadline),
        recovery=LaunchRecoveryFacts(beforeTask=task_control_row(task)),
    )
    if prepared is not None:
        if (
            profile.sha256 != prepared.proposal.profile.sha256
            or plan.stable_binding() != prepared.proposal.plan.stable_binding()
            or (
                prepared.proposal.plan.recovery is not None
                and plan.recovery != prepared.proposal.plan.recovery
            )
        ):
            raise ServiceFault("worker_launch_plan_stale", 409)
        plan = prepared.proposal.plan
    return LaunchProposal(profile, plan)


def reserve_launch(proposal: LaunchProposal) -> PreparedLaunch:
    """Recover first IDs after an ambiguous reply without replacing a launch identity."""
    plan, profile = proposal.plan, proposal.profile
    with JournalClient(profile.path) as client:
        reserved = client.reserve_worker_launch(
            WorkerLaunchIntent(
                transactionId=worker_launch_transaction_id(profile.value.authorityRef, plan),
                bindingSha256=plan.transition_binding(),
                requestBindingSha256=plan.stable_binding(),
                scopes=["accounting", "session"],
                entities=worker_launch_entities(plan),
                launch=plan,
            )
        )
    return PreparedLaunch(LaunchProposal(profile, reserved.launch), reserved.intentReceipt)


def _capacity(row: Any) -> WorkerCapacity:
    return WorkerCapacity(
        pending=row["pending"], running=row["running"], returnReserved=row["return_reserved"]
    )


def retain_launch(
    store: ControlStore,
    connection: Connection,
    prepared: PreparedLaunch,
    task: dict[str, Any],
    job: dict[str, Any],
    session: dict[str, Any],
    supervisor: UUID,
    generation: int,
    before_capacity: Any,
    before_storage: LaunchStorage | None,
) -> None:
    """Retain observed job/session/capacity with their owning SQL transaction."""
    plan, profile = prepared.proposal.plan, prepared.proposal.profile
    if work_capture_profile(store, connection).sha256 != profile.sha256 or (
        job["jobId"] != plan.jobId
        or job["attemptId"] != plan.attemptId
        or session["sessionId"] != plan.sessionId
        or session["jobId"] != plan.jobId
        or job["context"]["taskRef"] != plan.taskRef.model_dump()
        or job["completeBy"] != plan.completeBy
        or session["expiresAt"] != plan.completeBy
        or job["state"] != "starting"
        or session["state"] != "active"
    ):
        raise ServiceFault("worker_launch_plan_stale", 409)
    if (
        connection.execute(
            text("SELECT count(*) FROM control.recovery_worker_launches")
        ).scalar_one()
        >= MAX_LAUNCHES
    ):
        raise ServiceFault("journal_capacity_exceeded", 429)
    after = (
        connection.execute(text("SELECT * FROM control.work_capacity WHERE singleton"))
        .mappings()
        .one()
    )
    controls = None
    if plan.recovery is not None:
        if before_storage is None:
            raise ServiceFault("worker_launch_plan_stale", 409)
        charge(connection, RECOVERABLE_RELAY_BYTES, 0)
        usage = (
            connection.execute(
                text(
                    "SELECT control_bytes,payload_bytes FROM control.storage_usage WHERE singleton"
                )
            )
            .mappings()
            .one()
        )
        controls = LaunchControlObservation(
            afterTask=task_control_row(task),
            job=job,
            session=session,
            beforeCapacityRevision=before_capacity["revision"],
            afterCapacityRevision=after["revision"],
            beforeStorage=before_storage,
            afterStorage=LaunchStorage(
                controlBytes=usage["control_bytes"], payloadBytes=usage["payload_bytes"]
            ),
        )
    else:
        # Exact historical retry of a first plan created before safe snapshots
        # existed. Never replace its signed bytes or manufacture omitted facts.
        charge(connection, RELAY_BYTES, 0)
    capsule = WorkerLaunchClaimedCapsule(
        **plan.model_dump(),
        kind="worker_launch_claimed",
        intentHash=prepared.intent.recordHash,
        supervisorId=str(supervisor),
        coordinatorGeneration=generation,
        createdAt=job["createdAt"],
        initialJobSha256=_hash(job),
        initialSessionSha256=_hash(session),
        afterTaskRevision=task["record"]["revision"],
        afterTaskSha256=_hash(task["record"]),
        beforeCapacity=_capacity(before_capacity),
        afterCapacity=_capacity(after),
        controls=controls,
    )
    if capsule.transition_binding() != prepared.intent.bindingSha256:
        raise ServiceFault("worker_launch_plan_stale", 409)
    connection.execute(
        text(
            "INSERT INTO control.recovery_worker_launches "
            "(task_id,job_id,transaction_id,capsule,intent_receipt) "
            "VALUES(:task,:job,:tx,CAST(:cap AS jsonb),CAST(:intent AS jsonb))"
        ),
        {
            "task": UUID(plan.taskRef.taskId),
            "job": UUID(plan.jobId),
            "tx": UUID(prepared.intent.transactionId),
            "cap": capsule.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


@dataclass(frozen=True)
class _Relay:
    capsule: WorkerLaunchClaimedCapsule
    intent: AppendReceipt
    terminal: AppendReceipt | None


def _relay(connection: Connection, task: UUID) -> _Relay | None:
    row = (
        connection.execute(
            text("SELECT * FROM control.recovery_worker_launches WHERE task_id=:id"), {"id": task}
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        cap = WorkerLaunchClaimedCapsule.model_validate(row["capsule"])
        if (cap.taskRef.taskId, cap.jobId) != (str(task), str(row["job_id"])):
            raise ValueError("invalid_worker_launch_key")
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        if intent.transactionId != str(row["transaction_id"]):
            raise ValueError("invalid_worker_launch_transaction")
        return _Relay(
            cap,
            intent,
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None,
        )
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _verify(profile: WorkCaptureProfile, relay: _Relay, *, pending: bool = False) -> None:
    try:
        ReservedWorkerLaunch(intentReceipt=relay.intent, launch=relay.capsule.plan())
        TransactionState(
            state="committed" if relay.terminal else "pending",
            intentReceipt=relay.intent,
            terminalReceipt=relay.terminal,
        )
        if relay.capsule.intentHash != relay.intent.recordHash:
            raise ValueError("invalid_worker_launch_intent")
    except ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile.value, relay.intent)
    if relay.terminal is not None:
        verify_append_receipt(profile.value, relay.terminal)
    elif not pending:
        raise ServiceFault("journal_capture_pending")


def launch_evidence(
    store: ControlStore,
    connection: Connection,
    task: UUID,
) -> tuple[WorkerLaunchClaimedCapsule, str]:
    """Authenticate original launch receipts without authorizing a current generation."""
    relay = _relay(connection, task)
    if relay is None:
        raise ServiceFault("worker_launch_capture_required", 409)
    _verify(work_capture_profile(store, connection), relay)
    if relay.terminal is None:
        raise ServiceFault("journal_capture_pending")
    return relay.capsule, relay.terminal.recordHash


def launch_record_hashes(row: Any, initial: WorkerLaunchClaimedCapsule) -> tuple[str, str]:
    """Compare historical initial records after separately verifying generation history.

    This projection only verifies hashes. It never writes or recreates an active
    session, and its caller must authenticate every later replacement first.
    """
    job, session = dict(row["job"]), dict(row["session"])
    job.update(state="starting", updatedAt=job["createdAt"], generation=1)
    job.pop("supervisorEvidenceRef", None)
    session.update(
        state="active", generation=1, sessionId=initial.sessionId, issuedAt=initial.createdAt
    )
    session.pop("revokedAt", None)
    return _hash(job), _hash(session)


def _source(
    store: ControlStore, connection: Connection, relay: _Relay, profile: WorkCaptureProfile
) -> None:
    cap = relay.capsule
    row = (
        connection.execute(
            text(
                "SELECT j.*,t.record FROM control.worker_jobs j "
                "JOIN control.work_tasks t USING(task_id) "
                "WHERE j.task_id=:task"
            ),
            {"task": UUID(cap.taskRef.taskId)},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        raise ServiceFault("worker_launch_evidence_conflict", 409)
    from mycelial.services.recovery_worker_session import verify_session_history

    verify_session_history(
        profile,
        connection,
        cap,
        relay.terminal.recordHash if relay.terminal is not None else None,
        row,
    )
    if (
        row["job"]["state"] == "stopped"
        or connection.execute(
            text("SELECT 1 FROM control.recovery_worker_stops WHERE job_id=:id"),
            {"id": row["job_id"]},
        ).scalar_one_or_none()
        is not None
    ):
        from mycelial.services.recovery_worker_stop import require_stop_publication

        require_stop_publication(store, connection, row["job_id"])
    initial_job_hash, initial_session_hash = launch_record_hashes(row, cap)
    if (
        str(row["job_id"]) != cap.jobId
        or str(row["result_id"]) != cap.resultId
        or str(row["holder"]) != cap.supervisorId
        or row["coordinator_generation"] != cap.coordinatorGeneration
        or initial_job_hash != cap.initialJobSha256
        or initial_session_hash != cap.initialSessionSha256
        or row["record"]["taskRef"] != cap.taskRef.model_dump()
        or _hash(row["record"]["acceptedTerms"]) != cap.acceptedTermsSha256
        or row["record"]["revision"] < cap.afterTaskRevision
        or (
            row["record"]["revision"] == cap.afterTaskRevision
            and _hash(row["record"]) != cap.afterTaskSha256
        )
    ):
        raise ServiceFault("worker_launch_evidence_conflict", 409)


def _continued_source(
    store: ControlStore, connection: Connection, relay: _Relay, task: UUID
) -> bool:
    """Authenticate a task whose current job is a K1 continuation of its first launch.

    Returns ``False`` when the task's current job is still the first launch's
    job (ticket 31 capture applies unchanged). Otherwise the current job must
    be rooted by a published ``job_continued`` record of the same attempt,
    every later link must be published, the current row must be the chain's
    latest after-state, and the first job must be archived stopped.
    """
    row = (
        connection.execute(
            text(
                "SELECT j.*,t.record AS task_record FROM control.worker_jobs j "
                "JOIN control.work_tasks t USING(task_id) WHERE j.task_id=:task"
            ),
            {"task": task},
        )
        .mappings()
        .one_or_none()
    )
    if row is None or str(row["job_id"]) == relay.capsule.jobId:
        return False
    from mycelial.services.recovery_continued_jobs import require_continued_job

    latest = require_continued_job(store, connection, row, row["task_record"])
    if latest.attemptId != relay.capsule.attemptId:
        raise ServiceFault("worker_launch_evidence_conflict", 409)
    archived = connection.execute(
        text("SELECT job FROM control.worker_history WHERE job_id=:job AND task_id=:task"),
        {"job": UUID(relay.capsule.jobId), "task": task},
    ).scalar_one_or_none()
    if not isinstance(archived, dict) or archived.get("state") != "stopped":
        raise ServiceFault("worker_launch_evidence_conflict", 409)
    return True


def _finished(store: ControlStore, connection: Connection, job: UUID) -> bool:
    """Report a job whose signed marker replaced its launch and channel history."""
    from mycelial.services.recovery_worker_stop import finished_job

    return finished_job(store, connection, job) is not None


def require_launch_publication(store: ControlStore, connection: Connection, task: UUID) -> None:
    """Deny dependent session/task use until the exact job root has signed custody.

    A first job needs its exact first launch (ticket 31). A continued job
    (ticket 47 K1) needs the first launch of its attempt plus its own published
    K1 root and every later link (decision 3).
    """
    if not require_work_profile(store, connection):
        return
    job = connection.execute(
        text("SELECT job_id FROM control.worker_jobs WHERE task_id=:id"), {"id": task}
    ).scalar_one_or_none()
    if job is None:
        return
    if _finished(store, connection, job):
        return
    relay = _relay(connection, task)
    if relay is None:
        if restored_closed_task(connection, task):
            return
        raise ServiceFault("worker_launch_capture_required", 409)
    profile = work_capture_profile(store, connection)
    _verify(profile, relay)
    if _continued_source(store, connection, relay, task):
        return
    _source(store, connection, relay, profile)


def job_root(store: ControlStore, connection: Connection, job_id: UUID) -> JobChain:
    """Resolve the one root and the published head of a stable capability job (decision 3).

    A first job is rooted by ticket 31's ``worker_launch_claimed`` relay; its
    head is the latest of that launch, its ticket 31 replacements and any later
    session change (I1-I3). A continued job is rooted by its K1
    ``job_continued`` session change and every later link is a session change.
    A job with neither is ``uncaptured`` (legacy, I3). Both roots for one job
    is a conflict. This only reads and authenticates retained receipts; it
    never writes, re-issues a channel or authorizes use by itself: callers use
    ``JobChain.require_published`` for ordinary dependents and ``link`` to
    name the root and parent in a new plan.
    """
    if require_work_profile(store, connection) and _finished(store, connection, job_id):
        # A finished job never opens a channel or continues again.
        raise ServiceFault("worker_launch_evidence_conflict", 409)
    continued = store.session.chain(connection, "worker_jobs", job_id)
    row = (
        connection.execute(
            text("SELECT task_id FROM control.recovery_worker_launches WHERE job_id=:id"),
            {"id": job_id},
        )
        .mappings()
        .one_or_none()
    )
    if continued is not None:
        if row is not None:
            raise ServiceFault("worker_launch_evidence_conflict", 409)
        return continued
    later = store.session.relays(connection, "worker_jobs", job_id)
    if row is None:
        return JobChain(JobRootLink(origin="worker_launch", state="uncaptured"), None, None)
    launch = _relay(connection, row["task_id"])
    if launch is None or launch.capsule.jobId != str(job_id):
        raise ServiceFault("worker_launch_evidence_conflict", 409)
    profile = work_capture_profile(store, connection)
    _verify(profile, launch, pending=True)
    if launch.terminal is None:
        root = JobRootLink(
            origin="worker_launch", state="pending", recordHash=launch.intent.recordHash
        )
        return JobChain(root, None, None)
    from mycelial.services.recovery_worker_session import _records
    from mycelial.services.recovery_worker_session import _verify as _verify_replacement

    replacements = _records(connection, job_id)
    for replacement in replacements:
        _verify_replacement(profile, replacement, pending=True)
    head_hash: str | None = launch.terminal.recordHash
    head_generation = 1
    if replacements:
        last = replacements[-1]
        head_hash = last.terminal.recordHash if last.terminal is not None else None
        head_generation = last.capsule.afterGeneration
    complete = all(item.terminal is not None for item in replacements)
    if later:
        # Session changes of a first job (interruption) follow every ticket 31
        # replacement: the revoked channel can never be replaced again.
        if any(item.capsule.plan.root is None for item in later) or any(
            item.capsule.after.generation < head_generation for item in later
        ):
            raise ServiceFault("worker_launch_evidence_conflict", 409)
        tail = later[-1]
        head_hash = tail.terminal.recordHash if tail.terminal is not None else None
        head_generation = tail.capsule.after.generation
    complete = (
        complete
        and head_hash is not None
        and not store.session.pending(connection, "worker_jobs", job_id)
    )
    root = JobRootLink(
        origin="worker_launch",
        state="published" if complete else "pending",
        recordHash=launch.terminal.recordHash,
    )
    if not complete:
        return JobChain(root, None, None)
    return JobChain(root, head_hash, head_generation)


def publish_launch(store: ControlStore, task: UUID) -> None:
    """Retry only historical publication; do not recreate a token, job or process."""
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return
        relay = _relay(connection, task)
        if relay is None:
            return
        profile = work_capture_profile(store, connection)
        _verify(profile, relay, pending=True)
        if _finished(store, connection, UUID(relay.capsule.jobId)):
            return
        if relay.terminal is not None and _continued_source(store, connection, relay, task):
            # The first launch is historical; its continued job publishes K1.
            return
        _source(store, connection, relay, profile)
    if relay.terminal is not None:
        return
    with JournalClient(profile.path) as client:
        terminal = client.commit_intent(relay.intent, relay.capsule)
    with store.pools.ordinary.begin() as connection:
        if work_capture_profile(store, connection).sha256 != profile.sha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        connection.execute(
            text(
                "UPDATE control.recovery_worker_launches "
                "SET terminal_receipt=CAST(:receipt AS jsonb) "
                "WHERE task_id=:id AND terminal_receipt IS NULL"
            ),
            {"id": task, "receipt": terminal.model_dump_json()},
        )
        require_launch_publication(store, connection, task)


def publish_pending_launch(store: ControlStore) -> None:
    """Publish at most one retained launch after mandatory session revocation runs."""
    with store.pools.ordinary.begin() as connection:
        task = connection.execute(
            text(
                "SELECT task_id FROM control.recovery_worker_launches "
                "WHERE terminal_receipt IS NULL ORDER BY task_id LIMIT 1"
            )
        ).scalar_one_or_none()
    if task is not None:
        publish_launch(store, task)


class WorkerLaunchRelays:
    """Offer the launches of marked jobs to the reclaimer (ticket 62)."""

    kind: RelayKind = "worker_launch"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return each launch whose finished job already has its marker.

        ``after`` is a position in a fixed order. A page below
        ``MIN_RECLAIM_LAUNCHES`` waits for more.
        """
        if self._store.settings.kind != "agent" or not require_work_profile(
            self._store, connection
        ):
            return RelayPage(Path(), (), None)
        profile = work_capture_profile(self._store, connection)
        rows = connection.execute(
            text("""
                SELECT c.task_id FROM control.recovery_worker_launches c
                    JOIN control.recovery_relay_tombstones s
                        ON s.relay_kind='worker_stop' AND s.subject=c.job_id
                WHERE c.terminal_receipt IS NOT NULL
                ORDER BY c.task_id OFFSET :after LIMIT :limit
            """),
            {"after": after, "limit": limit},
        ).all()
        if len(rows) < MIN_RECLAIM_LAUNCHES:
            return RelayPage(profile.path, (), None)
        candidates = []
        for place, row in enumerate(rows, start=after + 1):
            relay = _relay(connection, row.task_id)
            if relay is None or relay.terminal is None:
                raise ServiceFault("journal_capture_pending")
            _verify(profile, relay)
            candidates.append(
                RelayCandidate(
                    UUID(relay.capsule.jobId),
                    place,
                    relay.intent.transactionId,
                    relay.terminal,
                    RELAY_BYTES if relay.capsule.recovery is None else RECOVERABLE_RELAY_BYTES,
                )
            )
        return RelayPage(
            profile.path, tuple(candidates), after + limit if len(rows) == limit else None
        )
