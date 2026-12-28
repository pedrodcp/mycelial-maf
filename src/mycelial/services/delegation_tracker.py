"""Reconcile recorded children without treating delivery or local stopping as remote cessation.

Ticket 46 captures the parent's view of each delegated child attempt as a closed
``DelegationState`` in journal family ``work_attempts`` with the child attempt's
``action_id`` as subject (the same subject as the requester's attempt records):

* N5 ``child_stop_intent`` (always mandatory): the persisted ``stopMessage``
  (``work.withdraw``/``task.cancel``) and ``childState="never_accepted"`` from the
  local no-claim fact. ``client.deliver`` runs only after its terminal proof.
* S1 ``child_observed``: the observed ``childState``, ``childTaskRef``,
  ``childExternalEffectState``, ``rootReconciled`` and provider task revision.
  It is mandatory only when the result is ``never_accepted``. An older provider
  revision, a regressing state at an equal revision, or an equal revision whose
  provider view digest (``providerSha256``) differs, is rejected.

The parent's ``childrenStopState`` can only become ``confirmed`` once the S1/N5
relay is published, which happens after the owning transaction commits. Each
pass therefore re-aggregates the parent in a follow-up transaction after
publication, and the poll keeps selecting a child while its relay is pending.

``TaskCancellation.children_state`` may count a child as stopped only from a
published relay in that family/subject whose ``capsule.after.kind`` is
``delegation`` and whose ``childState`` is ``finished`` or ``never_accepted``.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.contracts import validate_record
from mycelial.services.delegation import task_settled, task_stopped
from mycelial.services.history_retention import history_available
from mycelial.services.pagination import PageQuery
from mycelial.services.recovery_child_change_types import (
    ChildFamily,
    ChildOperation,
    DelegationState,
)
from mycelial.services.recovery_records import record_available
from mycelial.services.recovery_relay_reclaim import marker_subject
from mycelial.services.settings import ServiceFault

if TYPE_CHECKING:
    from mycelial.services.recovery_child_changes import PreparedChild
    from mycelial.services.work import WorkStore

# Journal family of every captured delegation change; the subject is the action ID.
DELEGATION_FAMILY: ChildFamily = "work_attempts"
# Journal family of the parent task's cancellation changes (S2/S3).
PARENT_FAMILY: ChildFamily = "work_tasks"


def provider_view_digest(view: Mapping[str, Any]) -> str:
    """Return the closed digest of a provider task view at one revision.

    Mirrors the root's S4 fingerprint: the child-stop aggregate and the
    external-effect observation may change at one revision, so they are
    excluded. Any other difference at an equal revision is a conflict.
    """
    core = dict(view)
    core.pop("externalEffectState", None)
    cancellation = dict(core.get("cancellation") or {})
    cancellation.pop("childrenStopState", None)
    core["cancellation"] = cancellation
    return hashlib.sha256(rfc8785.dumps(core)).hexdigest()


def delegation_state(
    parent: UUID,
    row: Mapping[str, Any],
    record: Mapping[str, Any],
    *,
    provider_revision: int | None,
    provider_sha256: str | None = None,
) -> DelegationState:
    """Project a child attempt record onto closed IDs, states and the provider revision.

    The stop message body, decision terms and contracts stay in the protected row;
    only the stop kind and message ID are retained.
    """
    stop = record.get("stopMessage")
    task = record.get("childTaskRef")
    if task is None and stop is not None and stop.get("kind") == "task.cancel":
        task = stop["payload"]["taskRef"]
    try:
        return DelegationState(
            parentTaskId=str(parent),
            actionId=str(row["action_id"]),
            requestId=str(row["request_id"]),
            providerId=str(row["provider_id"]),
            claimed="claimId" in record,
            stopKind="none" if stop is None else stop["kind"],
            stopMessageId=None if stop is None else stop["messageId"],
            childState=record.get("childState"),
            childTaskId=None if task is None else task["taskId"],
            childExternalEffectState=record.get("childExternalEffectState"),
            rootReconciled=record.get("rootReconciled", False),
            providerRevision=provider_revision,
            providerSha256=provider_sha256,
        )
    except KeyError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _change_key(action: UUID, operation: ChildOperation, before: DelegationState) -> UUID:
    """Derive one stable change identity so an exact retry reuses the same intent."""
    before_sha = hashlib.sha256(
        rfc8785.dumps(before.model_dump(mode="json", exclude_none=True))
    ).hexdigest()
    return uuid5(action, f"mycelial:delegation:v1:{operation}:{before_sha}")


class DelegationTracker:
    """Use installed finite transports and a rotating four-child reconciliation batch."""

    def __init__(self, work: WorkStore) -> None:
        """Borrow the owning work store; received records cannot install transports."""
        self.work, self.store = work, work.store
        self.after: UUID | None = None
        self.task_after: UUID | None = None

    @staticmethod
    def _attempts(connection: Connection, parent: UUID, after: UUID, limit: int) -> list[Any]:
        return list(
            connection.execute(
                text(
                    "SELECT a.action_id,a.request_id,a.provider_id,a.record "
                    "FROM control.work_attempts a "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE s.record->'parentTaskRef'->>'taskId'=:parent "
                    "AND (CAST(:after AS uuid) IS NULL OR a.action_id>CAST(:after AS uuid)) "
                    "ORDER BY a.action_id LIMIT :limit"
                ),
                {"parent": str(parent), "after": after, "limit": limit},
            ).mappings()
        )

    def progress(
        self, identity: AuthenticatedIdentity, parent: UUID, query: PageQuery | None = None
    ) -> dict[str, Any]:
        """Expose child control progress only to the parent's authorised owner."""
        query = query or PageQuery()
        with self.store.pools.control.begin() as connection:
            self.work.policy._lock_authority(connection)
            self.store.authorize(
                connection, identity.principal_id, "owner:records:read", identity.receiver_id
            )
            self.store.assert_identity_current(connection, identity)
            task = self.work.cancellation.load(connection, parent)
            network = UUID(self.store.settings.network_id)
            kind = f"children:{self.store.settings.instance_id}:{parent}"
            after = query.after(identity.principal_id, network, kind)
            rows = self._attempts(connection, parent, after, query.page.limit + 1)
            children = []
            for row in rows[: query.page.limit]:
                record = row["record"]
                child = {
                    "requestId": str(row["request_id"]),
                    "providerAgentId": str(row["provider_id"]),
                    "state": record.get(
                        "childState", "uncertain" if "claimId" in record else "pending"
                    ),
                    "stopRequested": "stopMessage" in record,
                }
                if "childTaskRef" in record:
                    child["taskRef"] = record["childTaskRef"]
                if "childExternalEffectState" in record:
                    child["externalEffectState"] = record["childExternalEffectState"]
                children.append(child)
            result: dict[str, Any] = {
                "taskRef": task["record"]["taskRef"],
                "children": children,
            }
            if len(rows) > query.page.limit:
                result["nextCursor"] = query.cursor(
                    rows[query.page.limit - 1]["action_id"],
                    identity.principal_id,
                    network,
                    kind,
                )
            validate_record("DelegationProgress", result)
            return result

    def poll(self) -> None:
        """Retry storage outages without losing recorded descendants or stopping the driver."""
        try:
            self._poll()
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _poll(self) -> None:
        self._security_poll()
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            rows = list(
                connection.execute(
                    text(
                        "SELECT a.action_id,s.record->'parentTaskRef'->>'taskId' AS parent "
                        "FROM control.work_attempts a "
                        "JOIN control.work_searches s USING(goal_id,operation_id) "
                        "WHERE s.record ? 'parentTaskRef' AND "
                        "(COALESCE(a.record->>'childState','') "
                        "NOT IN ('finished','never_accepted') "
                        "OR a.record->>'rootReconciled'='false' "
                        # Captured children only (legacy rows have no relays): a
                        # stop whose S1/N5 relay is unpublished, or whose parent
                        # has not yet confirmed its children after publication,
                        # is selected again so a later pass finishes the job.
                        "OR EXISTS(SELECT FROM control.recovery_child_changes c "
                        "WHERE c.family='work_attempts' AND c.subject=a.action_id "
                        "AND (c.terminal_receipt IS NULL OR EXISTS("
                        "SELECT FROM control.work_tasks t "
                        "WHERE t.task_id::text=s.record->'parentTaskRef'->>'taskId' "
                        "AND t.record->'cancellation'->>'state'='unconfirmed' "
                        "AND t.record->'cancellation'->>'childrenStopState'<>'confirmed')))) "
                        "AND (CAST(:after AS uuid) IS NULL OR a.action_id>CAST(:after AS uuid)) "
                        "ORDER BY a.action_id LIMIT 4"
                    ),
                    {"after": self.after},
                ).mappings()
            )
        if not rows:
            self.after = None
        for row in rows:
            self.after = row["action_id"]
            try:
                self.reconcile(UUID(row["parent"]), row["action_id"])
            except ServiceFault:
                # Nothing is settled merely because a provider/authority is offline.
                continue

    def _security_poll(self) -> None:
        """Observe restrictions independently when a suspended requester cannot send a stop."""
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            tasks = list(
                connection.execute(
                    text(
                        "SELECT task_id,requester_id FROM control.work_tasks "
                        "WHERE record->>'lifecycle'='open' "
                        "AND record->'acceptedTerms' ? 'parentTaskRef' "
                        "AND (CAST(:after AS uuid) IS NULL OR task_id>CAST(:after AS uuid)) "
                        "ORDER BY task_id LIMIT 4"
                    ),
                    {"after": self.task_after},
                ).mappings()
            )
        if not tasks:
            self.task_after = None
        for item in tasks:
            self.task_after = item["task_id"]
            denied = False
            try:
                self.work._membership(item["requester_id"])
            except ServiceFault as error:
                denied = error.status == 403
                if not denied:
                    continue
            with self.store.pools.control.begin() as connection:
                self.work.fence(connection, None)
                self.work.policy._lock_authority(connection)
                task = self.work.cancellation.load(connection, item["task_id"])
                if not denied:
                    try:
                        self.work.continuation(connection, task)
                    except ServiceFault as error:
                        denied = error.status == 403
                if denied:
                    self.work.cancellation.request(connection, task, "security_restricted")
                    self.work.cancellation.settle_pending(connection, task)

    def reconcile(self, parent: UUID, action: UUID) -> None:
        """Persist stop intent before I/O and settle only authoritative provider evidence."""
        with self.store.pools.ordinary.begin() as connection:
            generation = self.work.fence(connection, None)
            self.work.policy._lock_authority(connection)
            task = self.work.cancellation.load(connection, parent)
            self.work._advance_task(connection, task)
            row = self._load(connection, parent, action)
            message, record = row["message"], dict(row["record"])
            stopping = task["record"]["cancellation"]["state"] != "none"
            if not stopping and task["record"]["lifecycle"] == "open":
                try:
                    self.work.continuation(connection, task)
                except ServiceFault as error:
                    if error.status == 403:
                        self.work.cancellation.request(connection, task, "security_restricted")
                        stopping = True
                    else:
                        raise
            requester = task["requester_id"]
        # A child whose published S1/N5 record already shows it stopped is
        # re-selected only to finish the parent (or the root's capacity
        # reconciliation). Its stop message is never delivered again.
        stopped_before = self._already_stopped(parent, action, record)
        if stopped_before and record.get("rootReconciled") is not False:
            # Nothing is outstanding for the child itself: no provider is
            # queried and only the parent's follow-up settlement runs.
            self._settle_after_publication(parent, action, generation, [])
            return
        try:
            self.work._membership(requester)
        except ServiceFault as error:
            if error.status == 403:
                with self.store.pools.control.begin() as connection:
                    self.work.fence(connection, generation)
                    self.work.policy._lock_authority(connection)
                    task = self.work.cancellation.load(connection, parent)
                    self.work.cancellation.request(connection, task, "security_restricted")
                    stopping = True
            elif not stopping:
                raise
        client = self.work.remote.get(row["provider_id"])
        if client is None:
            raise ServiceFault("child_authority_unavailable")
        keys: list[UUID] = []
        if stopping and not stopped_before:
            with self.store.pools.control.begin() as connection:
                self.work.fence(connection, generation)
                self.work.policy._lock_authority(connection)
                current = self._load(connection, parent, action)
                record = dict(current["record"])
                if "claimId" not in record:
                    # The local non-reclaimable dispatch claim is absent under
                    # the same lock that now blocks every fresh parent action.
                    before = dict(record)
                    record["childState"] = "never_accepted"
                    self._remember(
                        keys,
                        self._captured_save(
                            connection, "child_stop_intent", parent, current, before, record
                        ),
                    )
                    task = self.work.cancellation.load(connection, parent)
                    self.work.cancellation.children_state(connection, task)
                    self.work._save_task(connection, task)
                    self.work.cancellation.settle_pending(connection, task)
                    stopped_unclaimed = True
                else:
                    stopped_unclaimed = False
                    if "stopMessage" not in record:
                        # Withdraw first, even if acceptance is still unknown. A
                        # subsequent accepted decision is cancelled using its real task.
                        before = dict(record)
                        record["stopMessage"] = self._message(
                            row["provider_id"],
                            "work.withdraw",
                            {"requestId": str(row["request_id"])},
                        )
                        self._remember(
                            keys,
                            self._captured_save(
                                connection, "child_stop_intent", parent, current, before, record
                            ),
                        )
            if stopped_unclaimed:
                self._settle_after_publication(parent, action, generation, keys)
                return
            # The stop intent must hold terminal proof before the message leaves.
            self._require_published(action, keys)
            keys = []
            client.deliver(record["stopMessage"])
        decision = client.request(row["request_id"])
        child_state, task_ref = "uncertain", None
        child_view = None
        if decision["decision"] in {"declined", "withdrawn", "expired"}:
            child_state = "never_accepted"
        elif decision["decision"] == "accepted":
            if decision["acceptedTerms"] != record.get("terms"):
                raise ServiceFault("invalid_service_response")
            task_ref = decision["taskRef"]
            if stopping and not stopped_before:
                with self.store.pools.control.begin() as connection:
                    self.work.fence(connection, generation)
                    self.work.policy._lock_authority(connection)
                    current = self._load(connection, parent, action)
                    record = dict(current["record"])
                    if record.get("stopMessage", {}).get("kind") != "task.cancel":
                        before = dict(record)
                        record["stopMessage"] = self._message(
                            row["provider_id"], "task.cancel", {"taskRef": task_ref}
                        )
                        self._remember(
                            keys,
                            self._captured_save(
                                connection, "child_stop_intent", parent, current, before, record
                            ),
                        )
                self._require_published(action, keys)
                keys = []
                client.deliver(record["stopMessage"])
            child_view = client.task(UUID(task_ref["taskId"]))
            child_state = "finished" if task_stopped(child_view) else "accepted"
        # The accepted bounded terms survive private request erasure. Missing
        # raw content alone cannot establish that no allocation ever existed.
        unit = record.get("terms", {}).get("requestUnitRef")
        if unit is None and message is not None:
            unit = message["payload"].get("requestUnitRef")
        root_reconciled = unit is None and message is not None
        if unit is not None:
            root = self.work.roots.get(UUID(unit["authorityAgentId"]))
            if root is not None:
                try:
                    root.reconcile(UUID(unit["allocationId"]))
                    root_reconciled = child_view is None or task_settled(child_view)
                except ServiceFault:
                    # Provider stopping and the root's capacity observation are
                    # independent. Keep retrying the latter without erasing the former.
                    pass
        with self.store.pools.control.begin() as connection:
            self.work.fence(connection, generation)
            self.work.policy._lock_authority(connection)
            current = self._load(connection, parent, action)
            record = dict(current["record"])
            before = dict(record)
            record["childState"] = child_state
            record["rootReconciled"] = root_reconciled
            if task_ref is not None:
                record["childTaskRef"] = task_ref
            if child_view is not None:
                record["childExternalEffectState"] = child_view.get(
                    "externalEffectState", "unknown"
                )
            # S1: the parent's observed child, bound to the provider task revision.
            self._remember(
                keys,
                self._captured_save(
                    connection,
                    "child_observed",
                    parent,
                    current,
                    before,
                    record,
                    observed_revision=None if child_view is None else child_view["revision"],
                    observed_sha256=None
                    if child_view is None
                    else provider_view_digest(child_view),
                ),
            )
            self._settle_parent(connection, parent)
        self._settle_after_publication(parent, action, generation, keys)

    def _already_stopped(self, parent: UUID, action: UUID, record: Mapping[str, Any]) -> bool:
        """Report whether the child's latest published delegation record shows it stopped.

        Only a captured child qualifies. A committed but unpublished relay is
        published first; a publication failure falls back to the full pass.
        """
        state = record.get("childState")
        if state not in {"finished", "never_accepted"}:
            return False
        capture = self.store.child
        with self.store.pools.control.begin() as connection:
            if not capture.active(connection):
                return False
            pending = capture.pending(connection, DELEGATION_FAMILY, action)
        if pending:
            try:
                capture.publish_scope(DELEGATION_FAMILY, action)
            except ServiceFault, OSError:
                return False
        with self.store.pools.control.begin() as connection:
            attempt = {"action_id": action, "child_state": state}
            return self.work.cancellation._published_stops(connection, [attempt], str(parent))

    def _settle_parent(
        self, connection: Connection, parent: UUID, *, follow_up: bool = False
    ) -> None:
        """Re-aggregate the parent's children and settle it when they all stopped.

        In the post-publication ``follow_up`` a settling parent is written only
        by its settlement. If that settlement is deferred (custody or an earlier
        change pending), the stored aggregate stays unconfirmed, so ``_poll``
        keeps selecting the child and a later pass retries.
        """
        task = self.work.cancellation.load(connection, parent)
        prior_children = task["record"]["cancellation"]["childrenStopState"]
        self.work.cancellation.children_state(connection, task)
        cancellation = task["record"]["cancellation"]
        settling = cancellation["state"] == "requested" or (
            cancellation["state"] == "unconfirmed"
            and cancellation["childrenStopState"] == "confirmed"
        )
        if cancellation["childrenStopState"] != prior_children and not (follow_up and settling):
            task["record"].update(
                revision=task["record"]["revision"] + 1,
                updatedAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            )
            self.work._save_task(connection, task)
        if settling:
            self.work.cancellation.settle_pending(connection, task)

    def _settle_after_publication(
        self, parent: UUID, action: UUID, generation: Any, keys: list[UUID]
    ) -> None:
        """Publish this pass's relays, then settle the parent in a follow-up transaction.

        A relay saved in the owning transaction is still pending inside it, so
        ``children_state`` there cannot count the child as stopped. Once the
        child's relays (and any settlement the same pass recorded for the
        parent) hold terminal proof, the parent is re-aggregated and settled
        under the same locks in a new transaction, and that settlement is then
        published. If publication fails the relay stays pending, ``_poll`` keeps
        selecting the child and a later pass finishes the job. Capture inactive
        keeps the legacy single pass.
        """
        self._publish_best_effort(keys)
        capture = self.store.child
        with self.store.pools.control.begin() as connection:
            if not capture.active(connection):
                return
        try:
            # Resume an earlier pass's committed relays of the child and parent.
            capture.publish_scope(DELEGATION_FAMILY, action)
            capture.publish_scope(PARENT_FAMILY, parent)
        except ServiceFault, OSError:
            return
        self.work.cancellation.verify_children(parent)
        with self.store.pools.control.begin() as connection:
            self.work.fence(connection, generation)
            self.work.policy._lock_authority(connection)
            self._settle_parent(connection, parent, follow_up=True)
        try:
            capture.publish_scope(PARENT_FAMILY, parent)
        except ServiceFault, OSError:
            # The settlement stays pending; dependents remain denied until
            # ``publish_due`` or the next dependent read publishes it.
            return

    @staticmethod
    def _remember(keys: list[UUID], key: UUID | None) -> None:
        if key is not None:
            keys.append(key)

    def _prior_revision(
        self, connection: Connection, action: UUID
    ) -> tuple[int | None, str | None]:
        """Return the provider revision and view digest of the latest delegation change.

        The relay table is written only by owning transactions under the source
        role, so it is as trustworthy as the source row that forms ``before``.
        Non-mandatory changes additionally authenticate the latest relay in
        ``prepare``; dependents authenticate before fresh use.
        """
        row = connection.execute(
            text("""
                SELECT capsule->'after'->>'providerRevision',
                    capsule->'after'->>'providerSha256'
                FROM control.recovery_child_changes
                WHERE family=:family AND subject=:subject
                    AND capsule->'after'->>'kind'='delegation'
                ORDER BY ordinal DESC LIMIT 1
            """),
            {"family": DELEGATION_FAMILY, "subject": action},
        ).one_or_none()
        if row is None:
            # The marker of a closed attempt keeps both facts (ticket 62).
            row = connection.execute(
                text("""
                    SELECT facts->>'providerRevision',facts->>'providerSha256'
                    FROM control.recovery_relay_tombstones
                    WHERE relay_kind='child_change' AND subject=:marker
                """),
                {"marker": marker_subject(DELEGATION_FAMILY, action)},
            ).one_or_none()
        if row is None or row[0] is None:
            return None, None
        return int(row[0]), row[1]

    def _captured_save(
        self,
        connection: Connection,
        operation: ChildOperation,
        parent: UUID,
        row: Mapping[str, Any],
        before_record: Mapping[str, Any],
        record: dict[str, Any],
        *,
        observed_revision: int | None = None,
        observed_sha256: str | None = None,
    ) -> UUID | None:
        """Bind one attempt record write to custody intent and an immutable relay.

        Prepares before the owning UPDATE, then saves the relay (or a mandatory
        gap) in the same transaction. Returns the key to publish after commit, or
        ``None`` when capture is inactive or the closed state did not change.
        """
        capture = self.store.child
        prepared: PreparedChild | None = None
        after: DelegationState | None = None
        action = row["action_id"]
        if capture.active(connection):
            prior, prior_sha = self._prior_revision(connection, action)
            before = delegation_state(
                parent, row, before_record, provider_revision=prior, provider_sha256=prior_sha
            )
            if (observed_revision is None) != (observed_sha256 is None):
                raise ServiceFault("journal_invalid_request", 400)
            if observed_revision is not None and prior is not None:
                # Mirror AllocationTaskState.require_successor: never accept an
                # older provider revision, a regressing stop at the same one, or
                # a different provider view at an equal revision.
                if observed_revision < prior or (
                    observed_revision == prior
                    and (
                        observed_sha256 != prior_sha
                        or (
                            before.childState == "finished"
                            and record.get("childState") != "finished"
                        )
                    )
                ):
                    raise ServiceFault("task_revision_conflict", 409)
            observed = observed_revision is not None
            after = delegation_state(
                parent,
                row,
                record,
                provider_revision=observed_revision if observed else prior,
                provider_sha256=observed_sha256 if observed else prior_sha,
            )
            if after != before:
                prepared = capture.prepare(
                    connection,
                    operation,
                    action,
                    _change_key(action, operation, before),
                    before,
                    # never_accepted is a mandatory restriction; stop intent always is.
                    mandatory=after.childState == "never_accepted",
                )
        self._save(connection, action, record)
        if prepared is None or after is None:
            return None
        capture.save(connection, prepared, after)
        return prepared.key

    def _publish(self, key: UUID) -> None:
        try:
            self.store.child.publish(key)
        except OSError:
            raise ServiceFault("journal_unavailable") from None

    def _publish_best_effort(self, keys: list[UUID]) -> None:
        """Publish after commit; failures stay pending for ``publish_due`` and dependents."""
        for key in keys:
            try:
                self._publish(key)
            except ServiceFault:
                return

    def _require_published(self, action: UUID, keys: list[UUID]) -> None:
        """Publish this pass's changes and require terminal proof for the attempt row."""
        capture = self.store.child
        for key in keys:
            self._publish(key)
        with self.store.pools.control.begin() as connection:
            if not capture.active(connection):
                return
            pending = capture.pending(connection, DELEGATION_FAMILY, action)
        if pending:
            try:
                capture.publish_scope(DELEGATION_FAMILY, action)
            except OSError:
                raise ServiceFault("journal_unavailable") from None
        with self.store.pools.control.begin() as connection:
            capture.require(connection, DELEGATION_FAMILY, action)

    def _message(self, recipient: UUID, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        result = {
            "protocolVersion": "1",
            "kind": kind,
            "messageId": str(uuid4()),
            "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "networkId": self.store.settings.network_id,
            "senderAgentId": self.store.settings.instance_id,
            "recipientAgentId": str(recipient),
            "payload": payload,
        }
        validate_record("ProtocolMessage", result)
        return result

    @staticmethod
    def _save(connection: Connection, action: UUID, record: dict[str, Any]) -> None:
        if len(rfc8785.dumps(record)) > 12000:
            raise ServiceFault("payload_too_large", 413)
        connection.execute(
            text(
                "UPDATE control.work_attempts SET record=CAST(:record AS jsonb) "
                "WHERE action_id=:action"
            ),
            {"action": action, "record": rfc8785.dumps(record).decode()},
        )

    def _load(self, connection: Connection, parent: UUID, action: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text(
                    "SELECT a.*,p.message,s.artifact_id AS source_id FROM control.work_attempts a "
                    "LEFT JOIN payload.work_attempts p USING(action_id) "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE a.action_id=:action "
                    "AND s.record->'parentTaskRef'->>'taskId'=:parent"
                ),
                {"action": action, "parent": str(parent)},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            raise ServiceFault("not_found", 404)
        result = dict(row)
        if not record_available(
            self.store, connection, "work_attempt", str(row["action_id"])
        ) or not history_available(
            connection,
            row["created_at"],
            pinned=row["history_delete_by"],
            local_seconds=self.store.settings.history_retention_seconds,
            origin=row["source_id"],
        ):
            result["message"] = None
        return result
