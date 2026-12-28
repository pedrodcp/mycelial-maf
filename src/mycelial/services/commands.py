"""Serialize authenticated management commands with durable content/revision bindings.

This foundation does not expose new business routes. Owning feature handlers must
supply trusted, transaction-local record locking and mutation functions; neither
callbacks nor operations are loaded from request/configuration content.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import require_schema
from mycelial.services.history_retention import pin_history, require_history
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_publisher
from mycelial.services.wire import decode_body

if TYPE_CHECKING:
    from mycelial.services.recovery_records import RecordAdmission


@dataclass(frozen=True)
class CommandTarget:
    """Bind server-selected operation/path identity independently of body assertions."""

    method: str
    path: str
    scope: str
    instance_id: UUID
    path_bindings: dict[str, UUID]


def command_digest(target: CommandTarget, body: dict[str, Any]) -> str:
    """Bind a command to the same operation identity in every owning ledger."""
    canonical = rfc8785.dumps(
        {"method": target.method, "path": target.path, "scope": target.scope, "body": body}
    )
    return hashlib.sha256(canonical).hexdigest()


@dataclass(frozen=True)
class _CommandOutcome:
    """Separate an actual local control commit from permission to return private history."""

    value: dict[str, Any]
    capture_gap: bool = False


class CommandLedger:
    """Deduplicate committed results without repeating mutations or external effects."""

    def __init__(self, store: ControlStore, *, control: bool = True, safety: bool = False) -> None:
        """Select a trusted local command lane, never from a caller body.

        Safety is only for existing update/stop/accounting transactions, not new
        business creation. It preserves control storage and skips ordinary disk
        admission while still requiring durable writes and the payload ceiling.
        """
        if safety and not control:
            raise ValueError("safety_requires_control_pool")
        self.store = store
        self._safety = safety
        self._engine = store.pools.control if control else store.pools.ordinary

    def execute(
        self,
        identity: AuthenticatedIdentity,
        target: CommandTarget,
        content: bytes,
        *,
        lock_revision: Callable[[Connection], int],
        mutate: Callable[[Connection], dict[str, Any]],
        creation: bool = False,
        retention_records: tuple[RecordAdmission, ...] = (),
        after_commit: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        """Commit one local mutation/result, or roll back stale/conflicting/over-quota work.

        Callers must authenticate a fresh transport proof before every invocation.
        Mutation callbacks use only the owning transaction. The optional publication
        callback runs after SQL commit and before the caller can receive the result.
        """
        from mycelial.services.recovery_first_bound import record_id
        from mycelial.services.recovery_records import (
            RecordAdmission,
            capture_unavailable,
            prepare_records,
            publish_records,
            require_record,
        )

        if self._safety and creation:
            raise ServiceFault("invalid_request", 400)
        body = decode_body(content)
        try:
            if not isinstance(body["commandId"], str):
                raise ValueError
            command_id = UUID(body["commandId"])
            expected = 0 if creation else body["expectedRevision"]
            if type(expected) is not int or expected < 0:
                raise ValueError
        except KeyError, TypeError, ValueError:
            raise ServiceFault("invalid_request", 400) from None
        if identity.receiver_id != target.instance_id:
            raise ServiceFault("not_found", 404)
        bindings = dict(target.path_bindings)
        bindings["networkId"] = UUID(self.store.settings.network_id)
        bindings["agentId" if self.store.settings.kind == "agent" else "networkId"] = (
            target.instance_id
        )
        if self.store.settings.owner_id:
            bindings["ownerId"] = UUID(self.store.settings.owner_id)
        for field, value in bindings.items():
            if field in body and body[field] != str(value):
                raise ServiceFault("invalid_request", 400)
        digest = command_digest(target, body)
        result_kind: Literal["safety_result", "command_result"] = (
            "safety_result" if self._safety else "command_result"
        )
        result_id = record_id(
            result_kind,
            self.store.settings.instance_id,
            [str(identity.principal_id), str(command_id)],
        )
        try:
            with self._engine.begin() as connection:
                registered = self.store.authorize(
                    connection, identity.principal_id, target.scope, target.instance_id
                )
                self.store.assert_identity_current(connection, identity)
                previous = connection.execute(
                    text(
                        "SELECT result_id,body_sha256 FROM control.commands "
                        "WHERE principal_id=:principal AND command_id=:command"
                    ),
                    {"principal": identity.principal_id, "command": command_id},
                ).one_or_none()
                if previous is None and not self._safety:
                    self.store.require_quota_publication(connection)
            publisher = (
                identity.principal_id
                if self.store.settings.kind == "network" and registered.identity.kind == "agent"
                else None
            )
            if previous is not None:
                result_id, previous_digest = previous
                if previous_digest != digest:
                    raise ServiceFault("conflict", 409)
                if publisher is not None:
                    self.store.accounting.publish_scope("publication_usage", publisher)
                self.store.accounting.publish_scope("storage_usage", target.instance_id)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        records = (RecordAdmission(result_kind, str(result_id), digest, 65536), *retention_records)

        def authorize(connection: Connection) -> None:
            self.store.authorize(
                connection, identity.principal_id, target.scope, target.instance_id
            )
            self.store.assert_identity_current(connection, identity)
            previous = connection.execute(
                text(
                    "SELECT body_sha256 FROM control.commands WHERE principal_id=:principal "
                    "AND command_id=:command"
                ),
                {"principal": identity.principal_id, "command": command_id},
            ).scalar_one_or_none()
            if previous is not None:
                if previous != digest:
                    raise ServiceFault("conflict", 409)
            elif lock_revision(connection) != expected:
                raise ServiceFault("conflict", 409)

        capture_failure: ServiceFault | None = None
        try:
            prepare_records(self.store, records, authorize, publisher=publisher)
        except ServiceFault as error:
            # A trusted safety lane must still commit an authenticated denial.
            # It cannot publish a new private acknowledgement without prior intent.
            if not self._safety or not capture_unavailable(error):
                raise
            capture_failure = error
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        try:
            outcome = self._execute_local(
                identity,
                target,
                content,
                lock_revision=lock_revision,
                mutate=mutate,
                creation=creation,
                command_id=command_id,
                expected=expected,
                request_digest=digest,
                result_id=result_id,
                capture_failure=capture_failure,
            )
            if outcome.capture_gap:
                raise ServiceFault("journal_capture_pending") from None
            if after_commit is not None:
                after_commit()
            publish_records(self.store, records)
            # Publication adds no authority; read under the current principal and first bound.
            with self._engine.begin() as connection:
                authorize(connection)
                self.store.require_quota_publication(connection, publisher)
                require_record(self.store, connection, result_kind, str(result_id))
            return outcome.value
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _execute_local(
        self,
        identity: AuthenticatedIdentity,
        target: CommandTarget,
        content: bytes,
        *,
        lock_revision: Callable[[Connection], int],
        mutate: Callable[[Connection], dict[str, Any]],
        creation: bool,
        command_id: UUID,
        expected: int,
        request_digest: str,
        result_id: UUID,
        capture_failure: ServiceFault | None,
    ) -> _CommandOutcome:
        """Commit owning SQL without custody calls or callback replay."""
        from mycelial.services.recovery_records import mark_record_gap, verify_record_transaction

        digest = request_digest
        try:
            with self._engine.begin() as connection:
                require_schema(connection, runtime=True)
                # Authority changes and mutations use the same lock. A principal
                # disabled while this command waits must be checked after the wait.
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                registered = self.store.authorize(
                    connection, identity.principal_id, target.scope, target.instance_id
                )
                self.store.assert_identity_current(connection, identity)
                if not self._safety:
                    publisher = (
                        identity.principal_id
                        if self.store.settings.kind == "network"
                        and registered.identity.kind == "agent"
                        else None
                    )
                    self.store.require_quota_publication(connection, publisher)
                existing = (
                    connection.execute(
                        text(
                            "SELECT c.result_id,c.body_sha256,c.recorded_at,c.history_delete_by,"
                            "coalesce(r.body,s.body) AS body "
                            "FROM control.commands c "
                            "LEFT JOIN payload.command_results r USING(result_id) "
                            "LEFT JOIN payload.safety_command_results s USING(result_id) WHERE "
                            "c.principal_id=:principal AND c.command_id=:command"
                        ),
                        {"principal": identity.principal_id, "command": command_id},
                    )
                    .mappings()
                    .one_or_none()
                )
                if existing is not None:
                    if existing["body_sha256"] != digest:
                        raise ServiceFault("conflict", 409)
                    # Exact retries publish after this transaction closes.
                    require_history(
                        connection,
                        existing["recorded_at"],
                        pinned=existing["history_delete_by"],
                        local_seconds=self.store.settings.history_retention_seconds,
                    )
                    if existing["body"] is None:
                        raise ServiceFault("content_expired", 410)
                    return _CommandOutcome(dict(existing["body"]))
                if lock_revision(connection) != expected:
                    raise ServiceFault("conflict", 409)
                bind_quota_owner(connection, result_id, digest)
                if capture_failure is not None:
                    mark_record_gap(connection)
                    connection.info["retention_safety_gap"] = True
                try:
                    result = mutate(connection)
                    callback_gap = bool(connection.info.get("retention_safety_gap"))
                finally:
                    connection.info.pop("retention_safety_gap", None)
                if capture_failure is not None or callback_gap:
                    mark_record_gap(connection)
                    return _CommandOutcome(result, True)
                if self._safety:
                    try:
                        with connection.begin_nested():
                            self._record_result(
                                connection,
                                identity,
                                command_id,
                                digest,
                                result_id,
                                result,
                                publisher_agent=registered.identity.kind == "agent",
                            )
                            verify_record_transaction(connection)
                    except ServiceFault, SQLAlchemyError:
                        mark_record_gap(connection)
                        return _CommandOutcome(result, True)
                else:
                    self._record_result(
                        connection,
                        identity,
                        command_id,
                        digest,
                        result_id,
                        result,
                        publisher_agent=registered.identity.kind == "agent",
                    )

            return _CommandOutcome(result)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _record_result(
        self,
        connection: Connection,
        identity: AuthenticatedIdentity,
        command_id: UUID,
        request_digest: str,
        result_id: UUID,
        result: dict[str, Any],
        *,
        publisher_agent: bool,
    ) -> None:
        """Write only acknowledgement history after the owning callback finishes once."""
        from mycelial.services.recovery_records import complete_record

        result_kind: Literal["safety_result", "command_result"] = (
            "safety_result" if self._safety else "command_result"
        )
        encoded = rfc8785.dumps(result)
        if len(encoded) > 65536:
            raise ServiceFault("payload_too_large", 413)
        recorded_at = datetime.now(UTC)
        history_delete_by = pin_history(
            connection, recorded_at, self.store.settings.history_retention_seconds
        )
        metadata = {
            "principalId": str(identity.principal_id),
            "commandId": str(command_id),
            "bodySha256": request_digest,
            "resultId": str(result_id),
            "recordedAt": recorded_at.isoformat(),
        }
        control_bytes = len(rfc8785.dumps(metadata))
        if self.store.settings.kind == "network" and publisher_agent:
            charge_publisher(
                connection, identity.principal_id, control_bytes, len(encoded), safety=self._safety
            )
        # Safety content remains in payload storage and uses only the
        # owner-approved four-MiB reserve within the same total ceiling.
        charge(connection, control_bytes, len(encoded), safety=self._safety)
        statement = (
            "INSERT INTO payload.safety_command_results VALUES (:id,CAST(:body AS jsonb))"
            if self._safety
            else "INSERT INTO payload.command_results VALUES (:id,CAST(:body AS jsonb))"
        )
        bound = complete_record(
            self.store,
            connection,
            result_kind,
            str(result_id),
            encoded,
            metadata,
            until=history_delete_by,
        )
        if bound is not None:
            history_delete_by = min(history_delete_by, bound)
        connection.execute(
            text(statement),
            {"id": result_id, "body": encoded.decode()},
        )
        connection.execute(
            text(
                "INSERT INTO "
                "control.commands(principal_id,command_id,body_sha256,"
                "result_id,recorded_at,history_delete_by) "
                "VALUES (:principal,:command,:digest,:result,:recorded,:history_delete_by)"
            ),
            {
                "principal": identity.principal_id,
                "command": command_id,
                "digest": request_digest,
                "result": result_id,
                "recorded": recorded_at,
                "history_delete_by": history_delete_by,
            },
        )
