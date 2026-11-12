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
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.database import require_schema
from mycelial.services.history_retention import pin_history, require_history
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge, charge_publisher
from mycelial.services.wire import decode_body


@dataclass(frozen=True)
class CommandTarget:
    """Bind server-selected operation/path identity independently of body assertions."""

    method: str
    path: str
    scope: str
    instance_id: UUID
    path_bindings: dict[str, UUID]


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
    ) -> dict[str, Any]:
        """Commit one local mutation/result, or roll back stale/conflicting/over-quota work.

        Callers must authenticate a fresh transport proof before every invocation.
        Callbacks must use only this transaction: no remote I/O, worker launch or
        independent commits. Domain event/outbox dispatch belongs to later tickets.
        """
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
        canonical = rfc8785.dumps(
            {"method": target.method, "path": target.path, "scope": target.scope, "body": body}
        )
        digest = hashlib.sha256(canonical).hexdigest()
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
                existing = (
                    connection.execute(
                        text(
                            "SELECT c.body_sha256,c.recorded_at,c.history_delete_by,"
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
                    require_history(
                        connection,
                        existing["recorded_at"],
                        pinned=existing["history_delete_by"],
                        local_seconds=self.store.settings.history_retention_seconds,
                    )
                    if existing["body"] is None:
                        raise ServiceFault("content_expired", 410)
                    return dict(existing["body"])
                if lock_revision(connection) != expected:
                    raise ServiceFault("conflict", 409)
                result = mutate(connection)
                encoded = rfc8785.dumps(result)
                if len(encoded) > 65536:
                    raise ServiceFault("payload_too_large", 413)
                result_id = uuid4()
                recorded_at = datetime.now(UTC)
                history_delete_by = pin_history(
                    connection, recorded_at, self.store.settings.history_retention_seconds
                )
                metadata = {
                    "principalId": str(identity.principal_id),
                    "commandId": str(command_id),
                    "bodySha256": digest,
                    "resultId": str(result_id),
                    "recordedAt": recorded_at.isoformat(),
                }
                control_bytes = len(rfc8785.dumps(metadata))
                if self.store.settings.kind == "network" and registered.identity.kind == "agent":
                    charge_publisher(connection, identity.principal_id, control_bytes, len(encoded))
                # Safety content remains in payload storage and uses only the
                # owner-approved four-MiB reserve within the same total ceiling.
                charge(connection, control_bytes, len(encoded), safety=self._safety)
                statement = (
                    "INSERT INTO payload.safety_command_results VALUES (:id,CAST(:body AS jsonb))"
                    if self._safety
                    else "INSERT INTO payload.command_results VALUES (:id,CAST(:body AS jsonb))"
                )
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
                        "digest": digest,
                        "result": result_id,
                        "recorded": recorded_at,
                        "history_delete_by": history_delete_by,
                    },
                )
            return result
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
