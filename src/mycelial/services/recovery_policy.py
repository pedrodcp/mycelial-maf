"""Keep owner policy revisions atomic with independent revocation evidence."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Never
from uuid import UUID

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandTarget, command_digest
from mycelial.services.recovery_authority import AuthorityCapture, PreparedAuthorityChange
from mycelial.services.recovery_journal import (
    PolicyActivationChangedCapsule,
    PolicyActivationPlan,
    PolicyActivationState,
    PolicySlot,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore


def activation_slot(connection: Connection, slot: str) -> RowMapping | None:
    """Read the exact source revision and capture marker under the owning lock."""
    return (
        connection.execute(
            text(
                "SELECT s.revision,s.recovery_sequence,s.recovery_gap,a.record "
                "FROM control.activation_slots s JOIN "
                "control.definition_activations a USING(activation_id) WHERE s.slot=:slot "
                "FOR UPDATE OF s"
            ),
            {"slot": slot},
        )
        .mappings()
        .one_or_none()
    )


def _state(record: dict[str, Any], revision: int | None = None) -> PolicyActivationState:
    try:
        return PolicyActivationState(
            activationId=record["activationId"],
            revision=record["revision"] if revision is None else revision,
            definitionSha256=record["definitionRef"]["sha256"],
            state=record["state"],
        )
    except KeyError, TypeError, ValidationError:
        raise ServiceFault("journal_capture_pending") from None


def require_policy_publication(
    store: ControlStore, connection: Connection, topic: PolicySlot, slot: RowMapping | None
) -> None:
    """Fence a current revision without reading or returning a private definition."""
    if slot is None:
        return  # No limits override means the original reference limits apply.
    if slot["recovery_gap"]:
        raise ServiceFault("journal_capture_pending")
    relay = AuthorityCapture(store).require_current(
        connection, topic, UUID(store.settings.instance_id), slot["recovery_sequence"]
    )
    if relay is None:
        return
    after, state = relay.capsule.after, _state(slot["record"])
    if (
        isinstance(relay.capsule, PolicyActivationChangedCapsule)
        and state.state == "revoked"
        and slot["revision"] == state.revision + 1
        and after == state.model_copy(update={"state": "active"})
    ):
        # A mandatory revocation had no record, and a planned stop closed its gap. The
        # fenced baseline of the new epoch holds this revoked slot.
        return
    if (
        not isinstance(relay.capsule, PolicyActivationChangedCapsule)
        or after != state
        or after.revision != slot["revision"]
        or relay.capsule.recordedAt != slot["record"].get("changedAt")
    ):
        raise ServiceFault("journal_capture_pending")


class PolicyActivationCapture:
    """Plan and publish one exact owner command without holding SQL over custody I/O."""

    def __init__(
        self,
        store: ControlStore,
        identity: AuthenticatedIdentity,
        target: CommandTarget,
        topic: PolicySlot,
        command: dict[str, Any],
    ) -> None:
        """Bind the retained recovery plan to one installed owner command."""
        self.store, self.identity, self.target = store, identity, target
        self.topic, self.command = topic, command
        self.capture = AuthorityCapture(store)
        self.command_id = UUID(command["commandId"])
        self.expected_revision = int(command["expectedRevision"])
        self.body_sha256 = command_digest(target, command)
        self.revoke = command["command"] == "revoke"
        self.change_id = self._identifier("policy-authority-change")
        self.activation_id = self._identifier("policy-authority-activation")

    def _identifier(self, domain: str) -> UUID:
        material = [
            domain,
            str(self.target.instance_id),
            str(self.identity.principal_id),
            str(self.command_id),
        ]
        return UUID(bytes=hashlib.sha256(rfc8785.dumps(material)).digest()[:16], version=4)

    def _authorize(self, connection: Connection) -> None:
        if self.identity.receiver_id != self.target.instance_id:
            raise ServiceFault("not_found", 404)
        self.capture.lock(connection)
        self.store.check_clock(connection)
        self.store.authorize(
            connection, self.identity.principal_id, self.target.scope, self.target.instance_id
        )
        self.store.assert_identity_current(connection, self.identity)

    def _command_sha(self, connection: Connection) -> str | None:
        result: str | None = connection.execute(
            text(
                "SELECT body_sha256 FROM control.commands WHERE principal_id=:actor "
                "AND command_id=:command"
            ),
            {"actor": self.identity.principal_id, "command": self.command_id},
        ).scalar_one_or_none()
        if result is not None and result != self.body_sha256:
            raise ServiceFault("conflict", 409)
        return result

    def _check_gap_retry(self, connection: Connection) -> None:
        retained = connection.execute(
            text(
                "SELECT recovery_gap_body_sha256 FROM control.activation_slots "
                "WHERE slot IN ('policy','limits') AND recovery_gap_change_id=:change"
            ),
            {"change": self.change_id},
        ).scalar_one_or_none()
        if retained is not None:
            if retained != self.body_sha256:
                raise ServiceFault("conflict", 409)
            raise ServiceFault("journal_capture_pending")

    def prepare(
        self,
        validate: Callable[[Connection, dict[str, Any] | None], object],
    ) -> tuple[PreparedAuthorityChange | None, bool]:
        """Reserve independent proof or identify an exact committed replay."""
        with self.store.pools.control.begin() as connection:
            if not self.capture.enabled(connection):
                return None, False
            self._authorize(connection)
            self._check_gap_retry(connection)
            slot = activation_slot(connection, self.topic)
            command_sha = self._command_sha(connection)
            saved = self.capture.find(connection, self.change_id)
            if saved is not None:
                if (
                    not isinstance(saved.capsule, PolicyActivationChangedCapsule)
                    or saved.capsule.bodySha256 != self.body_sha256
                ):
                    raise ServiceFault("conflict", 409)
            elif command_sha is not None:
                return None, False  # The command predates this producer enrollment.
            else:
                revision = slot["revision"] if slot is not None else 0
                if revision != self.expected_revision:
                    raise ServiceFault("conflict", 409)
                if not self.revoke:
                    require_policy_publication(self.store, connection, self.topic, slot)
                before = dict(slot["record"]) if slot is not None else None
                validate(connection, before)
                self.capture.enroll(connection)
                plan = PolicyActivationPlan(
                    kind="policy_activation_changed",
                    changeId=str(self.change_id),
                    agentId=str(self.target.instance_id),
                    sequence=(slot["recovery_sequence"] if slot is not None else 0) + 1,
                    slot=self.topic,
                    actorPrincipalId=str(self.identity.principal_id),
                    commandId=str(self.command_id),
                    bodySha256=self.body_sha256,
                    # After a revocation without a record only the slot has its revision.
                    before=_state(before, revision) if before is not None else None,
                    after=PolicyActivationState(
                        activationId=str(self.activation_id),
                        revision=revision + 1,
                        definitionSha256=self.command["definitionRef"]["sha256"],
                        state="revoked" if self.revoke else "active",
                    ),
                )
        if saved is None:
            return self.capture.reserve(plan), True
        if command_sha is None:
            # The safety mutation committed, but private result admission failed.
            self.publish()
            raise ServiceFault("journal_capture_pending")
        return None, True

    def sequence(
        self,
        connection: Connection,
        slot: RowMapping | None,
        prepared: PreparedAuthorityChange | None,
    ) -> int:
        """Recheck the locked source state after the independent reservation."""
        if not self.revoke:
            require_policy_publication(self.store, connection, self.topic, slot)
        previous = slot["recovery_sequence"] if slot is not None else 0
        if prepared is None:
            if self.capture.enabled(connection):
                raise ServiceFault("journal_capture_pending")
            return int(previous)
        plan = prepared.plan
        if (
            not isinstance(plan, PolicyActivationPlan)
            or plan.sequence != previous + 1
            or plan.before
            != (_state(slot["record"], slot["revision"]) if slot is not None else None)
        ):
            raise ServiceFault("conflict", 409)
        return plan.sequence

    def save(
        self, connection: Connection, prepared: PreparedAuthorityChange, record: dict[str, Any]
    ) -> None:
        """Store only the actual safe activation after-state and its original proof."""
        plan = prepared.plan
        if not isinstance(plan, PolicyActivationPlan) or plan.after != _state(record):
            raise ServiceFault("conflict", 409)
        capsule = PolicyActivationChangedCapsule.model_validate(
            {
                **plan.model_dump(),
                "intentHash": prepared.intent.recordHash,
                "recordedAt": record["changedAt"],
            }
        )
        self.capture.save(connection, prepared, capsule)

    def publish(self) -> None:
        """Require a verified terminal before the owner's command can return success."""
        self.capture.publish(self.change_id)

    def revoke_without_proof(self, failure: ServiceFault) -> Never:
        """Revoke an existing slot at capacity without new records or acknowledgement."""
        with self.store.pools.control.begin() as connection:
            if not self.capture.enabled(connection):
                raise failure
            self._authorize(connection)
            self._check_gap_retry(connection)
            slot = activation_slot(connection, self.topic)
            if slot is None or slot["revision"] != self.expected_revision:
                raise failure  # The original SQL may have committed. Do not apply it again.
            if self._command_sha(connection) is not None:
                raise failure
            record = dict(slot["record"])
            if (
                record["state"] != "active"
                or record["definitionRef"] != self.command["definitionRef"]
            ):
                raise ServiceFault("conflict", 409)
            record.update(
                state="revoked", changedAt=datetime.now(UTC).isoformat().replace("+00:00", "Z")
            )
            connection.execute(
                text(
                    "UPDATE control.definition_activations SET record=CAST(:record AS jsonb) "
                    "WHERE activation_id=:id"
                ),
                {"record": rfc8785.dumps(record).decode(), "id": UUID(record["activationId"])},
            )
            connection.execute(
                text(
                    "UPDATE control.activation_slots SET revision=revision+1,recovery_gap=true,"
                    "recovery_gap_change_id=:change,recovery_gap_body_sha256=:digest "
                    "WHERE slot=:slot"
                ),
                {"change": self.change_id, "digest": self.body_sha256, "slot": self.topic},
            )
        raise ServiceFault("journal_capture_pending") from None
