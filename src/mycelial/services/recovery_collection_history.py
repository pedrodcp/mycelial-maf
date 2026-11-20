"""Publish immutable collection outcomes after expiry without granting fresh content use.

The owning outbox already commits with its content transaction. Retention cleanup
can remove that content while its acknowledgement remains unpublished. Only the
original plan, transaction, and actual file completion can supply this retry.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.database import require_schema
from mycelial.services.recovery_collection import _relay as original_relay
from mycelial.services.recovery_derived_collection import _relay as derived_relay
from mycelial.services.recovery_file_collection import _file_profile
from mycelial.services.recovery_file_collection import _relay as file_relay
from mycelial.services.recovery_file_staging import publish_staging
from mycelial.services.recovery_journal import (
    AppendReceipt,
    FileCollectionCompletionCapsule,
    JournalClient,
    OriginalCollectionPlan,
    collection_transaction_id,
    derived_collection_transaction_id,
    file_collection_transaction_id,
    task_derivation_transaction_id,
    validate_file_completion,
    verify_append_receipt,
)
from mycelial.services.recovery_received_collection import _relay as received_relay
from mycelial.services.recovery_received_collection import publish_received
from mycelial.services.recovery_task_derivation import _relay as task_relay
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore

Family = Literal["original", "derived", "task", "file"]
TRANSACTIONS = {
    "original": collection_transaction_id,
    "derived": derived_collection_transaction_id,
    "task": task_derivation_transaction_id,
    "file": file_collection_transaction_id,
}
MARKERS = {
    "original": text(
        "UPDATE control.recovery_collection_outbox SET "
        "terminal_receipt=CAST(:receipt AS jsonb) WHERE content_id=:id "
        "AND terminal_receipt IS NULL"
    ),
    "derived": text(
        "UPDATE control.recovery_derived_collection_outbox SET "
        "terminal_receipt=CAST(:receipt AS jsonb) WHERE content_id=:id "
        "AND terminal_receipt IS NULL"
    ),
    "task": text(
        "UPDATE control.recovery_task_derivation_outbox SET "
        "terminal_receipt=CAST(:receipt AS jsonb) WHERE content_id=:id "
        "AND terminal_receipt IS NULL"
    ),
    "file": text(
        "UPDATE control.recovery_file_collection_outbox SET "
        "terminal_receipt=CAST(:receipt AS jsonb) WHERE content_id=:id "
        "AND terminal_receipt IS NULL"
    ),
}


@dataclass(frozen=True)
class _History:
    """Retain only facts already committed by the owning content transaction."""

    family: Family
    plan: OriginalCollectionPlan
    intent: AppendReceipt
    terminal: AppendReceipt | None
    completion: FileCollectionCompletionCapsule | None = None


def _read(connection: Connection, content: UUID) -> _History | None:
    """Use fixed family readers rather than a caller-selected SQL relation."""
    original = original_relay(connection, content)
    if original is not None:
        return _History("original", original.plan, original.intent, original.terminal)
    derived = derived_relay(connection, content)
    if derived is not None:
        return _History("derived", derived.plan, derived.intent, derived.terminal)
    task = task_relay(connection, content)
    if task is not None:
        return _History("task", task.plan, task.intent, task.terminal)
    file = file_relay(connection, content)
    if file is not None:
        if file.completion is not None:
            try:
                validate_file_completion(
                    file.inputs, file.plan, file.completion, file.intent.recordHash
                )
            except ValueError:
                raise ServiceFault("journal_capture_pending") from None
        return _History("file", file.plan, file.intent, file.terminal, file.completion)
    return None


def _verify(store: ControlStore, connection: Connection, content: UUID, history: _History) -> None:
    """Authenticate first intent identity and any already retained terminal receipt."""
    profile = _file_profile(store, connection).value
    verify_append_receipt(profile, history.intent)
    if (
        history.plan.contentId != str(content)
        or history.intent.phase != "intent"
        or history.intent.transactionId
        != TRANSACTIONS[history.family](profile.authorityRef, str(content))
        or (
            history.family != "file"
            and history.intent.bindingSha256 != history.plan.obligation().transition_binding()
        )
        or history.family == "file"
        and (
            history.completion is None
            or history.completion.intentHash != history.intent.recordHash
            or history.completion.planBindingSha256 != history.intent.bindingSha256
        )
    ):
        raise ServiceFault("journal_capture_pending")
    terminal = history.terminal
    if terminal is not None:
        verify_append_receipt(profile, terminal)
        if (
            terminal.phase != "commit"
            or terminal.transactionId != history.intent.transactionId
            or terminal.bindingSha256 != history.intent.bindingSha256
            or terminal.authorityRef != history.intent.authorityRef
            or terminal.streamId != history.intent.streamId
            or terminal.epoch != history.intent.epoch
            or terminal.sequence <= history.intent.sequence
        ):
            raise ServiceFault("journal_capture_pending")


def publish_collection_history(store: ControlStore, client: JournalClient, content: UUID) -> None:
    """Retry one historical owning outcome before its actual removal observation.

    No owner callback, payload lookup, current lifetime check, or business
    mutation runs here. The caller bounds its batch to at most 64 contents.
    """
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        received = received_relay(connection, content)
    if received is not None:
        publish_staging(store, content=content)
        publish_received(store, content=content)
        return
    with store.pools.ordinary.begin() as connection:
        history = _read(connection, content)
        if history is None:
            return  # Legacy observations gain no retrospective collection intent.
        _verify(store, connection, content, history)
        profile = _file_profile(store, connection)
    if history.family == "file":
        publish_staging(store, content=content)
    if history.terminal is not None:
        return
    if history.family == "file":
        if history.completion is None:
            raise ServiceFault("journal_capture_pending")
        terminal = client.commit_file_collection(history.intent, history.completion)
    else:
        terminal = client.commit_intent(
            history.intent, history.plan.obligation(history.intent.recordHash)
        )
    verify_append_receipt(profile.value, terminal)
    with store.pools.ordinary.begin() as connection:
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        if _file_profile(store, connection).sha256 != profile.sha256:
            raise ServiceFault("journal_identity_mismatch", 403)
        current = _read(connection, content)
        if current is None or (
            current.family != history.family
            or current.plan != history.plan
            or current.intent != history.intent
            or current.completion != history.completion
            or current.terminal not in (None, terminal)
        ):
            raise ServiceFault("journal_capture_pending")
        connection.execute(
            MARKERS[history.family], {"id": content, "receipt": terminal.model_dump_json()}
        )
        saved = _read(connection, content)
        if saved is None or saved.terminal != terminal:
            raise ServiceFault("journal_capture_pending")
        _verify(store, connection, content, saved)
