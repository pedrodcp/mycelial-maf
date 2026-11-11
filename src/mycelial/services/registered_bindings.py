"""Bind private journals to actual registered content and durable source lifetimes.

Only installed service code calls these helpers inside its existing authority
transaction. An identifier alone never grants read, disclosure or task authority.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, text

from mycelial.policy import bounded_model
from mycelial.services.contracts import validate_record
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge


def registered_content(
    store: ControlStore,
    connection: Connection,
    reference: dict[str, Any],
    *,
    expected: Any = None,
    check_value: bool = False,
    sources: tuple[RegisteredContent, ...] = (),
) -> RegisteredContent:
    """Require local registered identity, exact bytes and every required original source."""
    validate_record("ArtifactRef", reference)
    if reference["ownerAgentId"] != store.settings.instance_id or "sha256" not in reference:
        raise ServiceFault("registered_content_required", 403)
    content = OriginStore(store).load(connection, UUID(reference["artifactId"]))
    if (
        not content.control_retention_allowed
        or reference["sha256"] != content.origin_ref["sha256"]
        or hashlib.sha256(content.data).hexdigest() != reference["sha256"]
    ):
        raise ServiceFault("registered_content_required", 403)
    if check_value and rfc8785.dumps(expected) != content.data:
        raise ServiceFault("registered_content_mismatch", 409)
    if any(
        source.retention["classification"] != content.retention["classification"]
        for source in sources
    ):
        raise ServiceFault("classification_conflict", 403)
    lineage = {rfc8785.dumps(origin) for origin in content.retention["originRefs"]}
    if any(
        rfc8785.dumps(origin) not in lineage
        for source in sources
        for origin in source.retention["originRefs"]
    ):
        raise ServiceFault("registered_lineage_missing", 403)
    until = RetentionLedger(store).bound(connection, content.artifact_id)
    if until <= datetime.now(UTC):
        raise ServiceFault("content_expired", 410)
    if sources and until > min(
        RetentionLedger(store).bound(connection, source.artifact_id) for source in sources
    ):
        raise ServiceFault("registered_retention_extended", 403)
    return content


def bind_journal(
    store: ControlStore,
    connection: Connection,
    kind: str,
    key: UUID,
    contents: tuple[RegisteredContent, ...],
) -> None:
    """Bind once; adding registered evidence may tighten but never extend a journal."""
    if not contents or len(contents) > 64:
        raise ServiceFault("registered_content_required", 403)
    identifiers = list(dict.fromkeys(content.artifact_id for content in contents))
    until = min(RetentionLedger(store).bound(connection, identifier) for identifier in identifiers)
    previous = (
        connection.execute(
            text("SELECT * FROM control.retention_bindings WHERE kind=:kind AND record_key=:key"),
            {"kind": kind, "key": str(key)},
        )
        .mappings()
        .one_or_none()
    )
    if previous is not None:
        identifiers = list(dict.fromkeys([*previous["content_ids"], *identifiers]))
        until = min(until, previous["delete_by"])
        if len(identifiers) > 64:
            raise ServiceFault("retention_binding_limit", 429)
    else:
        charge(connection, 3072, 0)
    connection.execute(
        text(
            "INSERT INTO control.retention_bindings VALUES (:kind,:key,:ids,:until) "
            "ON CONFLICT(kind,record_key) DO UPDATE SET content_ids=EXCLUDED.content_ids, "
            "delete_by=least(control.retention_bindings.delete_by,EXCLUDED.delete_by)"
        ),
        {"kind": kind, "key": str(key), "ids": identifiers, "until": until},
    )


def require_journal(
    store: ControlStore, connection: Connection, kind: str, key: UUID
) -> tuple[UUID, ...]:
    """Deny legacy/quarantined/expired payloads without erasing their safety identities."""
    quarantined = connection.execute(
        text("SELECT 1 FROM control.retention_quarantine WHERE kind=:kind AND record_key=:key"),
        {"kind": kind, "key": str(key)},
    ).scalar_one_or_none()
    row = (
        connection.execute(
            text("SELECT * FROM control.retention_bindings WHERE kind=:kind AND record_key=:key"),
            {"kind": kind, "key": str(key)},
        )
        .mappings()
        .one_or_none()
    )
    if quarantined is not None or row is None or not row["content_ids"]:
        raise ServiceFault("content_quarantined", 409)
    if min(
        row["delete_by"],
        *(
            RetentionLedger(store).bound(connection, identifier)
            for identifier in row["content_ids"]
        ),
    ) <= datetime.now(UTC):
        raise ServiceFault("content_expired", 410)
    return tuple(row["content_ids"])


def snapshot_reference(reference: dict[str, Any]) -> dict[str, Any]:
    """Copy installed callback output before a later guard or caller mutation can change it."""
    try:
        result = bounded_model(reference)
        validate_record("ArtifactRef", result)
        return result
    except ServiceFault, TypeError, ValueError:
        raise ServiceFault("registered_content_required", 403) from None
