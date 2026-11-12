"""Keep one resumable archive's safe identity, without content or credentials."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mycelial.services.settings import ServiceFault


class BackupIntent(BaseModel):
    """Bind all retries to the same archive, recipient and immutable copy set."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: int = Field(default=1, ge=1, le=1)
    backupId: str
    networkId: str
    principalId: str
    issuer: str = Field(min_length=1, max_length=2048)
    subject: str = Field(min_length=1, max_length=512)
    clientId: str = Field(min_length=1, max_length=512)
    metadataSha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    createdAt: str = Field(max_length=40)
    expiresAt: str = Field(max_length=40)

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject ambiguous identities, unbounded metadata and invalid UTC lifetimes."""
        for value in (self.backupId, self.networkId, self.principalId):
            identifier = UUID(value)
            if str(identifier) != value or identifier.version != 4:
                raise ValueError("invalid_backup_intent")
        first, until = (
            datetime.fromisoformat(self.createdAt),
            datetime.fromisoformat(self.expiresAt),
        )
        if first.utcoffset() != UTC.utcoffset(None) or until.utcoffset() != UTC.utcoffset(None):
            raise ValueError("invalid_backup_intent")
        if (
            not first < until <= first + timedelta(days=7)
            or len(self.model_dump_json().encode()) > 16384
        ):
            raise ValueError("invalid_backup_intent")
        return self

    def action_id(self, body_id: UUID) -> UUID:
        """Derive a stable UUIDv4-shaped identifier, never an authentication secret.

        Domain separation binds each receiver copy to exactly one archive. Setting
        version/variant bits leaves the same 122-bit collision space as UUIDv4.
        """
        digest = hashlib.sha256(
            b"mycelial-backup-copy-action-v1\x00" + UUID(self.backupId).bytes + body_id.bytes
        ).digest()
        return UUID(bytes=digest[:16], version=4)


class BackupApprovalRequired(ServiceFault):
    """Report bounded pending consent while retaining the exact resumable intent."""

    def __init__(self, intent: BackupIntent, pending: int) -> None:
        """Keep only the safe intent and finite count for durable retry handling."""
        super().__init__("backup_approval_required", 403)
        self.intent = intent
        self.pending = pending
