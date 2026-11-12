"""Register finite synthetic evidence before entering locked runtime callbacks."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import rfc8785

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.origins import OriginStore
from mycelial.services.retention_policy import ContentClass


class RegisteredValues:
    """Give test adapters stable actual references without bypassing source authority.

    Construct/register only during fixture setup, outside the callback's open
    authority transaction. A callback may look up a known reference; it cannot
    invent provenance or refresh collection timestamps for a changed observation.
    """

    def __init__(
        self,
        origins: OriginStore,
        identity: AuthenticatedIdentity,
        values: Iterable[Any],
        *,
        content_class: ContentClass = "knowledge",
        classification: str = "internal",
    ) -> None:
        self.origins, self.identity = origins, identity
        self.content_class, self.classification = content_class, classification
        self.references: dict[bytes, dict[str, Any]] = {}
        for value in values:
            self.register(value)

    def register(self, value: Any) -> dict[str, Any]:
        """Ingest one real owner-authorised value; repeated setup retains its first ID."""
        encoded = rfc8785.dumps(value)
        if encoded not in self.references:
            content = self.origins.register_original(
                self.identity,
                uuid4(),
                encoded,
                classification=self.classification,
                delete_by=datetime.now(UTC) + timedelta(hours=1),
                content_class=self.content_class,
                allow_minimal_control=True,
            )
            self.references[encoded] = dict(
                ownerAgentId=self.origins.store.settings.instance_id,
                artifactId=str(content.artifact_id),
                sha256=content.origin_ref["sha256"],
            )
        return self.reference(value)

    def reference(self, value: Any) -> dict[str, Any]:
        """Resolve only previously registered bytes without opening another transaction."""
        return dict(self.references[rfc8785.dumps(value)])
