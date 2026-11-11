"""Apply local content lifetimes without extending an original owner's absolute bound."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Literal

from mycelial.services.settings import ServiceFault, ServiceSettings

ContentClass = Literal["input", "result", "knowledge"]


def content_expiry(
    settings: ServiceSettings, content_class: str, collected_at: datetime, delete_by: datetime
) -> datetime:
    """Clamp to first collection and current local policy; retries never restart clocks."""
    periods = {
        "input": settings.input_retention_seconds,
        "result": settings.result_retention_seconds,
        "knowledge": settings.knowledge_retention_seconds,
    }
    if content_class not in periods or collected_at.tzinfo is None or delete_by.tzinfo is None:
        raise ServiceFault("invalid_retention", 400)
    try:
        return min(delete_by, collected_at + timedelta(seconds=periods[content_class]))
    except OverflowError:
        raise ServiceFault("invalid_retention", 400) from None
