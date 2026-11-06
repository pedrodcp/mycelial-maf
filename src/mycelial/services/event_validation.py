"""Validate registered event payloads in fixed, credential-free helper processes."""

from __future__ import annotations

import subprocess
import sys
import threading
from typing import Any

import rfc8785

from mycelial.services.settings import ServiceFault

_SLOT = threading.BoundedSemaphore(1)


def validate_event_payload(schema: dict[str, Any] | bool, payload: Any) -> None:
    """Bound untrusted regex/schema work without remote retrieval or credential inheritance."""
    encoded_schema = rfc8785.dumps(schema)
    content = rfc8785.dumps({"schema": schema, "instance": payload})
    if len(encoded_schema) > 262144 or len(content) > 1048576:
        raise ServiceFault("payload_too_large", 413)
    _validate(content)


def validate_event_schema(schema: dict[str, Any] | bool) -> None:
    """Check an operator-installed local schema using the existing bounded helper profile."""
    encoded = rfc8785.dumps(schema)
    if len(encoded) > 262144:
        raise ServiceFault("payload_too_large", 413)
    _validate(rfc8785.dumps([schema, True, True, True]))


def _validate(content: bytes) -> None:
    if not _SLOT.acquire(blocking=False):
        raise ServiceFault("rate_limited", 429)
    try:
        result = subprocess.run(
            [sys.executable, "-B", "-s", "-P", "-m", "mycelial._schema_check"],
            input=content,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env={"PYTHONMALLOC": "malloc"},
            timeout=5,
            check=False,
        )
        if result.returncode in {-9, -24, 2}:
            raise ServiceFault("rate_limited", 429)
        if result.returncode:
            raise ServiceFault("invalid_request", 400)
    except subprocess.TimeoutExpired:
        raise ServiceFault("rate_limited", 429) from None
    except OSError:
        raise ServiceFault("temporarily_unavailable") from None
    finally:
        _SLOT.release()
