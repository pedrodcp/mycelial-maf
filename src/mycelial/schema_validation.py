"""Run schema checks in one bounded, credential-free validation helper per process."""

from __future__ import annotations

import hashlib
import subprocess
import sys
import threading
from collections import OrderedDict
from typing import Any

import rfc8785

from mycelial.services.settings import ServiceFault

_SLOT = threading.BoundedSemaphore(1)
_SCHEMA_LOCK = threading.Lock()
_VALID_SCHEMAS: OrderedDict[bytes, None] = OrderedDict()
_SCHEMA_CACHE_LIMIT = 64


def validate_schemas(schemas: list[dict[str, Any] | bool]) -> None:
    """Check one to four bounded local schema documents without retrieving references."""
    if not 1 <= len(schemas) <= 4:
        raise ServiceFault("invalid_request", 400)
    if any(len(rfc8785.dumps(schema)) > 262144 for schema in schemas):
        raise ServiceFault("payload_too_large", 413)
    encoded = rfc8785.dumps(schemas)
    fingerprint = hashlib.sha256(encoded).digest()
    with _SCHEMA_LOCK:
        if fingerprint in _VALID_SCHEMAS:
            _VALID_SCHEMAS.move_to_end(fingerprint)
            return
    _validate(encoded)
    # Cache only successful immutable schema-shape checks, as bounded digests.
    # Instance validation, current body fingerprints, activation, membership and
    # policy authority still run at their own boundaries on every operation.
    with _SCHEMA_LOCK:
        _VALID_SCHEMAS[fingerprint] = None
        _VALID_SCHEMAS.move_to_end(fingerprint)
        while len(_VALID_SCHEMAS) > _SCHEMA_CACHE_LIMIT:
            _VALID_SCHEMAS.popitem(last=False)


def validate_instance(schema: dict[str, Any] | bool, value: Any) -> None:
    """Bound custom regex/schema work while validating one untrusted value."""
    if len(rfc8785.dumps(schema)) > 262144:
        raise ServiceFault("payload_too_large", 413)
    _validate(rfc8785.dumps({"schema": schema, "instance": value}))


def _validate(content: bytes) -> None:
    if len(content) > 1048576:
        raise ServiceFault("payload_too_large", 413)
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
