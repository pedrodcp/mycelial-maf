"""Run schema checks in one bounded, credential-free validation helper per process."""

from __future__ import annotations

import hashlib
import subprocess
import sys
import threading
from collections import OrderedDict
from typing import Any
from uuid import UUID

import rfc8785

from mycelial.services.settings import ServiceFault

_SLOT = threading.BoundedSemaphore(1)
_SCHEMA_LOCK = threading.Lock()
_VALID_SCHEMAS: OrderedDict[bytes, None] = OrderedDict()
_SCHEMA_CACHE_LIMIT = 64
_VALID_INSTANCES: OrderedDict[bytes, None] = OrderedDict()
_INSTANCE_CACHE_LIMIT = 1024


def _known(cache: OrderedDict[bytes, None], fingerprint: bytes) -> bool:
    with _SCHEMA_LOCK:
        if fingerprint not in cache:
            return False
        cache.move_to_end(fingerprint)
        return True


def _remember(cache: OrderedDict[bytes, None], fingerprint: bytes, limit: int) -> None:
    with _SCHEMA_LOCK:
        cache[fingerprint] = None
        cache.move_to_end(fingerprint)
        while len(cache) > limit:
            cache.popitem(last=False)


def validate_schemas(schemas: list[dict[str, Any] | bool]) -> None:
    """Check one to four bounded local schema documents without retrieving references."""
    if not 1 <= len(schemas) <= 4:
        raise ServiceFault("invalid_request", 400)
    if any(len(rfc8785.dumps(schema)) > 262144 for schema in schemas):
        raise ServiceFault("payload_too_large", 413)
    encoded = rfc8785.dumps(schemas)
    fingerprint = hashlib.sha256(encoded).digest()
    if _known(_VALID_SCHEMAS, fingerprint):
        return
    _validate(encoded)
    # Cache only successful immutable schema-shape checks, as bounded digests.
    # Current body fingerprints, activation, membership and policy authority
    # still run at their own boundaries on every operation.
    _remember(_VALID_SCHEMAS, fingerprint, _SCHEMA_CACHE_LIMIT)


def validate_instance(
    schema: dict[str, Any] | bool,
    value: Any,
    *,
    max_bytes: int = 1048576,
    subject: UUID | None = None,
) -> None:
    """Bound custom regex/schema work while validating one untrusted value.

    The result depends only on the exact schema and value bytes. With a ``subject``,
    the local record that owns the value, a repeat of a successful check of the same
    bytes for the same subject starts no new helper. The subject is part of the
    fingerprint, so response time cannot tell one caller that another one used the
    same value. Without a subject, and after a failure, each call runs the helper.
    """
    if len(rfc8785.dumps(schema)) > 262144:
        raise ServiceFault("payload_too_large", 413)
    if max_bytes not in {1048576, 16777216} or len(rfc8785.dumps(value)) > max_bytes:
        raise ServiceFault("payload_too_large", 413)
    encoded = rfc8785.dumps({"schema": schema, "instance": value})
    fingerprint = None if subject is None else hashlib.sha256(subject.bytes + encoded).digest()
    if fingerprint is not None and _known(_VALID_INSTANCES, fingerprint):
        return
    _validate(encoded, large_instance=max_bytes > 1048576)
    if fingerprint is not None:
        _remember(_VALID_INSTANCES, fingerprint, _INSTANCE_CACHE_LIMIT)


def validate_instances(checks: list[tuple[dict[str, Any] | bool, Any]]) -> None:
    """Validate one to four values of one message in one helper and one helper budget."""
    if not 1 <= len(checks) <= 4:
        raise ServiceFault("invalid_request", 400)
    encoded = rfc8785.dumps(
        {"checks": [{"schema": schema, "instance": value} for schema, value in checks]}
    )
    if len(encoded) > 1048576 or any(len(rfc8785.dumps(schema)) > 262144 for schema, _ in checks):
        # Each value keeps its own size limit.
        for schema, value in checks:
            validate_instance(schema, value)
        return
    _validate(encoded)


def _validate(content: bytes, *, large_instance: bool = False) -> None:
    if len(content) > (17040384 if large_instance else 1048576):
        raise ServiceFault("payload_too_large", 413)
    if not _SLOT.acquire(blocking=False):
        raise ServiceFault("rate_limited", 429)
    try:
        result = subprocess.run(  # noqa: S603 - fixed helper and trusted size-profile flag
            [
                sys.executable,
                "-B",
                "-s",
                "-P",
                "-m",
                "mycelial._schema_check",
                *(["--large-instance"] if large_instance else []),
            ],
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
