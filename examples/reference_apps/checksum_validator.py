"""Requester-side ``result_validator`` for ``checksum.bytes`` version 1 results.

The requester pins the digest and length it independently knows for the bytes
it disclosed (``{"expected": {"sha256", "sizeBytes"}}``). The check compares
values only and never hashes content itself. Missing or malformed criteria are
``unverified``, never ``passed``.

Install this file as a pinned trusted-process or restricted decision script;
``main`` reads the validation payload from the job channel.
"""

from __future__ import annotations

import json
from typing import Any

_FIELDS = frozenset({"sha256", "sizeBytes"})


def _same_json(left: Any, right: Any) -> bool:
    """Compare as JSON values, so ``True``/``1`` and ``1.0``/``1`` are distinct."""
    return json.dumps(left, sort_keys=True) == json.dumps(right, sort_keys=True)


def validate_checksum(payload: dict[str, Any]) -> dict[str, str]:
    """Return a ``ValidatorOutput`` for ``{"result", "criteria", "evidence"}``."""
    criteria = payload.get("criteria") if isinstance(payload, dict) else None
    expected = criteria.get("expected") if isinstance(criteria, dict) else None
    if not isinstance(expected, dict) or set(expected) != _FIELDS:
        return {"state": "unverified", "reasonCode": "no_expected_output"}
    result = payload.get("result")
    if not isinstance(result, dict) or set(result) != _FIELDS:
        return {"state": "failed", "reasonCode": "inconsistent"}
    if not _same_json(result, expected):
        return {"state": "failed", "reasonCode": "mismatch"}
    return {"state": "passed", "reasonCode": "matches_expected"}


def main() -> None:
    """Run as an installed decision script over the bound job channel."""
    from mycelial.worker_channel import JobChannel

    channel = JobChannel.connect()
    channel.result(validate_checksum(channel.input))


if __name__ == "__main__":
    main()
