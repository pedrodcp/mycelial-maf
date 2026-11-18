"""Requester-side ``result_validator`` for ``profile.csv`` version 1 results.

The requester pins the exact expected profile in its validation criteria
(``{"expected": {...}}``), derived independently of the provider, for example
from the fixture generation rule. This check never re-runs a profiler and
imports no provider code. It first rejects internally inconsistent results,
then requires an exact match. Missing or malformed criteria are ``unverified``,
never ``passed``.

Install this file as a pinned trusted-process or restricted decision script;
``main`` reads the validation payload from the job channel.
"""

from __future__ import annotations

import json
from typing import Any


def _is_count(value: Any) -> bool:
    """Accept a non-negative JSON integer; bool is an int subclass in Python."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _consistent(result: dict[str, Any]) -> bool:
    """Check count relations any correct profile satisfies, independent of the data."""
    try:
        rows, columns = result["rowCount"], result["columns"]
        if not _is_count(rows) or not _is_count(result["columnCount"]):
            return False
        names = [column["name"] for column in columns]
        if result["columnCount"] != len(columns) or len(set(names)) != len(names):
            return False
        for column in columns:
            missing, kind = column["missingCount"], column["kind"]
            if not _is_count(missing):
                return False
            if kind == "numeric":
                present = column["numeric"]["count"]
                consistent = _is_count(present) and missing + present == rows
            elif kind == "empty":
                consistent = missing == rows
            elif kind == "text":  # at least one nonempty cell
                consistent = missing < rows
            else:
                consistent = False
            if not consistent:
                return False
        return True
    except KeyError, TypeError:
        return False


def _same_json(left: Any, right: Any) -> bool:
    """Compare as JSON values, so ``True``/``1`` and ``1.0``/``1`` are distinct."""
    return json.dumps(left, sort_keys=True) == json.dumps(right, sort_keys=True)


def validate_profile(payload: dict[str, Any]) -> dict[str, str]:
    """Return a ``ValidatorOutput`` for ``{"result", "criteria", "evidence"}``."""
    criteria = payload.get("criteria") if isinstance(payload, dict) else None
    if not isinstance(criteria, dict) or not isinstance(criteria.get("expected"), dict):
        return {"state": "unverified", "reasonCode": "no_expected_output"}
    result = payload.get("result")
    if not isinstance(result, dict) or not _consistent(result):
        return {"state": "failed", "reasonCode": "inconsistent"}
    if not _same_json(result, criteria["expected"]):
        return {"state": "failed", "reasonCode": "mismatch"}
    return {"state": "passed", "reasonCode": "matches_expected"}


def main() -> None:
    """Run as an installed decision script over the bound job channel."""
    from mycelial.worker_channel import JobChannel

    channel = JobChannel.connect()
    channel.result(validate_profile(channel.input))


if __name__ == "__main__":
    main()
