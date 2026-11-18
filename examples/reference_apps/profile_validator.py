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

from typing import Any


def _consistent(result: dict[str, Any]) -> bool:
    """Check count relations any correct profile satisfies, independent of the data."""
    try:
        rows, columns = result["rowCount"], result["columns"]
        names = [column["name"] for column in columns]
        if result["columnCount"] != len(columns) or len(set(names)) != len(names):
            return False
        for column in columns:
            missing, kind = column["missingCount"], column["kind"]
            if kind == "numeric":
                consistent = missing + column["numeric"]["count"] == rows
            elif kind == "empty":
                consistent = missing == rows
            else:  # text: at least one nonempty cell
                consistent = missing < rows
            if not consistent:
                return False
        return True
    except KeyError, TypeError:
        return False


def validate_profile(payload: dict[str, Any]) -> dict[str, str]:
    """Return a ``ValidatorOutput`` for ``{"result", "criteria", "evidence"}``."""
    criteria = payload.get("criteria") if isinstance(payload, dict) else None
    if not isinstance(criteria, dict) or not isinstance(criteria.get("expected"), dict):
        return {"state": "unverified", "reasonCode": "no_expected_output"}
    result = payload.get("result")
    if not isinstance(result, dict) or not _consistent(result):
        return {"state": "failed", "reasonCode": "inconsistent"}
    if result != criteria["expected"]:
        return {"state": "failed", "reasonCode": "mismatch"}
    return {"state": "passed", "reasonCode": "matches_expected"}


def main() -> None:
    """Run as an installed decision script over the bound job channel."""
    from mycelial.worker_channel import JobChannel

    channel = JobChannel.connect()
    channel.result(validate_profile(channel.input))


if __name__ == "__main__":
    main()
