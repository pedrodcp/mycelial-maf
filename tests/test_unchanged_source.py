"""A fenced source is compared with its baseline, although sign-in proofs end with time."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
import rfc8785

from mycelial.services import recovery_baseline
from mycelial.services.recovery_baseline import require_unchanged_source
from mycelial.services.settings import ServiceFault

NOW = datetime(2026, 12, 30, 12, tzinfo=UTC)
Row = tuple[str, dict[str, Any]]


def _proof(name: str, seconds: int) -> Row:
    until = (NOW + timedelta(seconds=seconds)).isoformat()
    return "proof_replay", {"proof_id": name, "retain_until": until}


FIRST: Row = ("instance", {"instance_id": "a"})
LAST: Row = ("commands", {"command_id": "c"})
ENDED, ENDS_NOW, LIVE = _proof("p1", -5), _proof("p2", 0), _proof("p3", 5)
BASELINE = [FIRST, ENDED, ENDS_NOW, LIVE, LAST]


class _Source:
    """Stand in for the baseline file, the database clock and its answer."""

    def iter_records(self) -> Iterator[Row]:
        yield from BASELINE

    def execute(self, _: Any) -> _Source:
        return self

    def scalar_one(self) -> datetime:
        return NOW


def _compare(monkeypatch: pytest.MonkeyPatch, present: list[Row]) -> None:
    def frames(_: Any) -> Iterator[tuple[str, bytes]]:
        for family, record in present:
            yield family, rfc8785.dumps({"family": family, "record": record}) + b"\n"

    monkeypatch.setattr(recovery_baseline, "_frames", frames)
    require_unchanged_source(cast(Any, _Source()), cast(Any, _Source()))


@pytest.mark.parametrize("present", [BASELINE, [FIRST, ENDS_NOW, LIVE, LAST], [FIRST, LIVE, LAST]])
def test_a_proof_may_be_absent_after_its_end(
    monkeypatch: pytest.MonkeyPatch, present: list[Row]
) -> None:
    _compare(monkeypatch, present)


@pytest.mark.parametrize(
    "present",
    [
        [FIRST, LAST],
        [FIRST, LIVE],
        [LIVE, LAST],
        [FIRST, _proof("p0", 60), LIVE, LAST],
        [FIRST, LIVE, _proof("p4", 60), LAST],
        [FIRST, _proof("p3", 60), LAST],
        [FIRST, LIVE, ("commands", {"command_id": "d"})],
        [*BASELINE, LAST],
        [],
    ],
)
def test_each_other_difference_is_refused(
    monkeypatch: pytest.MonkeyPatch, present: list[Row]
) -> None:
    with pytest.raises(ServiceFault, match="^epoch_source_changed$"):
        _compare(monkeypatch, present)
