"""Verify the tracker checker flags state drift between tickets and the map."""

from __future__ import annotations

from pathlib import Path

import pytest

from tools import check_tracker

DONE_TICKET = """# 01: First

Type: task
Status: done
Blocked by: None
Milestone: M0
PR: [#2](https://github.com/example/repo/pull/2)
Updated: 2026-11-23

## Acceptance criteria

- [x] Build it.
- [ ] (Deferred to [02](02-second.md)) Qualify it.

## Answer

Built and merged.
"""

OPEN_TICKET = """# 02: Second

Type: task
Status: ready-for-agent
Blocked by: 01
Milestone: M0
Updated: 2026-11-23

## Acceptance criteria

- [ ] Qualify it.
"""

MAP = """# Map

| Ticket | Milestone | Blocked by | Status |
| --- | --- | --- | --- |
| [01: First](issues/01-first.md) | M0 | None | done |
| [02: Second](issues/02-second.md) | M0 | [01](issues/01-first.md) | ready-for-agent |
"""


def write_tracker(root: Path, first: str = DONE_TICKET, table: str = MAP) -> Path:
    """Create a two-ticket tracker under ``root`` and return its directory."""
    issues = root / "issues"
    issues.mkdir()
    (issues / "01-first.md").write_text(first, encoding="utf-8")
    (issues / "02-second.md").write_text(OPEN_TICKET, encoding="utf-8")
    (root / "map.md").write_text(table, encoding="utf-8")
    return root


def test_a_consistent_tracker_passes(tmp_path: Path) -> None:
    assert check_tracker.check_tracker(write_tracker(tmp_path)) == []


def test_the_repository_tracker_is_consistent() -> None:
    assert check_tracker.check_tracker(check_tracker.DEFAULT_TRACKER) == []


def test_a_map_row_that_disagrees_with_its_ticket_fails(tmp_path: Path) -> None:
    stale = MAP.replace("| None | done |", "| None | ready-for-agent |")
    errors = check_tracker.check_tracker(write_tracker(tmp_path, table=stale))
    assert errors == ["map.md: 01-first.md shows 'ready-for-agent', ticket says 'done'"]


def test_a_ticket_missing_from_the_map_fails(tmp_path: Path) -> None:
    partial = "\n".join(line for line in MAP.splitlines() if "02-second" not in line)
    errors = check_tracker.check_tracker(write_tracker(tmp_path, table=partial + "\n"))
    assert errors == ["map.md: no row for 02-second.md"]


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("PR: [#2](https://github.com/example/repo/pull/2)\n", "", "needs a 'PR:"),
        ("## Answer\n\nBuilt and merged.\n", "", "non-empty ## Answer"),
        ("- [x] Build it.", "- [ ] Build it.", "open criterion: - [ ] Build it."),
        ("Blocked by: None", "Blocked by: 02", "blocker 02 is not done"),
        ("Status: done\n", "Status: done\nExecution: Merged.\n", "not Execution:"),
    ],
)
def test_a_done_ticket_without_its_evidence_fails(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    assert old in DONE_TICKET
    tracker = write_tracker(tmp_path, first=DONE_TICKET.replace(old, new))
    errors = check_tracker.check_tracker(tracker)
    assert len(errors) == 1
    assert expected in errors[0]


def test_an_unknown_state_fails(tmp_path: Path) -> None:
    invented = DONE_TICKET.replace("Status: done", "Status: merged")
    errors = check_tracker.check_tracker(write_tracker(tmp_path, first=invented))
    assert "01-first.md: unknown Status 'merged'" in errors


@pytest.mark.parametrize(
    ("blockers", "expected"),
    [
        ("None", set()),
        ("31", {"31"}),
        ("31,41–48", {"31", "41", "42", "43", "44", "45", "46", "47", "48"}),
        ("[54](issues/54-a.md), [55](issues/55-b.md)", {"54", "55"}),
    ],
)
def test_blocker_lists_expand_ranges_and_links(blockers: str, expected: set[str]) -> None:
    assert check_tracker.blocker_numbers(blockers) == expected


def test_the_command_reports_errors_and_exits_non_zero(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    stale = MAP.replace("| None | done |", "| None | in-progress |")
    assert check_tracker.main([str(write_tracker(tmp_path, table=stale))]) == 1
    assert "shows 'in-progress'" in capsys.readouterr().out
