"""Keep the local Markdown tracker's ticket states consistent with its map.

Each ticket's ``Status:`` line is the single source of truth for its state. The
map's Status column mirrors it, and a ``done`` ticket must carry the evidence
that makes it done. The rules are documented in ``docs/agents/issue-tracker.md``
and ``docs/agents/triage-labels.md``. The checker only reads repository files.
"""

from __future__ import annotations

import argparse
import re
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TRACKER = ROOT / ".scratch" / "framework-implementation"

TRIAGE_STATES = frozenset(
    {"needs-triage", "needs-info", "ready-for-agent", "ready-for-human", "wontfix"}
)
LIFECYCLE_STATES = frozenset({"in-progress", "done"})
STATES = TRIAGE_STATES | LIFECYCLE_STATES

TICKET_NAME = re.compile(r"^(?P<number>[0-9]{2})-[a-z0-9-]+\.md$")
STATUS_LINE = re.compile(r"^Status: (?P<state>.*)$", re.MULTILINE)
PR_LINE = re.compile(r"^PR: .*#[0-9]+", re.MULTILINE)
BLOCKED_LINE = re.compile(r"^Blocked by: (?P<blockers>.*)$", re.MULTILINE)
BLOCKER_RANGE = re.compile(r"(?P<first>[0-9]{2})\s*[–-]\s*(?P<last>[0-9]{2})")
BLOCKER_NUMBER = re.compile(r"(?<![0-9/])[0-9]{2}(?![0-9])")
UNCHECKED_BOX = re.compile(r"^\s*- \[ \]", re.MULTILINE)
ANSWER_SECTION = re.compile(r"^## Answer\n(?P<body>.*?)(?=^## |\Z)", re.MULTILINE | re.DOTALL)
MAP_ROW = re.compile(r"^\| \[[0-9]{2}:.*\|$", re.MULTILINE)
ROW_TICKET = re.compile(r"\(issues/(?P<name>[0-9]{2}-[^)]+\.md)\)")


@dataclass(frozen=True)
class Ticket:
    """The parsed header facts of one ticket file."""

    name: str
    state: str
    text: str

    @property
    def number(self) -> str:
        """Return the two-digit ticket number taken from the file name."""
        return self.name[:2]


def blocker_numbers(blockers: str) -> set[str]:
    """Expand a ``Blocked by:`` value such as ``31,41–48`` or linked numbers.

    Link targets (``issues/54-...``) are skipped so each blocker counts once.
    """
    numbers: set[str] = set()
    for match in BLOCKER_RANGE.finditer(blockers):
        first, last = int(match["first"]), int(match["last"])
        numbers.update(f"{value:02d}" for value in range(first, last + 1))
    numbers.update(BLOCKER_NUMBER.findall(BLOCKER_RANGE.sub("", blockers)))
    return numbers


def read_tickets(issues: Path, errors: list[str]) -> dict[str, Ticket]:
    """Parse every ticket file, reporting any without exactly one known state."""
    tickets: dict[str, Ticket] = {}
    for path in sorted(issues.glob("*.md")):
        if not TICKET_NAME.match(path.name):
            errors.append(f"{path.name}: ticket files are named NN-slug.md")
            continue
        text = path.read_text(encoding="utf-8")
        states = STATUS_LINE.findall(text)
        if len(states) != 1:
            errors.append(f"{path.name}: needs exactly one Status: line")
            continue
        if states[0] not in STATES:
            errors.append(f"{path.name}: unknown Status {states[0]!r}")
            continue
        if re.search(r"^Execution:", text, re.MULTILINE):
            errors.append(f"{path.name}: state belongs in Status:/PR:, not Execution:")
        tickets[path.name] = Ticket(path.name, states[0], text)
    return tickets


def check_done(ticket: Ticket, states_by_number: dict[str, str], errors: list[str]) -> None:
    """Require a done ticket's PR, Answer, settled criteria and done blockers."""
    if not PR_LINE.search(ticket.text):
        errors.append(f"{ticket.name}: done needs a 'PR: [#N](url)' line")
    answer = ANSWER_SECTION.search(ticket.text)
    if answer is None or not answer["body"].strip():
        errors.append(f"{ticket.name}: done needs a non-empty ## Answer")
    for line in ticket.text.splitlines():
        if UNCHECKED_BOX.match(line) and "Deferred to [" not in line:
            errors.append(f"{ticket.name}: done has an open criterion: {line.strip()[:60]}")
    blocked = BLOCKED_LINE.search(ticket.text)
    if blocked is None:
        errors.append(f"{ticket.name}: needs a Blocked by: line")
        return
    for number in sorted(blocker_numbers(blocked["blockers"])):
        if states_by_number.get(number) != "done":
            errors.append(f"{ticket.name}: done but blocker {number} is not done")


def check_map(map_path: Path, tickets: dict[str, Ticket], errors: list[str]) -> None:
    """Require one map row per ticket whose Status column equals the ticket's."""
    rows: dict[str, str] = {}
    for row in MAP_ROW.findall(map_path.read_text(encoding="utf-8")):
        linked = ROW_TICKET.search(row)
        if linked is None:
            errors.append(f"map.md: row does not link its ticket: {row[:60]}")
            continue
        name = linked["name"]
        if name in rows:
            errors.append(f"map.md: {name} has more than one row")
        rows[name] = row.rsplit("|", 2)[1].strip()
    for name, ticket in tickets.items():
        if name not in rows:
            errors.append(f"map.md: no row for {name}")
        elif rows[name] != ticket.state:
            errors.append(f"map.md: {name} shows {rows[name]!r}, ticket says {ticket.state!r}")
    for name in rows.keys() - tickets.keys():
        errors.append(f"map.md: row links missing or unparsed ticket {name}")


def check_tracker(tracker: Path) -> list[str]:
    """Return every inconsistency in one tracker directory (map.md + issues/)."""
    errors: list[str] = []
    tickets = read_tickets(tracker / "issues", errors)
    states_by_number = {ticket.number: ticket.state for ticket in tickets.values()}
    for ticket in tickets.values():
        if ticket.state == "done":
            check_done(ticket, states_by_number, errors)
    check_map(tracker / "map.md", tickets, errors)
    return errors


def main(argv: list[str] | None = None) -> int:
    """Print each inconsistency and exit non-zero when any is found."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("tracker", nargs="?", type=Path, default=DEFAULT_TRACKER)
    arguments = parser.parse_args(argv)
    errors = check_tracker(arguments.tracker)
    for error in errors:
        print(error)
    if not errors:
        print(f"Tracker consistent: {arguments.tracker.name}")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
