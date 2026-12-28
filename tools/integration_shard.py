"""Select one balanced group of real-service test files for a qualification job.

``python -m tools.integration_shard 3 16`` prints the files of group 3 of 16.
``python -m tools.integration_shard --opt-ins`` prints ``NAME=1`` for each switch that
these files need. Restricted worker tests need a rootless engine and have their own
workflow, so they are left out.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

from tools.identity_fixture import ROOT

TESTS = ROOT / "tests/integration"
RESTRICTED = "MYCELIAL_RESTRICTED_INTEGRATION"
_SWITCH = re.compile(r"MYCELIAL_[A-Z_]+_INTEGRATION")
_CASE = re.compile(r"^(?:async )?def test_", re.MULTILINE)


def service_tests() -> dict[Path, str]:
    """Return each real-service test file with its source text."""
    sources = {path: path.read_text() for path in sorted(TESTS.glob("test_*.py"))}
    return {path: source for path, source in sources.items() if RESTRICTED not in source}


def shard(index: int, count: int) -> list[Path]:
    """Return group ``index`` (from 1), balanced by the number of test functions."""
    if not 1 <= index <= count:
        raise ValueError("the group must be between 1 and the number of groups")
    groups: list[list[Path]] = [[] for _ in range(count)]
    totals = [0] * count
    sizes = {path: len(_CASE.findall(source)) for path, source in service_tests().items()}
    for path in sorted(sizes, key=lambda item: (-sizes[item], item.name)):
        smallest = totals.index(min(totals))
        groups[smallest].append(path)
        totals[smallest] += sizes[path]
    return sorted(groups[index - 1])


def opt_ins() -> list[str]:
    """Return every switch that a real-service test file reads."""
    return sorted({name for source in service_tests().values() for name in _SWITCH.findall(source)})


def main(arguments: list[str]) -> int:
    """Print the requested files or switches, one on each line."""
    if arguments == ["--opt-ins"]:
        print("\n".join(f"{name}=1" for name in opt_ins()))
        return 0
    index, count = map(int, arguments)
    print("\n".join(str(path.relative_to(ROOT)) for path in shard(index, count)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
