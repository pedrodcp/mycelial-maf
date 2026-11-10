"""Print failures promptly while preserving ordinary pytest exit codes and reports."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))


class Reporter:
    """Expose the same bounded no-locals traceback that pytest retains in its report."""

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        if report.failed:
            print(f"\nQUALIFICATION FAILURE: {report.nodeid}\n{report.longreprtext}", flush=True)


if __name__ == "__main__":
    raise SystemExit(pytest.main(sys.argv[1:], plugins=[Reporter()]))
