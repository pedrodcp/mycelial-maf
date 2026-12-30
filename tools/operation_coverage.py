"""Record which published API operations the real-service tests use, and report the gaps.

The recorder watches the HTTP client library, so it sees each SDK call, each command-line
call in the test process, and each direct request. It keeps only the operation name, the
status and the use of a page cursor: no address, identifier, header or body.

``python -m tools.operation_coverage build/operations-*.json`` merges the records of all
groups. It fails when an operation has no accepted or no refused real answer, or when a list was
never read past its first page. A temporary server error (5xx) or a full allowance (429) is not a
refusal.
"""

from __future__ import annotations

import json
import re
import sys
import threading
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import httpx2

from tools.identity_fixture import ROOT

METHODS = {"get", "post", "put", "patch", "delete"}
CONTRACT = ROOT / "docs/contracts/v1/openapi.json"
# operation, status, page cursor used
Answer = tuple[str, int, bool]


def operations() -> dict[str, tuple[str, re.Pattern[str]]]:
    """Return the method and exact path pattern of each published operation."""
    paths = json.loads(CONTRACT.read_text())["paths"]
    return {
        operation["operationId"]: (
            method.upper(),
            re.compile("/".join("[^/]+" if part[:1] == "{" else part for part in path.split("/"))),
        )
        for path, methods in paths.items()
        for method, operation in methods.items()
        if method in METHODS
    }


def lists() -> set[str]:
    """Return the names of the published operations that give a page cursor."""
    contract = json.loads(CONTRACT.read_text())
    shared = contract.get("components", {}).get("parameters", {})
    return {
        operation["operationId"]
        for methods in contract["paths"].values()
        for method, operation in methods.items()
        if method in METHODS
        and any(
            shared.get(item.get("$ref", "").rsplit("/", 1)[-1], item).get("name") == "cursor"
            for item in operation.get("parameters", []) + methods.get("parameters", [])
        )
    }


class OperationRecorder:
    """Collect the answers of real servers for the time of one test session."""

    def __init__(self) -> None:
        """Read the published contract; nothing is watched before ``start``."""
        self.answers: set[Answer] = set()
        self._operations = operations()
        self._lock = threading.Lock()
        self._original = (httpx2.Client.send, httpx2.AsyncClient.send)

    def add(self, response: httpx2.Response) -> None:
        """Keep the operation name and status of a published operation only."""
        url = response.request.url
        for name, (method, pattern) in self._operations.items():
            if method == response.request.method and pattern.fullmatch(url.path):
                with self._lock:
                    self.answers.add((name, response.status_code, "cursor" in url.params))
                return

    def start(self) -> None:
        """Watch both client kinds without changing a request or an answer."""
        send, send_async = self._original
        recorder = self

        def watch(client: httpx2.Client, *args: Any, **kwargs: Any) -> httpx2.Response:
            response = send(client, *args, **kwargs)
            recorder.add(response)
            return response

        async def watch_async(
            client: httpx2.AsyncClient, *args: Any, **kwargs: Any
        ) -> httpx2.Response:
            response = await send_async(client, *args, **kwargs)
            recorder.add(response)
            return response

        httpx2.Client.send = watch  # type: ignore[method-assign,assignment]
        httpx2.AsyncClient.send = watch_async  # type: ignore[method-assign,assignment]

    def stop(self) -> None:
        """Give the library its own functions back."""
        httpx2.Client.send, httpx2.AsyncClient.send = self._original  # type: ignore[method-assign]


def report(answers: Iterable[Answer]) -> tuple[list[str], list[str]]:
    """Return one line for each operation, and the names of the gaps."""
    lines, gaps = [], []
    seen = set(answers)
    paged_names = lists()
    for name in operations():
        statuses = sorted({status for found, status, _ in seen if found == name})
        accepted = [str(status) for status in statuses if status < 400]
        refused = [str(status) for status in statuses if 400 <= status < 500 and status != 429]
        paged = any(found == name and page and status < 400 for found, status, page in seen)
        lines.append(
            f"{name}: accepted {' '.join(accepted) or 'none'}; "
            f"refused {' '.join(refused) or 'none'}{'; next page' if paged else ''}"
        )
        if not accepted or not refused or (name in paged_names and not paged):
            gaps.append(name)
    return lines, gaps


def main(arguments: list[str]) -> int:
    """Merge the given records and fail when an operation is not covered."""
    answers = {
        (str(name), int(status), bool(page))
        for path in arguments
        for name, status, page in json.loads(Path(path).read_text())
    }
    lines, gaps = report(answers)
    print("\n".join(lines))
    print(f"{len(lines) - len(gaps)} of {len(lines)} operations are covered")
    return 1 if gaps else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
