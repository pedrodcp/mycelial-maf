"""Read a real list to its end, one record at a time."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from mycelial.services.wire import PageRequest


def every_page(read: Callable[[PageRequest], Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Follow each cursor of a list that has two or more records."""
    items: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(500):
        page = read(PageRequest(1, cursor))
        assert len(page["items"]) <= 1
        items.extend(page["items"])
        cursor = page.get("nextCursor")
        if cursor is None:
            break
    else:
        raise AssertionError("list_did_not_end")
    assert len(items) >= 2, "one page does not test a cursor"
    return items
