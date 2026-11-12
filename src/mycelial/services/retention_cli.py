"""Inspect expiry, blocked cleanup and deletion observations as the owner."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any
from uuid import UUID

from mycelial.services.retention_client import RetentionClient
from mycelial.services.wire import PageRequest


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Expose read-only operations; no cleanup grant or deletion is accepted here."""
    parser = commands.add_parser("retention", help="Inspect retention and blocked cleanup")
    operations = parser.add_subparsers(dest="operation", required=True)
    for name in ("status", "preview", "list", "show"):
        operation = operations.add_parser(name)
        operation.add_argument("--profile", type=Path, required=True)
        operation.add_argument("--url", required=True)
        operation.add_argument("--agent-id", type=UUID, required=True)
        operation.add_argument("--ca-file", type=Path)
        operation.add_argument("--json", action="store_true")
        operation.add_argument("--ephemeral", action="store_true")
        if name in {"list", "preview"}:
            operation.add_argument("--limit", type=int, default=25)
            operation.add_argument("--cursor")
        if name == "show":
            operation.add_argument("--report-id", type=UUID, required=True)


def execute(args: argparse.Namespace, client: RetentionClient) -> dict[str, Any]:
    """Use the authenticated bounded SDK without granting maintenance authority."""
    if args.operation == "status":
        return client.status()
    if args.operation == "preview":
        return client.preview(PageRequest(args.limit, args.cursor))
    if args.operation == "list":
        return client.reports(PageRequest(args.limit, args.cursor))
    return client.read(args.report_id)
