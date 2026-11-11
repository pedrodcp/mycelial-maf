"""Expose bounded owner-private local performance inspection."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any
from uuid import UUID

from mycelial.services.performance_client import PerformanceClient
from mycelial.services.wire import PageRequest


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Require an explicit owner profile and target agent."""
    performance = commands.add_parser("performance", help="Inspect local performance evidence")
    operations = performance.add_subparsers(dest="operation", required=True)
    listing = operations.add_parser("list")
    listing.add_argument("--profile", type=Path, required=True)
    listing.add_argument("--url", required=True)
    listing.add_argument("--agent-id", type=UUID, required=True)
    listing.add_argument("--ca-file", type=Path)
    listing.add_argument("--json", action="store_true")
    listing.add_argument("--ephemeral", action="store_true")
    listing.add_argument("--limit", type=int, default=25)
    listing.add_argument("--cursor")


def execute(args: argparse.Namespace, client: PerformanceClient) -> dict[str, Any]:
    """Read the same bounded authenticated SDK page used by applications."""
    return client.samples(PageRequest(args.limit, args.cursor))
