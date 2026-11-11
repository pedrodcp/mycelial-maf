"""Expose bounded owner knowledge list/show operations without value ingestion."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any
from uuid import UUID

from mycelial.services.knowledge_client import KnowledgeClient
from mycelial.services.wire import PageRequest


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Keep owner authentication and agent selection explicit."""
    knowledge = commands.add_parser("knowledge", help="Inspect owner observation provenance")
    operations = knowledge.add_subparsers(dest="operation", required=True)
    for name in ("list", "show"):
        operation = operations.add_parser(name)
        operation.add_argument("--profile", type=Path, required=True)
        operation.add_argument("--url", required=True)
        operation.add_argument("--agent-id", type=UUID, required=True)
        operation.add_argument("--ca-file", type=Path)
        operation.add_argument("--json", action="store_true")
        operation.add_argument("--ephemeral", action="store_true")
        if name == "list":
            operation.add_argument("--limit", type=int, default=25)
            operation.add_argument("--cursor")
        else:
            operation.add_argument("--observation-id", type=UUID, required=True)


def execute(args: argparse.Namespace, client: KnowledgeClient) -> dict[str, Any]:
    """Delegate private reads to the same bounded SDK used by applications."""
    if args.operation == "list":
        return client.observations(PageRequest(args.limit, args.cursor))
    return client.read(args.observation_id)
