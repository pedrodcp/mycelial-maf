"""Inspect asynchronous task progress and download owner-authorised results."""

from __future__ import annotations

import argparse
from pathlib import Path
from uuid import UUID


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Use owner credentials and an explicit new output file for private result bytes."""
    task = commands.add_parser("task", help="Inspect an owner task or retrieve its retained result")
    operations = task.add_subparsers(dest="operation", required=True)
    for name in (
        "list",
        "show",
        "result",
        "scheduling",
        "capacity",
        "cancel",
        "recovery",
        "children",
    ):
        command = operations.add_parser(name)
        command.add_argument("--profile", type=Path, required=True)
        command.add_argument("--url", required=True)
        command.add_argument("--agent-id", type=UUID, required=True)
        if name not in {"capacity", "list"}:
            command.add_argument("--task-id", type=UUID, required=True)
        command.add_argument("--ca-file", type=Path)
        command.add_argument("--json", action="store_true")
        command.add_argument("--ephemeral", action="store_true")
        if name in {"children", "list"}:
            command.add_argument("--cursor")
            command.add_argument("--limit", type=int, default=25)
        if name == "cancel":
            command.add_argument("--expected-revision", type=int, required=True)
            command.add_argument("--command-id", type=UUID, required=True)
            command.add_argument("--reason", choices=["owner_cancelled"], default="owner_cancelled")
        if name == "result":
            command.add_argument("--output", type=Path, required=True)
