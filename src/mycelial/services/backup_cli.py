"""Expose protected local operator verification without authority to restore."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from uuid import UUID

from mycelial.services.backup_crypto import verify_backup
from mycelial.services.backup_settings import load_backup_settings
from mycelial.services.settings import ServiceFault


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the explicit offline operator seam."""
    parser = commands.add_parser("backup", help="Authenticate encrypted control backups")
    operations = parser.add_subparsers(dest="operation", required=True)
    verify = operations.add_parser("verify")
    verify.add_argument("--config", type=Path, required=True)
    verify.add_argument("--backup-id", type=UUID, required=True)


def execute(args: argparse.Namespace) -> int:
    """Print only bounded authenticated metadata or a fixed failure category."""
    try:
        result = verify_backup(load_backup_settings(args.config), args.backup_id)
        print(json.dumps(result, sort_keys=True))
        return 0
    except ServiceFault as error:
        print(f"Backup operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 403: 3, 410: 6}.get(error.status, 7)
