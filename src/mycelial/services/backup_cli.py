"""Expose protected local operator creation and verification of control backups."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from uuid import UUID

from mycelial.services.backup_crypto import verify_backup
from mycelial.services.backup_jobs import (
    abandon_backup_job,
    backup_job_status,
    load_backup_job,
    run_backup_job,
    run_backup_round,
)
from mycelial.services.backup_settings import load_backup_settings
from mycelial.services.settings import ServiceFault


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the explicit local operator seam."""
    parser = commands.add_parser("backup", help="Authenticate encrypted control backups")
    operations = parser.add_subparsers(dest="operation", required=True)
    run = operations.add_parser("run")
    run.add_argument("--profiles-dir", type=Path, required=True)
    create = operations.add_parser("create")
    create.add_argument("--config", type=Path, required=True)
    status = operations.add_parser("status")
    status.add_argument("--config", type=Path, required=True)
    abandon = operations.add_parser("abandon")
    abandon.add_argument("--config", type=Path, required=True)
    abandon.add_argument("--backup-id", type=UUID, required=True)
    verify = operations.add_parser("verify")
    verify.add_argument("--config", type=Path, required=True)
    verify.add_argument("--backup-id", type=UUID, required=True)
    restore = operations.add_parser("restore")
    restore.add_argument("--config", type=Path, required=True)
    restore.add_argument("--backup-id", type=UUID, required=True)
    restore.add_argument("--quarantine", action="store_true", required=True)
    restore_status = operations.add_parser("restore-status")
    restore_status.add_argument("--config", type=Path, required=True)
    inspect = operations.add_parser("restore-inspect")
    inspect.add_argument("--config", type=Path, required=True)
    inspect.add_argument("--family", required=True)
    inspect.add_argument("--limit", type=int, default=25)
    inspect.add_argument("--cursor")


def execute(args: argparse.Namespace) -> int:
    """Print only bounded authenticated metadata or a fixed failure category."""
    try:
        if args.operation == "run":
            result = run_backup_round(args.profiles_dir)
        elif args.operation == "create":
            result = run_backup_job(load_backup_job(args.config))
        elif args.operation == "status":
            result = backup_job_status(load_backup_job(args.config))
        elif args.operation == "abandon":
            result = abandon_backup_job(load_backup_job(args.config), args.backup_id)
        elif args.operation in {"restore", "restore-inspect", "restore-status"}:
            from mycelial.services.restore_quarantine import (
                inspect_restore,
                load_restore_settings,
                restore_backup,
                restore_status,
            )

            settings = load_restore_settings(args.config)
            if args.operation == "restore":
                result = restore_backup(settings, args.backup_id)
            elif args.operation == "restore-status":
                result = restore_status(settings)
            else:
                result = inspect_restore(
                    settings, args.family, limit=args.limit, cursor=args.cursor
                )
        else:
            result = verify_backup(load_backup_settings(args.config), args.backup_id)
        print(json.dumps(result, sort_keys=True))
        return 7 if result.get("status") == "failed" else 0
    except ServiceFault as error:
        print(f"Backup operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 403: 3, 410: 6}.get(error.status, 7)
