"""Expose the locked schema migration job as local operator commands."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from uuid import UUID

from mycelial.services.backup_settings import load_backup_settings
from mycelial.services.schema_migration import MigrationBackup, migration_plan, run_migration
from mycelial.services.settings import ServiceFault, load_database_settings


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the plan/migrate operator seam."""
    parser = commands.add_parser("database", help="Explicit operator-only database tasks")
    operations = parser.add_subparsers(dest="operation", required=True)
    plan = operations.add_parser("plan", help="Show the next migration without a change")
    migrate = operations.add_parser("migrate", help="Run or continue the locked migration job")
    for command in (plan, migrate):
        command.add_argument("--migrator", type=Path, required=True)
    migrate.add_argument("--backup-config", type=Path)
    migrate.add_argument("--backup-id", type=UUID)
    migrate.add_argument("--runtime-role", help="Give this service login its reviewed rights")


def execute(args: argparse.Namespace) -> int:
    """Print bounded revision metadata or one fixed failure category."""
    try:
        settings = load_database_settings(args.migrator)
        if args.operation == "plan":
            result = migration_plan(settings)
        else:
            if (args.backup_config is None) != (args.backup_id is None):
                raise ServiceFault("complete_migration_backup_required", 400)
            backup = (
                MigrationBackup(load_backup_settings(args.backup_config), args.backup_id)
                if args.backup_config is not None
                else None
            )
            result = run_migration(settings, backup=backup, runtime_role=args.runtime_role)
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except ServiceFault as error:
        print(f"Database operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 403: 3, 409: 5, 410: 6}.get(error.status, 7)
    except KeyboardInterrupt:
        # The open transaction is undone. The next start continues the recorded job.
        return 130
