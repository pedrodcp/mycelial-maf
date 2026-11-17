"""Expose controlled capability upgrades as explicit local operator commands.

``plan`` computes the drained work-contract profile and directory capability set
from installed files. ``status`` reads settlement from the agent database.
``activate`` writes the replacement profile only after settlement. No command
restarts services, edits installed files in place or publishes to the network;
the operator installs the written files and republishes the directory entry.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

import rfc8785
from sqlalchemy import Engine

from mycelial.services.database import create_pool
from mycelial.services.settings import (
    ServiceFault,
    _read_file,
    load_database_settings,
)
from mycelial.services.upgrades import (
    UpgradeChange,
    accepted_versions,
    observe_settlement,
    plan_activation,
    plan_drain,
    require_plan_binding,
    validate_plan_record,
)
from mycelial.services.wire import decode_body

# Installation files are integrity-protected operator metadata, never secrets.
_PROFILE_LIMIT = 4194304
_LOCAL_CONFIGURATION = {
    "unsafe_configuration_file",
    "invalid_work_contract_profile",
    "invalid_worker_catalog",
    "invalid_database_configuration",
    "upgrade_change_required",
    "upgrade_output_exists",
}


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the plan/status/activate operator seam."""
    parser = commands.add_parser("upgrade", help="Drain and activate capability upgrades")
    operations = parser.add_subparsers(dest="operation", required=True)
    plan = operations.add_parser("plan")
    activate = operations.add_parser("activate")
    for command in (plan, activate):
        command.add_argument("--contracts", type=Path, required=True)
        command.add_argument("--catalog", type=Path, required=True)
        command.add_argument("--manifest", type=Path, required=True)
        command.add_argument("--output", type=Path, required=True)
    plan.add_argument("--change", action="append", default=[])
    plan.add_argument("--runtime", action="store_true")
    status = operations.add_parser("status")
    for command in (status, activate):
        command.add_argument("--plan", type=Path, required=True)
        command.add_argument("--database", type=Path, required=True)
    activate.add_argument("--replacement", type=Path, action="append", default=[])


def _load(path: Path) -> Any:
    """Read one integrity-protected installation file without following links."""
    return decode_body(_read_file(path, _PROFILE_LIMIT, private=False, integrity=True))


def _write_outputs(directory: Path, files: dict[str, Any]) -> None:
    """Create a new private directory and durably write each file exactly once.

    Files are created relative to the new directory's descriptor, so a path swap
    cannot redirect them. A failure leaves the partial directory for the operator
    to inspect; it is never reused because creation requires a new path.
    """
    try:
        directory.mkdir(mode=0o700)
    except FileExistsError:
        raise ServiceFault("upgrade_output_exists", 400) from None
    folder = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fchmod(folder, 0o700)
        for name, value in files.items():
            descriptor = os.open(
                name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=folder,
            )
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(rfc8785.dumps(value))
                stream.flush()
                os.fsync(stream.fileno())
        os.fsync(folder)
    finally:
        os.close(folder)


def _engine_for(database: Path) -> Engine:
    """Open one bounded pool from a runtime/read-only database reference file."""
    return create_pool(load_database_settings(database), 1, control=False)


def _plan(args: argparse.Namespace) -> tuple[int, Any]:
    """Compute and write the drained profile, plan record and directory capabilities."""
    if bool(args.change) == args.runtime:
        raise ServiceFault("upgrade_change_required", 400)
    plan = plan_drain(
        _load(args.contracts),
        _load(args.catalog),
        _load(args.manifest),
        UpgradeChange(frozenset(args.change), runtime=args.runtime),
    )
    _write_outputs(
        args.output,
        {
            "work-contracts.json": plan.profile,
            "upgrade-plan.json": plan.record,
            "directory-capabilities.json": plan.publication,
        },
    )
    return 0, plan.record


def _status(args: argparse.Namespace) -> tuple[int, Any]:
    """Report settlement; exit 5 while any original binding remains."""
    record = _load(args.plan)
    validate_plan_record(record)
    engine = _engine_for(args.database)
    try:
        settlement = observe_settlement(engine, record)
    finally:
        engine.dispose()
    report = {"settled": settlement.settled, "unsettled": settlement.unsettled}
    return (0 if settlement.settled else 5), report


def _activate(args: argparse.Namespace) -> tuple[int, Any]:
    """Write the replacement profile only after the plan binding and settlement hold."""
    record = _load(args.plan)
    drained = _load(args.contracts)
    require_plan_binding(record, drained)
    replacements = [_load(path) for path in args.replacement]
    engine = _engine_for(args.database)
    try:
        settlement = observe_settlement(engine, record)
        versions = accepted_versions(engine)
    finally:
        engine.dispose()
    activation = plan_activation(
        record,
        drained,
        _load(args.catalog),
        _load(args.manifest),
        settlement,
        replacements,
        versions,
    )
    _write_outputs(
        args.output,
        {
            "work-contracts.json": activation.profile,
            "directory-capabilities.json": activation.publication,
        },
    )
    return 0, activation.publication


_OPERATIONS = {"plan": _plan, "status": _status, "activate": _activate}


def execute(args: argparse.Namespace) -> int:
    """Print bounded plan metadata or one fixed failure category."""
    try:
        code, value = _OPERATIONS[args.operation](args)
        print(json.dumps(value, indent=2, sort_keys=True))
        return code
    except ServiceFault as error:
        print(f"Upgrade operation failed: {error.code}.", file=sys.stderr)
        if error.code in _LOCAL_CONFIGURATION:
            return 2
        return {400: 2, 403: 3, 404: 4, 409: 5, 413: 2}.get(error.status, 7)
    except OSError:
        print("Upgrade operation failed: invalid_local_configuration.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
