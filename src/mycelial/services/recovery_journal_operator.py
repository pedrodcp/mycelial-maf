"""Start independently provisioned recovery custody through a protected operator profile.

Registration and private keys are external operator configuration. This entry
point grants no registry mutation, epoch reset, abort, source capture coverage or
business-service readiness. Run it under its dedicated configured custodian UID.
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
from pathlib import Path
from types import FrameType

from pydantic import ValidationError

from mycelial.services.recovery_journal import CustodianSettings, protected_json
from mycelial.services.recovery_journal_custodian import JournalCustodian
from mycelial.services.settings import ServiceFault


def load_custodian_settings(path: Path) -> CustodianSettings:
    """Load only a bounded integrity-protected operator configuration file."""
    try:
        return CustodianSettings.model_validate(protected_json(path, 65536))
    except ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def run_custodian(settings: CustodianSettings) -> None:
    """Serve fixed journal operations as the distinct configured Unix custodian."""
    try:
        settings = CustodianSettings.model_validate(settings.model_dump())
    except ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    if os.getuid() != settings.custodianUid:
        raise ServiceFault("journal_identity_mismatch", 403)
    custodian = JournalCustodian(settings)

    def stop(signum: int, frame: FrameType | None) -> None:
        custodian.close()

    previous_term = signal.signal(signal.SIGTERM, stop)
    previous_interrupt = signal.signal(signal.SIGINT, stop)
    try:
        custodian.serve_forever()
    finally:
        custodian.close()
        signal.signal(signal.SIGTERM, previous_term)
        signal.signal(signal.SIGINT, previous_interrupt)


def main(argv: list[str] | None = None) -> int:
    """Print only fixed safe failure categories; never configuration or backend logs."""
    parser = argparse.ArgumentParser(description="Independent recovery journal custodian")
    operations = parser.add_subparsers(dest="operation", required=True)
    serve = operations.add_parser("serve")
    serve.add_argument("--config", type=Path, required=True)
    arguments = parser.parse_args(argv)
    try:
        run_custodian(load_custodian_settings(arguments.config))
        return 0
    except ServiceFault as error:
        print(f"Recovery journal failed: {error.code}.", file=sys.stderr)
        return 7
    except OSError, ValueError, ValidationError:
        print("Recovery journal failed: journal_unavailable.", file=sys.stderr)
        return 7


if __name__ == "__main__":
    raise SystemExit(main())
