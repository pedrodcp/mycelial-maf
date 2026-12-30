"""Expose the offline recovery of the sole network administrator."""

from __future__ import annotations

import argparse
import json
import ssl
import sys
from contextlib import ExitStack
from pathlib import Path
from uuid import UUID

from mycelial.identity import IdentityDenied, IdentityUnavailable, TrustedIssuerKeys
from mycelial.identity.browser import browser_login
from mycelial.identity.configuration import load_management_profile
from mycelial.identity.human import HumanLogin, ManagementProfile
from mycelial.identity.storage import EphemeralCredentials
from mycelial.services.administrator_recovery import administrator_status, recover_administrator
from mycelial.services.settings import (
    ServiceFault,
    ServiceSettings,
    load_database_settings,
    load_settings,
)


def register(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the operator-only status and recovery commands."""
    parser = commands.add_parser(
        "administrator", help="Offline operator recovery of a network administrator"
    )
    operations = parser.add_subparsers(dest="operation", required=True)
    status = operations.add_parser("status", help="Show the administrator and its history")
    recover = operations.add_parser(
        "recover", help="Remove a lost administrator and sign in the replacement"
    )
    for command in (status, recover):
        command.add_argument("--migrator", type=Path, required=True)
    recover.add_argument("--config", type=Path, required=True, help="Settings of the network")
    recover.add_argument("--lost-administrator-id", type=UUID, required=True)
    recover.add_argument("--profile", type=Path, required=True, help="Replacement administrator")
    recover.add_argument("--reason", choices=("lost", "compromised"), required=True)


def _sign_in(settings: ServiceSettings, profile: ManagementProfile) -> int:
    """Sign in with the browser, trust only the network's own issuer, and keep no session."""
    trust = next(trust for trust in settings.trusts if trust.profile() == profile.issuer)
    with ExitStack() as resources:
        tls = ssl.create_default_context(cafile=trust.ca_file)
        keys = TrustedIssuerKeys(profile.issuer, tls=tls)
        resources.callback(keys.close)
        login = HumanLogin(profile, keys, EphemeralCredentials(), tls=tls)
        resources.callback(login.close)
        browser_login(login)
        resources.callback(login.logout)
        return login.authenticated_at()


def execute(args: argparse.Namespace) -> int:
    """Print the authority record or one fixed failure category."""
    try:
        database = load_database_settings(args.migrator)
        if args.operation == "status":
            result = administrator_status(database)
        else:
            settings = load_settings(args.config)
            profile = load_management_profile(args.profile)
            result = recover_administrator(
                database,
                settings,
                profile,
                lost_administrator_id=args.lost_administrator_id,
                reason=args.reason,
                sign_in=lambda: _sign_in(settings, profile),
            )
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except ServiceFault as error:
        print(f"Administrator operation failed: {error.code}.", file=sys.stderr)
        return {400: 2, 403: 3, 409: 5}.get(error.status, 7)
    except IdentityUnavailable:
        print("Administrator authentication dependency unavailable.", file=sys.stderr)
        return 7
    except IdentityDenied as error:
        print(f"Administrator authentication failed: {error}.", file=sys.stderr)
        return 2 if str(error) == "invalid_management_configuration" else 3
    except OSError, ValueError:
        print("Administrator operation failed: invalid_local_configuration.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        # A fence that is already stored stays. The next start continues.
        return 130
