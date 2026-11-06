"""Expose build identity and human authentication without deferred management routes."""

from __future__ import annotations

import argparse
import ssl
import sys
from importlib.metadata import version
from pathlib import Path

from mycelial.identity import IdentityDenied, TrustedIssuerKeys
from mycelial.identity.browser import browser_login
from mycelial.identity.configuration import load_management_profile
from mycelial.identity.human import HumanLogin
from mycelial.identity.storage import EphemeralCredentials, NativeCredentials


def main() -> int:
    """Run browser login, session refresh validation or logout without printing secrets."""
    parser = argparse.ArgumentParser(prog="mycelial", description="Mycelial management CLI")
    parser.add_argument(
        "--version", action="version", version=f"mycelial {version('mycelial-maf')}"
    )
    commands = parser.add_subparsers(dest="command")
    auth = commands.add_parser("auth", help="Sign in through the configured identity provider")
    operations = auth.add_subparsers(dest="operation", required=True)
    for name in ("login", "refresh", "logout"):
        operation = operations.add_parser(name)
        operation.add_argument(
            "--profile",
            type=Path,
            required=True,
            help="Operator-provisioned public identity profile",
        )
        operation.add_argument(
            "--ca-file", type=Path, help="Explicit private issuer CA certificate"
        )
        if name == "login":
            operation.add_argument(
                "--ephemeral",
                action="store_true",
                help="Verify a memory-only session, discarded when this command exits",
            )
    args = parser.parse_args()
    if args.command is None:
        parser.print_help()
        return 0
    keys = None
    login = None
    credentials = None
    try:
        profile = load_management_profile(args.profile)
        tls = ssl.create_default_context(cafile=args.ca_file)
        credentials = (
            EphemeralCredentials()
            if getattr(args, "ephemeral", False)
            else NativeCredentials(profile.binding)
        )
        keys = TrustedIssuerKeys(profile.issuer, tls=tls)
        login = HumanLogin(profile, keys, credentials, tls=tls)
        if args.operation == "login":
            browser_login(login)
            if isinstance(credentials, EphemeralCredentials):
                print("Authenticated. The ephemeral session ends when this command exits.")
            else:
                print("Authenticated. Refresh material is stored in native credential storage.")
        elif args.operation == "refresh":
            login.refresh()
            print("Session refreshed and validated.")
        else:
            result = login.logout()
            print(f"Local session removed: {result}.")
            if result == "remote_revocation_uncertain":
                return 1
        return 0
    except IdentityDenied as error:
        print(f"Authentication failed: {error}.", file=sys.stderr)
        return 1
    except OSError, ValueError:
        print("Authentication failed: invalid_local_authentication_configuration.", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Authentication cancelled.", file=sys.stderr)
        return 130
    finally:
        if login is not None:
            login.close()
        elif isinstance(credentials, NativeCredentials):
            credentials.close()
        if keys is not None:
            keys.close()
