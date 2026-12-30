"""Provision the empty database that takes the place of a lost agent database."""

from __future__ import annotations

import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import Engine

from mycelial.services.database import create_pool, migrate
from mycelial.services.operator import provision_database
from mycelial.services.settings import DatabaseSettings, ServiceSettings
from tools.identity_fixture import write_private


@contextmanager
def successor_database(
    operator: DatabaseSettings, directory: Path, settings: ServiceSettings, name: str = "successor"
) -> Iterator[tuple[ServiceSettings, Engine]]:
    """Yield the settings of the new service, and a pool of its migrator.

    The database is migrated but has no ``instance`` row: the restore writes that row.
    """
    runtime, migrator = (
        operator.model_copy(
            update={
                "name": name,
                "role": role,
                "password_file": str(directory / f"{role}.password"),
            }
        )
        for role in (f"{name}_runtime", f"{name}_migrator")
    )
    for database in (runtime, migrator):
        write_private(Path(database.password_file), secrets.token_urlsafe(32))
    provision_database(operator, runtime, migrator)
    migrate(migrator)
    engine = create_pool(migrator, 1, control=False)
    try:
        yield settings.model_copy(update={"database": runtime}), engine
    finally:
        engine.dispose()
