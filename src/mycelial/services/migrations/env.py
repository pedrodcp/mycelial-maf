"""Run migrations only on an explicitly supplied operator transaction."""

from alembic import context
from sqlalchemy import Connection

connection = context.config.attributes.get("connection")
if not isinstance(connection, Connection):
    raise RuntimeError("explicit_migrator_connection_required")
context.configure(connection=connection, version_table_schema="control")
with context.begin_transaction():
    context.run_migrations()
