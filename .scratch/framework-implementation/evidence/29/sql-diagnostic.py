"""Expose only SQL error metadata in the synthetic installed compatibility fixture."""

import runpy

from sqlalchemy import event
from sqlalchemy.engine import Engine


@event.listens_for(Engine, "handle_error")
def report_sql_error(context):
    """Report database error metadata without SQL parameters or credentials."""
    original = context.original_exception
    diagnostic = getattr(original, "diag", None)
    print(
        "SQL_DIAGNOSTIC",
        {
            "state": getattr(original, "sqlstate", None),
            "table": getattr(diagnostic, "table_name", None),
            "column": getattr(diagnostic, "column_name", None),
            "constraint": getattr(diagnostic, "constraint_name", None),
            "message": getattr(diagnostic, "message_primary", None),
        },
        flush=True,
    )


runpy.run_path(".scratch/framework-implementation/evidence/22/run-pytest.py", run_name="__main__")
