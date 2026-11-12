#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-retention-compat:local
export MYCELIAL_CANCELLATION_INTEGRATION=1 MYCELIAL_RETENTION_INTEGRATION=1 MYCELIAL_VALIDATION_INTEGRATION=1 MYCELIAL_PERFORMANCE_INTEGRATION=1
export MYCELIAL_DELIVERY_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_performance_postgres.py::test_original_operator_history_ceiling_survives_raise_without_recreating_sample tests/integration/test_work_retention_postgres.py::test_existing_input_cannot_run_after_owner_shortens_local_lifetime[operator-60] tests/integration/test_retention_sql_cleanup_postgres.py::test_legacy_cancellation_reason_upgrade_preserves_stopping_and_is_idempotent tests/integration/test_retention_sql_cleanup_postgres.py::test_runtime_cannot_delete_directly_or_request_unbounded_cleanup tests/integration/test_delivery_postgres.py::test_peer_envelope_receipt_binding_and_owner_read -v -s -x --tb=short --no-showlocals --junitxml=/tmp/29-approved-final-sql.xml
' > /tmp/29-approved-final-sql.log 2>&1
