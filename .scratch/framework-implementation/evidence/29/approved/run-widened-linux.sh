#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-retention-compat:local
export MYCELIAL_CANCELLATION_INTEGRATION=1 MYCELIAL_RETENTION_INTEGRATION=1 MYCELIAL_VALIDATION_INTEGRATION=1 MYCELIAL_PERFORMANCE_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_retention_sql_cleanup_postgres.py tests/integration/test_retention_files_postgres.py tests/integration/test_retention_cleanup_postgres.py tests/integration/test_retention_history_postgres.py tests/integration/test_work_retention_postgres.py tests/integration/test_cancellation_postgres.py -v -s -x --tb=short --no-showlocals --junitxml=/tmp/29-approved-widened.xml
' > /tmp/29-approved-widened.log 2>&1
