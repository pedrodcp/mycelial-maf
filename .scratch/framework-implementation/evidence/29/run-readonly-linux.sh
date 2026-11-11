#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-retention-compat:local
export MYCELIAL_RETENTION_INTEGRATION=1 MYCELIAL_VALIDATION_INTEGRATION=1 MYCELIAL_PERFORMANCE_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_retention_postgres.py tests/integration/test_retention_cleanup_postgres.py tests/integration/test_validation_postgres.py tests/integration/test_performance_postgres.py -k "retention_postgres or retention_cleanup or missing_private_journal or shorter_source_policy or shorter_history_policy" -v -x --tb=short --no-showlocals --junitxml=/tmp/29-readonly.xml
' > /tmp/29-readonly.log 2>&1
