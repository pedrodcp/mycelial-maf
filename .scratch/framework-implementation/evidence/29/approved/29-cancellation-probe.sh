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
 .venv/bin/python /tmp/29-cancellation-probe.py 'tests/integration/test_cancellation_postgres.py::test_input_and_capacity_waits_expire_under_original_deadline[False-60]' -v -s -x --tb=short --no-showlocals --junitxml=/tmp/29-cancellation-probe.xml
' > /tmp/29-cancellation-probe.log 2>&1
