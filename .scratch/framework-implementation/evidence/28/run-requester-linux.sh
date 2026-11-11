#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/knowledge"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-performance-compat:local
export MYCELIAL_WORK_INTEGRATION=1 PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/performance-work-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_work_postgres.py -k explicit_decline_seeks_next -v -x --tb=short --no-showlocals --junitxml=build/28-requester.xml
' > build/28-requester.log 2>&1
