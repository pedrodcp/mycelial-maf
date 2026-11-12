#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-retention-compat:local
export MYCELIAL_RETENTION_INTEGRATION=1 MYCELIAL_BROKER_INTEGRATION=1 MYCELIAL_PLANNING_INTEGRATION=1 MYCELIAL_OUTCOMES_INTEGRATION=1 MYCELIAL_KNOWLEDGE_INTEGRATION=1 MYCELIAL_STANDING_INTEGRATION=1 MYCELIAL_WORK_INTEGRATION=1 MYCELIAL_DELIVERY_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_broker_postgres.py::test_durable_intent_single_claim_and_lost_reply_never_repeat_effect -v -s -x --tb=short --no-showlocals --junitxml=/tmp/29-broker-diagnostic.xml
' > /tmp/29-broker-diagnostic.log 2>&1
