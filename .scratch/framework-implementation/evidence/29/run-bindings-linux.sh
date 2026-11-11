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
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_broker_postgres.py tests/integration/test_planning_postgres.py tests/integration/test_goal_outcomes_postgres.py tests/integration/test_knowledge_postgres.py::test_missing_and_ambiguous_knowledge_block_real_planning tests/integration/test_planning_work.py tests/integration/test_standing_allocations.py tests/integration/test_delivery_postgres.py::test_peer_envelope_receipt_binding_and_owner_read tests/integration/test_work_postgres.py::test_discovered_exact_contract_acceptance_is_durable_and_waits_without_input tests/integration/test_work_postgres.py::test_lost_delivery_reply_and_provider_restart_preserve_one_accepted_task -v -x --tb=short --no-showlocals --junitxml=/tmp/29-bindings.xml
' > /tmp/29-bindings.log 2>&1
