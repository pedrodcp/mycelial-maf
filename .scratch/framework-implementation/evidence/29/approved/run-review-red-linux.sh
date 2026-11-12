#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-retention-compat:local
export MYCELIAL_DELIVERY_INTEGRATION=1 MYCELIAL_RETENTION_INTEGRATION=1 MYCELIAL_VALIDATION_INTEGRATION=1 MYCELIAL_PERFORMANCE_INTEGRATION=1
export PYTHONUNBUFFERED=1
XDG_DATA_HOME=$(mktemp -d "$PWD/.runtime/retention-credentials.XXXXXX")
export XDG_DATA_HOME
dbus-run-session -- bash -e -c '
 .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
 .venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_retention_postgres.py::test_shorter_knowledge_policy_expires_observation_without_expiring_input_source[operator] tests/integration/test_performance_postgres.py::test_shorter_history_policy_hides_samples_without_refreshing_their_clocks[operator] tests/integration/test_retention_membership_postgres.py tests/integration/test_delivery_postgres.py::test_peer_envelope_receipt_binding_and_owner_read -v --tb=short --no-showlocals --junitxml=/tmp/29-review-red.xml
' > /tmp/29-review-red.log 2>&1
