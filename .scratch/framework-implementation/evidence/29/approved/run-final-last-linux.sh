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
 .venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_cancellation_postgres.py::test_input_and_capacity_waits_expire_under_original_deadline tests/integration/test_work_retention_postgres.py::test_result_clock_survives_restart_and_expiry_preserves_task_history tests/integration/test_work_retention_postgres.py::test_checkpoint_expiry_blocks_continuation_without_reopening_or_replay tests/integration/test_validation_postgres.py::test_shorter_source_policy_blocks_private_validation_journal_read tests/integration/test_retention_membership_postgres.py tests/integration/test_retention_postgres.py tests/integration/test_performance_postgres.py::test_shorter_history_policy_hides_samples_without_refreshing_their_clocks tests/integration/test_performance_postgres.py::test_original_operator_history_ceiling_survives_raise_without_recreating_sample tests/integration/test_delivery_postgres.py::test_peer_envelope_receipt_binding_and_owner_read -v -s -x --tb=short --no-showlocals --junitxml=/tmp/29-approved-final-last.xml
' > /tmp/29-approved-final-last.log 2>&1
