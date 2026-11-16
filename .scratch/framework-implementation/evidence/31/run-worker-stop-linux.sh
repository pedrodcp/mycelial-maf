#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_WORKER_STOP_INTEGRATION=1
if [[ "${1:-all}" == all ]]; then
  .venv/bin/python -m pytest \
    tests/integration/test_recovery_worker_stop_postgres.py::test_pending_stop_publication_blocks_completion_and_capacity_reuse \
    -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-stop-command-green-retry.xml \
    > /tmp/31-worker-stop-command-green-retry.log 2>&1
  .venv/bin/python -m pytest \
    tests/integration/test_recovery_worker_stop_postgres.py::test_worker_completion_retains_stop_and_capacity_release_before_acknowledgement \
    tests/integration/test_recovery_worker_stop_postgres.py::test_source_loss_republishes_original_stop_without_reexecution_or_double_release \
    -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-stop-source-loss.xml \
    > /tmp/31-worker-stop-source-loss.log 2>&1
elif [[ "$1" != compatibility ]]; then
  exit 2
fi
export MYCELIAL_WORKER_INTEGRATION=1
export MYCELIAL_CANCELLATION_INTEGRATION=1
.venv/bin/python -m pytest \
  'tests/integration/test_workers_postgres.py::test_activated_worker_completes_and_owner_result_survives_restart[echo-60]' \
  'tests/integration/test_cancellation_postgres.py::test_owner_pending_cancel_is_revision_bound_and_never_reopens[60]' \
  'tests/integration/test_cancellation_postgres.py::test_running_cancel_and_late_completion_cannot_override_stop[60]' \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-stop-compatibility.xml \
  > /tmp/31-worker-stop-compatibility.log 2>&1
export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
.venv/bin/python -m pytest \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -v -s --tb=short --no-showlocals --junitxml=/tmp/31-worker-stop-disk-loss.xml \
  > /tmp/31-worker-stop-disk-loss.log 2>&1
