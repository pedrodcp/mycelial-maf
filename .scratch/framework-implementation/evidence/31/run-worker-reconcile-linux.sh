#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_WORKER_RECONCILE_INTEGRATION=1
if [[ "${1:-all}" == all ]]; then
  .venv/bin/python -m pytest tests/integration/test_recovery_worker_reconcile_postgres.py \
    -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-reconcile-boundaries.xml \
    > /tmp/31-worker-reconcile-boundaries.log 2>&1
elif [[ "$1" != compatibility ]]; then
  exit 2
fi
export MYCELIAL_RECOVERY_WORKER_RETURN_INTEGRATION=1
export MYCELIAL_RECOVERY_INTEGRATION=1
export MYCELIAL_CANCELLATION_INTEGRATION=1
export MYCELIAL_WORKER_INTEGRATION=1
.venv/bin/python -m pytest \
  'tests/integration/test_recovery_worker_return_postgres.py::test_returned_worker_retains_pending_capacity_and_cannot_replay[return_pending-work_environment0]' \
  'tests/integration/test_recovery_postgres.py::test_restart_reconciles_original_job_and_rejects_corrupt_or_missing_checkpoint[60]' \
  'tests/integration/test_cancellation_postgres.py::test_cancel_fences_queued_launch_and_unknown_stop_retains_capacity[60]' \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-reconcile-compatibility.xml \
  > /tmp/31-worker-reconcile-compatibility.log 2>&1
export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
.venv/bin/python -m pytest \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -v -s --tb=short --no-showlocals --junitxml=/tmp/31-worker-reconcile-disk-loss.xml \
  > /tmp/31-worker-reconcile-disk-loss.log 2>&1
