#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_WORKER_LAUNCH_INTEGRATION=1
case "${1:-all}" in
  all)
    .venv/bin/python -m pytest \
      tests/integration/test_recovery_worker_launch_postgres.py \
      -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-launch-boundaries.xml \
      > /tmp/31-worker-launch-boundaries.log 2>&1
    ;;
  compatibility) ;;
  *) exit 2 ;;
esac

export MYCELIAL_WORKER_INTEGRATION=1
export MYCELIAL_RECOVERY_APPROVED_ACCEPTANCE_INTEGRATION=1
.venv/bin/python -m pytest \
  'tests/integration/test_workers_postgres.py::test_activated_worker_completes_and_owner_result_survives_restart[echo-60]' \
  'tests/integration/test_workers_postgres.py::test_runtime_loss_retains_interrupted_work_without_relaunch[60]' \
  'tests/integration/test_recovery_approved_acceptance_postgres.py::test_owner_approval_consumption_and_task_acceptance_share_independent_custody[work_environment0]' \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-launch-compatibility.xml \
  > /tmp/31-worker-launch-compatibility.log 2>&1

export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
.venv/bin/python -m pytest \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -v -s --tb=short --no-showlocals --junitxml=/tmp/31-worker-launch-disk-loss.xml \
  > /tmp/31-worker-launch-disk-loss.log 2>&1
