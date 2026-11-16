#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACCEPTED_RECONCILIATION_INTEGRATION=1
export MYCELIAL_RECOVERY_RECONCILIATION_INTEGRATION=1
export MYCELIAL_WORKER_INTEGRATION=1
export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
.venv/bin/python -m pytest \
  tests/integration/test_recovery_accepted_reconciliation_postgres.py \
  'tests/integration/test_workers_postgres.py::test_worker_action_uses_durable_broker_with_current_session[work_environment1]' \
  tests/integration/test_recovery_allocation_reconciliation_postgres.py \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-task-lifecycle-final.xml \
  > /tmp/31-task-lifecycle-final.log 2>&1
# Retain the drill's measured RPO/RTO printout separately from pytest capture.
.venv/bin/python -m pytest \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -v -s --tb=short --no-showlocals --junitxml=/tmp/31-task-lifecycle-disk-loss-metrics.xml \
  > /tmp/31-task-lifecycle-disk-loss-metrics.log 2>&1
