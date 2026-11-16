#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_WORKER_SESSION_INTEGRATION=1
case "${1:-all}" in
  all)
    .venv/bin/python -m pytest \
      tests/integration/test_recovery_worker_session_postgres.py \
      -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-session-boundaries.xml \
      > /tmp/31-worker-session-boundaries.log 2>&1
    ;;
  compatibility) ;;
  *) exit 2 ;;
esac

export MYCELIAL_WORKER_INTEGRATION=1
export MYCELIAL_RECOVERY_WORKER_LAUNCH_INTEGRATION=1
.venv/bin/python -m pytest \
  'tests/integration/test_workers_postgres.py::test_session_replacement_and_duplicate_launch_are_fenced[60]' \
  'tests/integration/test_recovery_worker_launch_postgres.py::test_first_worker_launch_retains_job_session_and_capacity_before_execution[work_environment0]' \
  'tests/integration/test_recovery_worker_launch_postgres.py::test_worker_launch_barrier_and_source_loss_never_replay_execution[before_terminal-work_environment2]' \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-session-compatibility.xml \
  > /tmp/31-worker-session-compatibility.log 2>&1

export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
.venv/bin/python -m pytest \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -v -s --tb=short --no-showlocals --junitxml=/tmp/31-worker-session-disk-loss.xml \
  > /tmp/31-worker-session-disk-loss.log 2>&1
