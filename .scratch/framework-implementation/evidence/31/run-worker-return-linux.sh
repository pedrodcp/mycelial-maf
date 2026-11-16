#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_WORKER_RETURN_INTEGRATION=1
case "${1:-all}" in
  all)
    .venv/bin/python -m pytest \
      tests/integration/test_recovery_worker_return_postgres.py::test_returned_worker_retains_pending_capacity_and_cannot_replay \
      -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-return-dispositions.xml \
      > /tmp/31-worker-return-dispositions.log 2>&1
    ;;
  resume)
    .venv/bin/python -m pytest \
      tests/integration/test_recovery_worker_return_postgres.py::test_returned_worker_retains_pending_capacity_and_cannot_replay \
      -k 'return_after_deadline or return_conflicting_use' \
      -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-return-dispositions-final.xml \
      > /tmp/31-worker-return-dispositions-final.log 2>&1
    ;;
  compatibility) ;;
  *) exit 2 ;;
esac
if [[ "${1:-all}" != compatibility ]]; then
    .venv/bin/python -m pytest \
      tests/integration/test_recovery_worker_return_postgres.py::test_return_publication_outage_blocks_acknowledgement_and_retries_original_hold \
      tests/integration/test_recovery_worker_return_postgres.py::test_return_source_cas_rechecks_owner_cancellation_before_reservation_transfer \
      tests/integration/test_recovery_worker_return_postgres.py::test_return_source_loss_keeps_one_pending_place_without_replay \
      -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-return-faults.xml \
      > /tmp/31-worker-return-faults.log 2>&1
fi
export MYCELIAL_RECOVERY_WORKER_STOP_INTEGRATION=1
export MYCELIAL_RECOVERY_INTEGRATION=1
export MYCELIAL_SCHEDULING_INTEGRATION=1
export MYCELIAL_WORKER_INTEGRATION=1
.venv/bin/python -m pytest \
  'tests/integration/test_recovery_worker_stop_postgres.py::test_worker_completion_retains_stop_and_capacity_release_before_acknowledgement[work_environment0]' \
  'tests/integration/test_recovery_postgres.py::test_checkpoint_continues_same_attempt_only_after_trusted_stop[60]' \
  'tests/integration/test_scheduling_postgres.py::test_admission_start_race_preserves_return_places_and_unknown_execution[60]' \
  -x -vv --tb=short --no-showlocals --junitxml=/tmp/31-worker-return-compatibility.xml \
  > /tmp/31-worker-return-compatibility.log 2>&1
export MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2
.venv/bin/python -m pytest \
  tests/integration/test_restore_disk_loss.py::test_disk_loss_restores_readonly_control_without_reusing_missing_latest_usage \
  -v -s --tb=short --no-showlocals --junitxml=/tmp/31-worker-return-disk-loss.xml \
  > /tmp/31-worker-return-disk-loss.log 2>&1
