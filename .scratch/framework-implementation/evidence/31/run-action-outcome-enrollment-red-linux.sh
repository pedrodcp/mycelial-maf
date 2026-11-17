#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACTION_OUTCOME_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_action_outcome_postgres.py::test_legacy_receipt_cannot_commit_after_concurrent_source_enrollment \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-action-outcome-enrollment-red.xml \
  > /tmp/31-action-outcome-enrollment-red.log 2>&1
