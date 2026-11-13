#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_APPROVED_ACTION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_approved_action_postgres.py::test_approved_resume_publishes_committed_consumption_without_repeating_effect \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-approved-resume-retry-green.xml \
  > /tmp/31-approved-resume-retry-green.log 2>&1
