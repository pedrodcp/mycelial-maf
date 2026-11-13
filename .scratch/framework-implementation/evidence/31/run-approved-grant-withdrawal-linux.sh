#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_APPROVED_ACTION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_approved_action_postgres.py::test_withdrawn_grant_between_intent_and_claim_cannot_be_consumed \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-approved-grant-withdrawal.xml \
  > /tmp/31-approved-grant-withdrawal.log 2>&1
