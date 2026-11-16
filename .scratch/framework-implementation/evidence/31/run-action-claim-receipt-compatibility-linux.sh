#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACTION_INTEGRATION=1
export MYCELIAL_RECOVERY_APPROVED_ACTION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_action_postgres.py::test_action_claim_is_independently_durable_before_destination_effect \
  tests/integration/test_recovery_approved_action_postgres.py::test_owner_grant_consumption_and_claim_have_custody_before_effect \
  -v --tb=short --no-showlocals --junitxml=/tmp/31-action-claim-receipt-compatibility.xml \
  > /tmp/31-action-claim-receipt-compatibility.log 2>&1
