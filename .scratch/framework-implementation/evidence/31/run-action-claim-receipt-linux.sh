#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACTION_RECEIPTS_INTEGRATION=1
.venv/bin/python -m pytest tests/integration/test_recovery_action_receipts_postgres.py \
  -v --tb=short --no-showlocals --junitxml=/tmp/31-action-claim-receipt-green.xml \
  > /tmp/31-action-claim-receipt-green.log 2>&1
