#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACCOUNTING_RECEIPTS_INTEGRATION=1
.venv/bin/python -m pytest tests/integration/test_recovery_accounting_receipts_postgres.py \
  -v --tb=short --no-showlocals --junitxml=/tmp/31-accounting-receipts-green.xml \
  > /tmp/31-accounting-receipts-green.log 2>&1
