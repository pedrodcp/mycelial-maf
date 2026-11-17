#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACCOUNTING_RECEIPTS_INTEGRATION=1
export MYCELIAL_RECOVERY_ACCOUNTING_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_accounting_receipts_postgres.py \
  tests/integration/test_recovery_accounting_postgres.py::test_elapsed_unclaimed_allocation_closes_slot_without_refunding_spent_unit \
  -v --tb=short --no-showlocals --junitxml=/tmp/31-allocation-closure-receipt-cohort.xml \
  > /tmp/31-allocation-closure-receipt-cohort.log 2>&1
