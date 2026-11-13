#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_DELETION_INTEGRATION=1
.venv/bin/python -m pytest tests/integration/test_recovery_deletion_postgres.py::test_stopped_custodian_cannot_delay_required_inline_payload_removal \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-stalled-custody-cleanup-red.xml \
  > /tmp/31-stalled-custody-cleanup-red.log 2>&1
