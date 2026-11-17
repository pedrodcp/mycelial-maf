#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_ACTION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_action_postgres.py::test_action_publication_retry_preserves_uncertain_claim_without_sending \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-action-publication-retry-green.xml \
  > /tmp/31-action-publication-retry-green.log 2>&1
