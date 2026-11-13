#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_COLLECTION_INTEGRATION=1
.venv/bin/python -m pytest tests/integration/test_recovery_collection_postgres.py::test_first_collection_plan_survives_crash_before_sql_commit_and_retry \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-first-collection-plan-green.xml \
  > /tmp/31-first-collection-plan-green.log 2>&1
