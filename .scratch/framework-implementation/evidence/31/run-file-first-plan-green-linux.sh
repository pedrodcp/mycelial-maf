#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_RECOVERY_FILE_COLLECTION_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_recovery_file_collection_postgres.py::test_file_first_plan_survives_kill_before_staging_sql_commit_and_copy \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-file-first-plan-green.xml \
  > /tmp/31-file-first-plan-green.log 2>&1
