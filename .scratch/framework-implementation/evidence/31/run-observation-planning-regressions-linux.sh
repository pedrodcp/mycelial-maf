#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_PLANNING_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_planning_postgres.py::test_abandoned_never_sent_steps_release_shared_capacity_without_budget_refunds \
  tests/integration/test_planning_work.py::test_plan_dispatch_rechecks_authority_and_requires_requester_validation \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-observation-planning-regressions.xml \
  > /tmp/31-observation-planning-regressions.log 2>&1
