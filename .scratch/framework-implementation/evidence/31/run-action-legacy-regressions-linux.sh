#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
export MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local
export MYCELIAL_BROKER_INTEGRATION=1 MYCELIAL_APPROVAL_INTEGRATION=1
.venv/bin/python -m pytest \
  tests/integration/test_broker_postgres.py::test_durable_intent_single_claim_and_lost_reply_never_repeat_effect \
  tests/integration/test_broker_postgres.py::test_overlapping_submissions_share_one_durable_action_and_one_effect \
  tests/integration/test_broker_postgres.py::test_live_authority_withdrawal_after_claim_stops_http_dispatch \
  tests/integration/test_broker_postgres.py::test_after_effect_crash_retains_a_non_reclaimable_unknown_claim \
  tests/integration/test_approvals_postgres.py::test_owner_grant_is_separate_and_exact_broker_resume_consumes_once \
  tests/integration/test_approvals_postgres.py::test_concurrent_resume_consumes_one_grant_and_sends_once \
  tests/integration/test_approvals_postgres.py::test_lost_response_and_new_broker_never_refund_consumed_authority \
  -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-action-legacy-regressions.xml \
  > /tmp/31-action-legacy-regressions.log 2>&1
