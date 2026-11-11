#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/outcomes"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-outcomes-compat:local
export MYCELIAL_OUTCOMES_INTEGRATION=1 PYTHONUNBUFFERED=1
mkdir -p build
.venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_goal_outcomes_postgres.py -v -x --tb=short --no-showlocals --junitxml=build/23-outcomes.xml
