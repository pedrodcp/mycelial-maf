#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/reassessment"
export DOCKER_CONTEXT=default MYCELIAL_SERVICE_IMAGE=mycelial-reassessment-compat:local
export MYCELIAL_REASSESSMENT_INTEGRATION=1 MYCELIAL_PLANNING_INTEGRATION=1
mkdir -p build
.venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_reassessment_postgres.py -v -x --tb=short --no-showlocals --junitxml=build/22-reassessment.xml
