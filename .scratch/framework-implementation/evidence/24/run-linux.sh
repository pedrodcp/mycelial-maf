#!/bin/bash
set -euo pipefail
umask 027
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/outcomes"
.venv/bin/python -m uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline > build/24-install.log 2>&1
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-outcomes-compat:local")' > build/24-image.log 2>&1
export MYCELIAL_STANDING_INTEGRATION=1 MYCELIAL_SERVICE_IMAGE=mycelial-outcomes-compat:local
.venv/bin/python .scratch/framework-implementation/evidence/22/run-pytest.py tests/integration/test_standing_goals_postgres.py tests/integration/test_standing_allocations.py -v -x --tb=short --no-showlocals --junitxml=build/24-standing.xml > build/24-standing.log 2>&1
