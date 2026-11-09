#!/bin/bash
set -euo pipefail
umask 027
. "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/cancellation"
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-cancellation-compat:local")'
PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=build/linux-quality-results.xml' .venv/bin/python tools/check.py >build/linux-quality.txt 2>&1
uv build --no-build-isolation >build/linux-build.txt 2>&1
.venv/bin/python /tmp/mycelial17-regressions.py
