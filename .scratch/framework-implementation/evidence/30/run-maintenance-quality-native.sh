#!/bin/bash
set -euo pipefail
umask 027
export UV_CACHE_DIR="${1:?Supply the existing frozen offline uv cache path}"
export PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=/private/tmp/30-maintenance-native.xml'
.venv/bin/python -m uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline > /private/tmp/30-maintenance-native-install.log 2>&1
.venv/bin/python tools/check.py > /private/tmp/30-maintenance-native.log 2>&1
.venv/bin/python -m uv build --wheel --no-build-isolation --offline --out-dir /private/tmp/30-maintenance-native-dist > /private/tmp/30-maintenance-native-build.log 2>&1
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py > /private/tmp/30-maintenance-native-manifest.json
