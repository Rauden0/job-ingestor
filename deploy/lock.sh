#!/usr/bin/env bash
# Pins every dependency with its hash: requirements.lock for the image, requirements-dev.lock
# for CI. Run after changing pyproject.toml; UPGRADE=1 deploy/lock.sh moves to newer versions.
set -euo pipefail
cd "$(dirname "$0")/.."

common=(--generate-hashes --python-version 3.12 --python-platform x86_64-manylinux_2_28
    --no-emit-package job-ingestor --custom-compile-command deploy/lock.sh --quiet)
[[ -z ${UPGRADE:-} ]] || common+=(--upgrade)

uv pip compile pyproject.toml "${common[@]}" -o requirements.lock
uv pip compile pyproject.toml "${common[@]}" --extra dev -o requirements-dev.lock
