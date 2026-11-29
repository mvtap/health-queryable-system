#!/usr/bin/env bash
# Regenerates the table definitions and the curation job from the data contract (needs only Docker).
# The contract test fails if the generated files are out of date.
set -euo pipefail
cd "$(dirname "$0")/.."
docker run --rm -v "$PWD":/w -w /w python:3.12-slim sh -c "pip install -q pyyaml 2>&1 | grep -v WARNING || true; python contracts/generate.py"
