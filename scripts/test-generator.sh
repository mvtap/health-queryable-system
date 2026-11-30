#!/usr/bin/env bash
# Runs the generator and data-contract test in a container (the test needs pyyaml and jsonschema; nothing is installed on the host).
set -euo pipefail
cd "$(dirname "$0")/.."
docker run --rm -v "$PWD":/w -w /w python:3.12-slim sh -c "pip install -q pyyaml jsonschema 2>&1 | grep -v -i 'warning\|notice' || true; python generator/test_generate.py"
