#!/usr/bin/env bash
# Writes the API specification to docs/api/openapi.json (readable without running anything).
# Run after changing the API; components/api/test.sh fails if the file is out of date.
set -euo pipefail
cd "$(dirname "$0")/.."
docker build -q -t hqs-api:0.1.0 components/api >/dev/null
docker run --rm hqs-api:0.1.0 python -W ignore -c \
  "import json; from app.main import app; print(json.dumps(app.openapi(), indent=2, sort_keys=True))" > docs/api/openapi.json
echo "wrote docs/api/openapi.json"
