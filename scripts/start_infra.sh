#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
docker compose up -d localstack postgres
echo "LocalStack http://localhost:4566  Postgres localhost:5434"
