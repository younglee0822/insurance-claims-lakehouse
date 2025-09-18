#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

mkdir -p data/raw data/curated data/reject data/reports

RUN_IN_DOCKER="${RUN_IN_DOCKER:-true}"

run_local() {
  export PYTHONPATH="$ROOT/src:${PYTHONPATH:-}"
  export RAW_DIR="$ROOT/data/raw"
  export CURATED_DIR="$ROOT/data/curated"
  export REJECT_DIR="$ROOT/data/reject"
  export REPORT_DIR="$ROOT/data/reports"
  python3 src/ingest/land_raw.py
  python3 src/spark_jobs/curate_claims.py
  python3 src/spark_jobs/register_glue_tables.py
}

run_docker() {
  docker run --rm \
    -v "$ROOT:/opt/lakehouse" \
    -w /opt/lakehouse \
    -e PYTHONPATH=/opt/lakehouse/src \
    -e RAW_DIR=/opt/lakehouse/data/raw \
    -e CURATED_DIR=/opt/lakehouse/data/curated \
    -e REJECT_DIR=/opt/lakehouse/data/reject \
    -e REPORT_DIR=/opt/lakehouse/data/reports \
    -e 'SPARK_MASTER=local[*]' \
    --user root \
    apache/spark:3.5.1 \
    bash -lc '
      set -euo pipefail
      export PYTHONPATH="/opt/spark/python:/opt/lakehouse/src:${PYTHONPATH:-}"
      for z in /opt/spark/python/lib/py4j-*-src.zip; do export PYTHONPATH="$z:$PYTHONPATH"; done
      python3 src/ingest/land_raw.py
      python3 src/spark_jobs/curate_claims.py
      python3 src/spark_jobs/register_glue_tables.py
    '
}

if [[ "$RUN_IN_DOCKER" == "true" ]]; then
  run_docker
else
  run_local
fi

echo "Pipeline finished. See data/curated, data/reject, data/reports"
