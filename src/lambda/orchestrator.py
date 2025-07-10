"""
AWS Lambda entrypoint for scheduled / S3-triggered lakehouse runs.

In AWS this would invoke Glue jobs. Locally it shells out to the same Python stages.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path


def _run(cmd: list[str]) -> None:
    print("running:", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


def handler(event, context):  # noqa: ANN001, ANN201
    """Lambda handler. Event may include source='schedule'|'s3'."""
    project_root = Path(os.getenv("PROJECT_ROOT", "/var/task"))
    python = os.getenv("BATCH_PYTHON", sys.executable)
    mode = (event or {}).get("source", "schedule")

    print(json.dumps({"message": "lakehouse_run_started", "mode": mode}))

    _run([python, str(project_root / "src" / "ingest" / "land_raw.py")])
    _run([python, str(project_root / "src" / "spark_jobs" / "curate_claims.py")])

    # Optional Glue catalog sync placeholder
    sync = project_root / "src" / "spark_jobs" / "register_glue_tables.py"
    if sync.exists():
        _run([python, str(sync)])

    return {"statusCode": 200, "body": json.dumps({"ok": True, "mode": mode})}


if __name__ == "__main__":
    print(handler({"source": "local"}, None))
