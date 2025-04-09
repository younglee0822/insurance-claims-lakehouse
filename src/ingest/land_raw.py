#!/usr/bin/env python3
"""Ingest multi-source claims/policy data into the raw landing zone (local + S3)."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from common.logging_utils import get_logger  # noqa: E402
from common.s3_utils import ensure_bucket, upload_file  # noqa: E402
from common.watermark import get_watermark, set_watermark  # noqa: E402


SOURCES = {
    "policies_csv": "data/sample/policies.csv",
    "claims_api": "data/sample/claims_api.json",
    "payments_sql": "data/sample/claim_payments.csv",
}


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Land raw insurance sources")
    p.add_argument("--raw-dir", default=os.getenv("RAW_DIR", str(ROOT / "data" / "raw")))
    p.add_argument("--bucket", default=os.getenv("RAW_BUCKET", "insurance-claims-raw"))
    p.add_argument("--upload-s3", action="store_true", default=os.getenv("UPLOAD_S3", "false").lower() == "true")
    p.add_argument("--log-dir", default=os.getenv("LOG_DIR", str(ROOT / "data" / "reports")))
    return p.parse_args()


def land_file(src: Path, dest_dir: Path, source_name: str, run_id: str, log) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = dest_dir / f"{source_name}_{stamp}{src.suffix}"
    shutil.copy2(src, dest)
    meta = {
        "source": source_name,
        "run_id": run_id,
        "landed_at": datetime.now(timezone.utc).isoformat(),
        "source_file": src.name,
        "bytes": dest.stat().st_size,
        "watermark_before": get_watermark(source_name),
    }
    (dest.with_suffix(dest.suffix + ".meta.json")).write_text(json.dumps(meta, indent=2), encoding="utf-8")
    log.info("landed %s → %s (%s bytes)", source_name, dest, meta["bytes"])
    return dest


def main() -> int:
    args = parse_args()
    log = get_logger("ingest_raw", args.log_dir)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    raw_root = Path(args.raw_dir)

    landed = []
    for source_name, rel in SOURCES.items():
        src = ROOT / rel
        if not src.exists():
            raise FileNotFoundError(src)
        dest = land_file(src, raw_root / source_name, source_name, run_id, log)
        landed.append((source_name, dest))
        set_watermark(source_name, run_id)

    if args.upload_s3:
        ensure_bucket(args.bucket)
        for source_name, dest in landed:
            key = f"raw/{source_name}/year={datetime.now(timezone.utc):%Y}/month={datetime.now(timezone.utc):%m}/day={datetime.now(timezone.utc):%d}/{dest.name}"
            uri = upload_file(dest, args.bucket, key)
            log.info("uploaded %s", uri)

    manifest = {
        "run_id": run_id,
        "files": [{"source": s, "path": str(p)} for s, p in landed],
    }
    manifest_path = Path(args.log_dir) / f"ingest_manifest_{run_id}.json"
    Path(args.log_dir).mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info("ingest complete manifest=%s", manifest_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
