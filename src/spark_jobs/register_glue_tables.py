#!/usr/bin/env python3
"""Register curated datasets in Glue Data Catalog (AWS) or emit local catalog JSON."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from common.logging_utils import get_logger  # noqa: E402

TABLES = [
    {
        "name": "fact_claims",
        "location_suffix": "fact_claims",
        "partition_keys": ["year", "month", "day"],
        "description": "Curated insurance claims fact with masked PII and paid amounts",
    },
    {
        "name": "dim_policies",
        "location_suffix": "dim_policies",
        "partition_keys": ["year", "month", "day"],
        "description": "Curated policy dimension with mid-year update dedupe",
    },
    {
        "name": "fact_payments",
        "location_suffix": "fact_payments",
        "partition_keys": ["year", "month", "day"],
        "description": "Claim payment events",
    },
]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--database", default=os.getenv("GLUE_DATABASE", "insurance_claims_db"))
    p.add_argument("--curated-s3", default=os.getenv("CURATED_S3", "s3://insurance-claims-curated/curated"))
    p.add_argument("--report-dir", default=os.getenv("REPORT_DIR", str(ROOT / "data" / "reports")))
    p.add_argument("--apply-aws", action="store_true", default=os.getenv("APPLY_GLUE", "false").lower() == "true")
    return p.parse_args()


def build_catalog(database: str, curated_s3: str) -> dict:
    return {
        "database": database,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "tables": [
            {
                **t,
                "location": f"{curated_s3.rstrip('/')}/{t['location_suffix']}/",
                "format": "parquet",
            }
            for t in TABLES
        ],
    }


def apply_glue(catalog: dict, log) -> None:
    import boto3

    glue = boto3.client("glue", endpoint_url=os.getenv("AWS_ENDPOINT_URL") or None)
    db = catalog["database"]
    try:
        glue.get_database(Name=db)
    except glue.exceptions.EntityNotFoundException:
        glue.create_database(DatabaseInput={"Name": db, "Description": "Insurance claims lakehouse"})
        log.info("created glue database %s", db)

    for table in catalog["tables"]:
        storage = {
            "Columns": [
                {"Name": "placeholder", "Type": "string", "Comment": "schema inferred by crawler/athena"},
            ],
            "Location": table["location"],
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
            },
        }
        partitions = [{"Name": k, "Type": "int"} for k in table["partition_keys"]]
        body = {
            "Name": table["name"],
            "Description": table["description"],
            "StorageDescriptor": storage,
            "PartitionKeys": partitions,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "parquet", "projection.enabled": "false"},
        }
        try:
            glue.get_table(DatabaseName=db, Name=table["name"])
            glue.update_table(DatabaseName=db, TableInput=body)
            log.info("updated glue table %s.%s", db, table["name"])
        except glue.exceptions.EntityNotFoundException:
            glue.create_table(DatabaseName=db, TableInput=body)
            log.info("created glue table %s.%s", db, table["name"])


def main() -> int:
    args = parse_args()
    log = get_logger("register_glue_tables", args.report_dir)
    catalog = build_catalog(args.database, args.curated_s3)
    out = Path(args.report_dir) / "glue_catalog.json"
    Path(args.report_dir).mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(catalog, indent=2), encoding="utf-8")
    log.info("wrote local catalog stub %s", out)
    if args.apply_aws:
        apply_glue(catalog, log)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
