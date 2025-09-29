# Insurance Claims Lakehouse Pipeline

AWS-style lakehouse for messy insurance **claims + policies + payments**: multi-source ingest → S3 raw → Spark/Glue transform → curated Parquet (year/month/day) → Glue Catalog → Athena/Snowflake analytics, with DQ rejects and PII masking.

## Architecture

```text
┌──────────────┐  ┌─────────────┐  ┌──────────────┐
│ CSV policies │  │ Claims API  │  │ SQL payments │
└──────┬───────┘  └──────┬──────┘  └──────┬───────┘
       │                 │                 │
       └────────────┬────┴─────────────────┘
                    ▼
            S3 raw landing zone
         (year/month/day prefixes)
                    │
         Lambda schedule / S3 event
                    ▼
         AWS Glue / PySpark job
     schema + dedupe + PII mask + DQ
                    │
        ┌───────────┴───────────┐
        ▼                       ▼
 S3 curated parquet        Reject zone
 (partitioned y/m/d)      (bad records)
        │
        ▼
  Glue Data Catalog ──► Athena / Snowflake
```

## Folder structure

```text
insurance-claims-lakehouse/
├── data/sample/              messy source extracts + dictionary
├── src/
│   ├── ingest/land_raw.py    multi-source landing + watermarks
│   ├── spark_jobs/
│   │   ├── curate_claims.py  Spark transform / DQ / partitions
│   │   └── register_glue_tables.py
│   ├── common/               S3, PII, logging, watermarks
│   └── lambda/orchestrator.py
├── glue/curate_claims_glue.py
├── infra/terraform/          S3, Glue, Lambda, EventBridge
├── sql/athena|snowflake/     business queries
├── docs/                     data dictionary + architecture
└── scripts/run_pipeline.sh
```

## Production-style features

- Incremental ingest with **watermarks** (`data/reports/watermarks.json`)
- Schema enforcement + safe casting (strings → dates/numbers)
- Missing-value handling + flexible date normalization
- **PII masking** (SSN, email, phone)
- DQ report + **reject tables** for bad records
- Cost-aware **year/month/day** partitioning on curated Parquet
- Glue catalog registration + Athena loss-ratio queries

## Quick start (local Spark)

```bash
chmod +x scripts/*.sh
# needs Docker with apache/spark:3.5.1 available
./scripts/run_pipeline.sh
```

Optional LocalStack / Postgres:

```bash
docker compose up -d localstack postgres
UPLOAD_S3=true AWS_ENDPOINT_URL=http://localhost:4566 ./scripts/run_pipeline.sh
```

## Business query example

```sql
SELECT state, COUNT(*) AS claim_count, ROUND(SUM(claim_amount), 2) AS incurred
FROM fact_claims
GROUP BY state
ORDER BY claim_count DESC;
```

See `sql/athena/business_queries.sql` for loss ratio and late-report queries.

## AWS deploy sketch

```bash
cd infra/terraform
terraform init && terraform apply
# upload glue/curate_claims_glue.py to curated bucket /scripts
# package src/lambda as lambda.zip → build/lambda.zip
```
