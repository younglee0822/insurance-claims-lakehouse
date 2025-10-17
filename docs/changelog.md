# Changelog

- 2025-01-16: chore: scaffold insurance claims lakehouse repo
- 2025-01-22: feat(data): add messy policies claims and payments samples
- 2025-02-03: docs: add data dictionary for source extracts
- 2025-02-24: feat(common): add logging s3 watermark and pii helpers
- 2025-04-09: feat(ingest): land multi-source raw files with watermarks
- 2025-04-21: feat(spark): curate claims with schema enforcement and rejects
- 2025-05-15: feat(spark): mask pii and partition curated parquet by day
- 2025-05-26: feat(dq): emit quality report with null and duplicate metrics
- 2025-05-27: feat(glue): add glue etl script for aws job runs
- 2025-06-17: feat(catalog): register curated tables in glue catalog stub
- 2025-07-10: feat(lambda): add orchestrator for schedule and s3 triggers
- 2025-07-15: feat(infra): terraform s3 glue lambda and eventbridge
- 2025-08-26: feat(sql): add athena and snowflake business queries
- 2025-09-12: chore: add localstack compose and pipeline config
- 2025-09-18: chore: add local run scripts
- 2025-09-29: docs: write architecture readme and portfolio notes
- 2025-10-13: refactor(spark): strengthen referential reject for orphan policies
- 2025-10-17: feat(ingest): support optional s3 upload of raw lands
