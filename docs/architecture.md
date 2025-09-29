# Architecture notes

## Zones
- **Raw**: immutable landed files from API/CSV/SQL extracts
- **Reject**: records failing schema/business rules or orphan FKs
- **Curated**: analytics-ready Parquet partitioned by `year/month/day`

## Orchestration
- Nightly EventBridge rule → Lambda orchestrator
- Optional S3 `ObjectCreated` on raw prefix to trigger late-arriving claims

## Reliability knobs
- Watermark file per source for incremental detection
- Reject sinks keep bad data for adjuster / ops review
- DQ JSON report with passed/failed, nulls, duplicates
