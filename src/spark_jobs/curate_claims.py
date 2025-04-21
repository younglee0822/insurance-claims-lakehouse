#!/usr/bin/env python3
"""
Glue/PySpark-style transform:
raw claims + policies + payments → curated parquet (partitioned year/month/day)
with schema enforcement, PII masking, rejects, and DQ report.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from common.logging_utils import get_logger  # noqa: E402
from common.pii import mask_email, mask_phone, mask_ssn  # noqa: E402


def get_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--raw-dir", default=os.getenv("RAW_DIR", str(ROOT / "data" / "raw")))
    p.add_argument("--curated-dir", default=os.getenv("CURATED_DIR", str(ROOT / "data" / "curated")))
    p.add_argument("--reject-dir", default=os.getenv("REJECT_DIR", str(ROOT / "data" / "reject")))
    p.add_argument("--report-dir", default=os.getenv("REPORT_DIR", str(ROOT / "data" / "reports")))
    return p.parse_args()


def latest_file(folder: Path, suffixes: tuple[str, ...]) -> Path:
    files = [p for p in folder.glob("*") if p.suffix in suffixes and ".meta." not in p.name]
    if not files:
        raise FileNotFoundError(f"no files in {folder}")
    return sorted(files, key=lambda p: p.stat().st_mtime)[-1]


def parse_flexible_date(col):
    return F.coalesce(
        F.to_date(col),
        F.to_date(col, "MM/dd/yyyy"),
        F.to_date(col, "dd/MM/yyyy"),
        F.to_date(col, "dd-MM-yyyy"),
        F.to_date(col, "MM-dd-yyyy"),
    )


def parse_flexible_ts(col):
    return F.coalesce(
        F.to_timestamp(col),
        F.to_timestamp(col, "MM-dd-yyyy HH:mm"),
        F.to_timestamp(col, "dd/MM/yyyy HH:mm"),
        F.to_timestamp(F.to_date(col)),
    )


def normalize_id(col):
    return F.upper(F.trim(col))


def load_policies(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.option("header", True).option("inferSchema", False).csv(str(path))


def load_payments(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.option("header", True).option("inferSchema", False).csv(str(path))


def load_claims(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.option("multiLine", True).json(str(path))


def transform_policies(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = (
        df.withColumn("policy_id", normalize_id("policy_id"))
        .withColumn("customer_id", normalize_id("customer_id"))
        .withColumn("policy_type", F.lower(F.trim("policy_type")))
        .withColumn("state", F.upper(F.trim("state")))
        .withColumn("effective_date", parse_flexible_date("effective_date"))
        .withColumn("expiration_date", parse_flexible_date("expiration_date"))
        .withColumn("premium_amount", F.col("premium_amount").cast("double"))
        .withColumn("updated_at", parse_flexible_ts("updated_at"))
        .withColumn("email_masked", F.udf(mask_email, T.StringType())("email"))
        .withColumn("ssn_masked", F.udf(mask_ssn, T.StringType())("ssn"))
        .drop("email", "ssn")
    )
    good = typed.filter(
        F.col("policy_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("policy_type").isin("auto", "home", "life", "health")
        & F.col("state").rlike(r"^[A-Z]{2}$")
        & F.col("effective_date").isNotNull()
        & F.col("expiration_date").isNotNull()
        & F.col("premium_amount").isNotNull()
        & (F.col("premium_amount") > 0)
    )
    # mid-year policy updates: keep latest by updated_at per policy_id
    w = Window.partitionBy("policy_id").orderBy(F.col("updated_at").desc_nulls_last())
    good = good.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
    bad = typed.join(good.select("policy_id"), on="policy_id", how="left_anti").withColumn(
        "reject_reason", F.lit("policy_schema_or_business_rule")
    )
    return good, bad


def transform_claims(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = (
        df.withColumn("claim_id", normalize_id("claim_id"))
        .withColumn("policy_id", normalize_id("policy_id"))
        .withColumn("claim_type", F.lower(F.trim("claim_type")))
        .withColumn("status", F.lower(F.trim("status")))
        .withColumn("loss_date", parse_flexible_date("loss_date"))
        .withColumn("reported_ts", parse_flexible_ts("reported_date"))
        .withColumn("claim_amount", F.col("claim_amount").cast("double"))
        .withColumn("member_phone_masked", F.udf(mask_phone, T.StringType())("member_phone"))
        .drop("member_phone", "reported_date")
    )
    # dedupe exact claim_id keeping latest reported_ts
    w = Window.partitionBy("claim_id").orderBy(F.col("reported_ts").desc_nulls_last())
    deduped = typed.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

    good = deduped.filter(
        F.col("claim_id").isNotNull()
        & F.col("policy_id").isNotNull()
        & F.col("claim_type").isin("collision", "theft", "fire", "water", "medical")
        & F.col("status").isin("open", "closed", "denied", "paid", "pending")
        & F.col("loss_date").isNotNull()
        & F.col("reported_ts").isNotNull()
        & F.col("claim_amount").isNotNull()
        & (F.col("claim_amount") >= 0)
    )
    bad = typed.join(good.select("claim_id"), on="claim_id", how="left_anti").withColumn(
        "reject_reason", F.lit("claim_schema_or_business_rule")
    )
    return good, bad


def transform_payments(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = (
        df.withColumn("payment_id", normalize_id("payment_id"))
        .withColumn("claim_id", normalize_id("claim_id"))
        .withColumn("payment_date", parse_flexible_date("payment_date"))
        .withColumn("paid_amount", F.col("paid_amount").cast("double"))
        .withColumn("payment_method", F.upper(F.trim("payment_method")))
    )
    good = typed.filter(
        F.col("payment_id").isNotNull()
        & F.col("claim_id").isNotNull()
        & F.col("payment_date").isNotNull()
        & F.col("paid_amount").isNotNull()
        & (F.col("paid_amount") >= 0)
    )
    bad = typed.join(good.select("payment_id"), on="payment_id", how="left_anti").withColumn(
        "reject_reason", F.lit("payment_schema_or_business_rule")
    )
    return good, bad


def add_partitions(df: DataFrame, ts_col: str) -> DataFrame:
    return (
        df.withColumn("year", F.year(F.col(ts_col)).cast("int"))
        .withColumn("month", F.month(F.col(ts_col)).cast("int"))
        .withColumn("day", F.dayofmonth(F.col(ts_col)).cast("int"))
    )


def write_curated(df: DataFrame, path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    (
        df.write.mode("overwrite")
        .partitionBy("year", "month", "day")
        .parquet(str(path))
    )


def dq_report(claims: DataFrame, policies: DataFrame, payments: DataFrame, rejects: dict) -> dict:
    claim_dupes = claims.groupBy("claim_id").count().filter(F.col("count") > 1).count()
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "counts": {
            "claims_curated": claims.count(),
            "policies_curated": policies.count(),
            "payments_curated": payments.count(),
            "claims_rejected": rejects["claims"],
            "policies_rejected": rejects["policies"],
            "payments_rejected": rejects["payments"],
        },
        "null_checks": {
            "claims_null_amount": claims.filter(F.col("claim_amount").isNull()).count(),
            "policies_null_premium": policies.filter(F.col("premium_amount").isNull()).count(),
        },
        "duplicates": {"claim_id_dupes_after_dedupe": claim_dupes},
        "passed": claim_dupes == 0,
    }


def main() -> int:
    args = parse_args()
    log = get_logger("curate_claims", args.report_dir)
    spark = get_spark("insurance-claims-curate")
    spark.sparkContext.setLogLevel("WARN")

    raw = Path(args.raw_dir)
    policies_raw = load_policies(spark, latest_file(raw / "policies_csv", (".csv",)))
    claims_raw = load_claims(spark, latest_file(raw / "claims_api", (".json",)))
    payments_raw = load_payments(spark, latest_file(raw / "payments_sql", (".csv",)))

    policies, pol_bad = transform_policies(policies_raw)
    claims, clm_bad = transform_claims(claims_raw)
    payments, pay_bad = transform_payments(payments_raw)

    # referential: claims must match a curated policy (else reject)
    claims_matched = claims.join(policies.select("policy_id"), on="policy_id", how="inner")
    claims_orphans = claims.join(policies.select("policy_id"), on="policy_id", how="left_anti").withColumn(
        "reject_reason", F.lit("orphan_policy_id")
    )
    clm_bad = clm_bad.unionByName(claims_orphans, allowMissingColumns=True)

    fact = (
        claims_matched.alias("c")
        .join(policies.alias("p"), on="policy_id", how="left")
        .join(
            payments.groupBy("claim_id").agg(F.sum("paid_amount").alias("total_paid")).alias("pay"),
            on="claim_id",
            how="left",
        )
        .select(
            F.col("c.claim_id"),
            F.col("c.policy_id"),
            F.col("c.claim_type"),
            F.col("c.status"),
            F.col("c.loss_date"),
            F.col("c.reported_ts"),
            F.col("c.claim_amount"),
            F.col("c.member_phone_masked"),
            F.col("p.policy_type"),
            F.col("p.state"),
            F.col("p.premium_amount"),
            F.col("p.ssn_masked"),
            F.col("p.email_masked"),
            F.coalesce(F.col("pay.total_paid"), F.lit(0.0)).alias("total_paid"),
            (F.col("c.claim_amount") / F.when(F.col("p.premium_amount") == 0, F.lit(None)).otherwise(F.col("p.premium_amount"))).alias("loss_ratio_proxy"),
        )
    )
    fact = add_partitions(fact, "reported_ts")
    policies_out = add_partitions(policies.withColumn("part_ts", F.coalesce("updated_at", F.to_timestamp("effective_date"))), "part_ts").drop("part_ts")
    payments_out = add_partitions(payments.withColumn("part_ts", F.to_timestamp("payment_date")), "part_ts").drop("part_ts")

    curated = Path(args.curated_dir)
    write_curated(fact, curated / "fact_claims")
    write_curated(policies_out, curated / "dim_policies")
    write_curated(payments_out, curated / "fact_payments")

    reject = Path(args.reject_dir)
    reject.mkdir(parents=True, exist_ok=True)
    clm_bad.write.mode("overwrite").json(str(reject / "claims"))
    pol_bad.write.mode("overwrite").json(str(reject / "policies"))
    pay_bad.write.mode("overwrite").json(str(reject / "payments"))

    report = dq_report(
        fact,
        policies_out,
        payments_out,
        {
            "claims": clm_bad.count(),
            "policies": pol_bad.count(),
            "payments": pay_bad.count(),
        },
    )
    report_path = Path(args.report_dir) / f"dq_report_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.json"
    Path(args.report_dir).mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    log.info("curation complete report=%s counts=%s", report_path, report["counts"])
    spark.stop()
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
