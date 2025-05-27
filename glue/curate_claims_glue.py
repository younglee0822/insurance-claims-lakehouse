"""
AWS Glue ETL script (PySpark) — deploy to S3 and attach to Glue job.
Mirrors local curate_claims logic for production runs on S3 paths.
"""

import sys
from awsglue.utils import getResolvedOptions  # type: ignore
from pyspark.context import SparkContext
from awsglue.context import GlueContext  # type: ignore
from awsglue.job import Job  # type: ignore
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_BUCKET", "CURATED_BUCKET"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

raw = f"s3://{args['RAW_BUCKET']}/raw/"
curated = f"s3://{args['CURATED_BUCKET']}/curated/"

claims = spark.read.option("multiLine", True).json(raw + "claims_api/")
policies = spark.read.option("header", True).csv(raw + "policies_csv/")

claims = (
    claims.withColumn("claim_id", F.upper(F.trim("claim_id")))
    .withColumn("policy_id", F.upper(F.trim("policy_id")))
    .withColumn("claim_amount", F.col("claim_amount").cast("double"))
    .withColumn("reported_ts", F.to_timestamp("reported_date"))
    .filter(F.col("claim_amount") >= 0)
)

policies = (
    policies.withColumn("policy_id", F.upper(F.trim("policy_id")))
    .withColumn("premium_amount", F.col("premium_amount").cast("double"))
    .withColumn("state", F.upper(F.trim("state")))
)

fact = claims.join(policies, "policy_id", "inner").withColumn("year", F.year("reported_ts")).withColumn(
    "month", F.month("reported_ts")
).withColumn("day", F.dayofmonth("reported_ts"))

(
    fact.write.mode("overwrite")
    .partitionBy("year", "month", "day")
    .parquet(curated + "fact_claims/")
)

job.commit()
