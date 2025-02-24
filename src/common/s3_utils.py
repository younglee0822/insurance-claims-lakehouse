"""S3 helpers that work against AWS or LocalStack."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable

import boto3


def s3_client():
    endpoint = os.getenv("AWS_ENDPOINT_URL") or os.getenv("LOCALSTACK_ENDPOINT")
    kwargs = {
        "region_name": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    }
    if endpoint:
        kwargs["endpoint_url"] = endpoint
    return boto3.client("s3", **kwargs)


def upload_file(local_path: str | Path, bucket: str, key: str) -> str:
    client = s3_client()
    client.upload_file(str(local_path), bucket, key)
    return f"s3://{bucket}/{key}"


def list_keys(bucket: str, prefix: str) -> list[str]:
    client = s3_client()
    keys: list[str] = []
    token = None
    while True:
        params = {"Bucket": bucket, "Prefix": prefix}
        if token:
            params["ContinuationToken"] = token
        resp = client.list_objects_v2(**params)
        for obj in resp.get("Contents", []):
            keys.append(obj["Key"])
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return keys


def download_prefix(bucket: str, prefix: str, local_dir: str | Path) -> list[Path]:
    client = s3_client()
    local_dir = Path(local_dir)
    local_dir.mkdir(parents=True, exist_ok=True)
    downloaded: list[Path] = []
    for key in list_keys(bucket, prefix):
        if key.endswith("/"):
            continue
        dest = local_dir / Path(key).name
        client.download_file(bucket, key, str(dest))
        downloaded.append(dest)
    return downloaded


def ensure_bucket(bucket: str) -> None:
    client = s3_client()
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        if region == "us-east-1":
            client.create_bucket(Bucket=bucket)
        else:
            client.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": region},
            )
