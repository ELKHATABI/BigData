#!/usr/bin/env python3
"""
Copie data/transactions_history.jsonl et data/merchants.json dans MinIO (lake/bronze/history/).
"""
from __future__ import annotations

import os
from pathlib import Path
import boto3
from botocore.client import Config


def main() -> None:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    secret_key = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    bucket = os.getenv("LAKE_BUCKET", "lake")

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)
        print(f"Bucket '{bucket}' créé.")

    files = [
        (Path("data/transactions_history.jsonl"), "bronze/history/transactions_history.jsonl"),
        (Path("data/merchants.json"), "bronze/history/merchants.json"),
    ]
    for local_path, remote_key in files:
        if not local_path.exists():
            raise FileNotFoundError(f"Fichier introuvable : {local_path}")
        s3.upload_file(str(local_path), bucket, remote_key)
        size_mb = local_path.stat().st_size / (1024 * 1024)
        print(f"OK : {local_path} -> s3://{bucket}/{remote_key} ({size_mb:.2f} Mo)")


if __name__ == "__main__":
    main()
