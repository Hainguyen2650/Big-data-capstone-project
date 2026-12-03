"""Download an aggregate Spark EDA snapshot from MinIO."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.config import Config


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    parsed = urlparse(args.uri)
    if parsed.scheme not in {"s3", "s3a"} or not parsed.netloc or not parsed.path:
        raise ValueError(f"Expected an s3://bucket/key URI, got {args.uri!r}")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name=os.environ.get("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    client.download_file(parsed.netloc, parsed.path.lstrip("/"), str(args.output))
    print(f"Downloaded EDA snapshot to {args.output}")


if __name__ == "__main__":
    main()
