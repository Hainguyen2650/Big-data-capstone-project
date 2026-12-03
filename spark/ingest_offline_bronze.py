"""Commit offline OCR JSONL pages from local disk or MinIO into Bronze Iceberg."""
from __future__ import annotations

import argparse
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

from pyspark.sql import SparkSession, functions as F

from bronze_extract import _create_table, _iceberg_spark, _page_schema, _s3_client


def _resolve_inputs(source: str, temp_dir: Path) -> list[str]:
    parsed = urlparse(source)
    if parsed.scheme in {"s3", "s3a"}:
        if not parsed.netloc:
            raise ValueError(f"Invalid S3 URI: {source}")
        bucket, key = parsed.netloc, parsed.path.lstrip("/")
        s3 = _s3_client()
        if key.endswith(".jsonl"):
            objects = [{"Key": key}]
            prefix = str(PurePosixPath(key).parent)
            prefix = "" if prefix == "." else prefix + "/"
        else:
            prefix = key.rstrip("/") + "/" if key else ""
            paginator = s3.get_paginator("list_objects_v2")
            objects = [
                item
                for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
                for item in page.get("Contents", [])
                if item["Key"].lower().endswith(".jsonl")
            ]
        if not objects:
            raise ValueError(f"No JSONL objects found under {source}")

        def download(item: dict) -> str:
            object_key = item["Key"]
            relative = object_key[len(prefix):] if prefix and object_key.startswith(prefix) else PurePosixPath(object_key).name
            relative_path = PurePosixPath(relative)
            if ".." in relative_path.parts:
                raise ValueError(f"Unsafe object path in MinIO prefix: {object_key}")
            destination = temp_dir.joinpath(*relative_path.parts)
            destination.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, object_key, str(destination))
            return str(destination)

        with ThreadPoolExecutor(max_workers=8) as pool:
            return sorted(pool.map(download, objects))

    local = Path(source)
    if local.is_dir():
        inputs = sorted(str(path) for path in local.glob("*.jsonl"))
    elif local.is_file():
        inputs = [str(local)]
    else:
        raise FileNotFoundError(source)
    if not inputs:
        raise ValueError(f"No JSONL files found under {source}")
    return inputs


def _commit_batch(spark: SparkSession, paths: list[str], run_id: str, batch_number: int) -> int:
    pages = (
        spark.read.schema(_page_schema()).option("mode", "FAILFAST").json(paths)
        .withColumn("processing_run_id", F.lit(run_id))
        .dropDuplicates(["page_extract_id"])
    )
    page_count = pages.count()
    if not page_count:
        raise ValueError(f"Input batch {batch_number} contains no page records")
    view = f"offline_ocr_batch_{batch_number}"
    pages.createOrReplaceTempView(view)
    try:
        spark.sql(f"""
            MERGE INTO nessie.bronze.pdf_pages target
            USING {view} source
              ON target.page_extract_id=source.page_extract_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    finally:
        spark.catalog.dropTempView(view)
    print(json.dumps({"batch": batch_number, "pages_committed": page_count}), flush=True)
    return page_count


def _delete_minio_prefix(bucket: str, prefix: str) -> int:
    """Remove temporary handoff objects only after their Bronze commit is verified."""
    prefix = prefix.strip("/") + "/"
    if not prefix.startswith("staging/offline-ocr/"):
        raise ValueError("Automatic cleanup is restricted to staging/offline-ocr/ prefixes")
    s3 = _s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
        for offset in range(0, len(objects), 1000):
            batch = objects[offset:offset + 1000]
            if batch:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
                deleted += len(batch)
    return deleted


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="JSONL file/directory or s3://bucket/prefix")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--batch-files", type=int, default=50,
                        help="Number of JSONL files per Iceberg commit")
    parser.add_argument("--delete-prefix-after-commit",
                        help="Delete this temporary MinIO handoff prefix after verifying Bronze commit")
    args = parser.parse_args()
    if args.batch_files < 1:
        parser.error("--batch-files must be >= 1")
    cleanup_bucket = None
    cleanup_prefix = None
    if args.delete_prefix_after_commit:
        source_uri = urlparse(args.input)
        cleanup_uri = urlparse(args.delete_prefix_after_commit)
        if source_uri.scheme not in {"s3", "s3a"} or cleanup_uri.scheme not in {"s3", "s3a"}:
            parser.error("--delete-prefix-after-commit requires an S3 input and S3 cleanup URI")
        if source_uri.netloc != cleanup_uri.netloc or not source_uri.path.lstrip("/").startswith(
            cleanup_uri.path.lstrip("/").rstrip("/") + "/"
        ):
            parser.error("Cleanup prefix must be a parent of the input prefix in the same bucket")
        cleanup_bucket = cleanup_uri.netloc
        cleanup_prefix = cleanup_uri.path.lstrip("/")

    spark = _iceberg_spark()
    try:
        _create_table(spark)
        with tempfile.TemporaryDirectory(prefix="offline-ocr-") as scratch:
            inputs = _resolve_inputs(args.input, Path(scratch))
            total = 0
            for index in range(0, len(inputs), args.batch_files):
                group = inputs[index:index + args.batch_files]
                total += _commit_batch(spark, group, args.run_id, index // args.batch_files + 1)
            persisted = spark.table("nessie.bronze.pdf_pages").where(
                F.col("processing_run_id") == args.run_id
            ).count()
            if cleanup_prefix and persisted < total:
                raise RuntimeError(
                    f"Refusing to clean input: only {persisted} rows for run {args.run_id}, expected at least {total}"
                )
            deleted_objects = (
                _delete_minio_prefix(cleanup_bucket, cleanup_prefix) if cleanup_prefix else 0
            )
            print(json.dumps({
                "status": "completed", "run_id": args.run_id,
                "source_files": len(inputs), "pages_in_batches": total,
                "pages_committed_for_run": persisted,
                "source_objects_deleted": deleted_objects,
                "table": "nessie.bronze.pdf_pages",
            }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
