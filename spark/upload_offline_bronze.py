"""Upload completed offline OCR JSONL files and their source manifest to MinIO."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import boto3
from botocore.exceptions import ClientError


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(4 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--prefix", required=True, help="Destination prefix; JSONL goes under pages/")
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be >= 1")
    files = sorted(args.input_dir.glob("*.jsonl"))
    if not files:
        raise SystemExit(f"No JSONL files found in {args.input_dir}")
    if args.manifest:
        manifest_docs = [
            json.loads(line) for line in args.manifest.read_text(encoding="utf-8").splitlines() if line.strip()
        ]
        expected = {str(doc["disclosure_id"]) for doc in manifest_docs}
        actual = {path.stem for path in files}
        if expected != actual:
            missing = sorted(expected - actual)[:5]
            unexpected = sorted(actual - expected)[:5]
            raise ValueError(
                f"JSONL/manifest mismatch: expected={len(expected)} actual={len(actual)} "
                f"missing_examples={missing} unexpected_examples={unexpected}"
            )
        error_path = args.input_dir / "errors.json"
        if error_path.is_file():
            errors = json.loads(error_path.read_text(encoding="utf-8"))
            if errors:
                raise ValueError(f"OCR errors are recorded in {error_path}: {len(errors)}")

        seen_pages: set[str] = set()
        page_numbers: dict[str, set[int]] = {}
        for path in files:
            with path.open(encoding="utf-8") as stream:
                for line_number, line in enumerate(stream, 1):
                    row = json.loads(line)
                    page_id = row.get("page_extract_id")
                    disclosure_id = str(row.get("disclosure_id", ""))
                    page_number = row.get("page_number")
                    if not page_id or disclosure_id != path.stem or not isinstance(page_number, int):
                        raise ValueError(f"Invalid page identity in {path.name}:{line_number}")
                    if page_id in seen_pages:
                        raise ValueError(f"Duplicate page_extract_id: {page_id}")
                    seen_pages.add(page_id)
                    page_numbers.setdefault(disclosure_id, set()).add(page_number)
        for disclosure_id, numbers in page_numbers.items():
            if numbers != set(range(1, max(numbers) + 1)):
                raise ValueError(f"Non-contiguous page numbers in output {disclosure_id}")
        print(json.dumps({"validation": "passed", "documents": len(files),
                          "pages": len(seen_pages), "page_id_duplicates": 0}), flush=True)
    endpoint = os.environ["MINIO_ENDPOINT"]
    access_key = os.environ["MINIO_ACCESS_KEY"]
    secret_key = os.environ["MINIO_SECRET_KEY"]
    s3 = boto3.client(
        "s3", endpoint_url=endpoint,
        aws_access_key_id=access_key, aws_secret_access_key=secret_key,
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
    )
    try:
        s3.head_bucket(Bucket=args.bucket)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code not in {"404", "NoSuchBucket", "NotFound"}:
            raise
        s3.create_bucket(Bucket=args.bucket)

    base = args.prefix.strip("/")
    pages_prefix = f"{base}/pages" if base else "pages"
    uploaded = skipped = bytes_total = 0

    def upload(path: Path) -> tuple[str, str, int, bool]:
        sha = _sha256(path)
        key = f"{pages_prefix}/{path.name}"
        size = path.stat().st_size
        try:
            existing = s3.head_object(Bucket=args.bucket, Key=key)
            if existing.get("Metadata", {}).get("sha256") == sha:
                return key, sha, size, False
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code not in {"404", "NoSuchKey", "NotFound"}:
                raise
        s3.upload_file(
            str(path), args.bucket, key,
            ExtraArgs={"ContentType": "application/x-ndjson", "Metadata": {"sha256": sha}},
        )
        return key, sha, size, True

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(upload, path) for path in files]
        for number, future in enumerate(as_completed(futures), 1):
            key, sha, size, was_uploaded = future.result()
            uploaded += int(was_uploaded)
            skipped += int(not was_uploaded)
            bytes_total += size
            if number % 50 == 0 or number == len(files):
                print(json.dumps({"files_checked": number, "files_total": len(files)}), flush=True)

    if args.manifest:
        if not args.manifest.is_file():
            raise FileNotFoundError(args.manifest)
        key = f"{base}/metadata/worker_manifest.jsonl" if base else "metadata/worker_manifest.jsonl"
        manifest_sha = _sha256(args.manifest)
        s3.upload_file(
            str(args.manifest), args.bucket, key,
            ExtraArgs={"ContentType": "application/x-ndjson", "Metadata": {"sha256": manifest_sha}},
        )

    result = {
        "status": "uploaded", "bucket": args.bucket,
        "pages_prefix": f"s3://{args.bucket}/{pages_prefix}/",
        "source_files": len(files), "uploaded": uploaded, "skipped_unchanged": skipped,
        "jsonl_bytes": bytes_total,
    }
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
