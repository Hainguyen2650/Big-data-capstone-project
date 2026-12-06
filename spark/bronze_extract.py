
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import os
import tempfile
import uuid
from datetime import datetime, timezone
from html.parser import HTMLParser
from typing import Any, Iterable
from urllib.parse import urlparse

import boto3
import fitz
import psycopg2
from botocore.client import Config
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

EXTRACTOR_VERSION = "bronze-pdf-v2"
OCR_VERSION = "PaddleOCR-PP-Structure-2.7.3"
NATIVE_VERSION = f"PyMuPDF-{fitz.VersionBind}"


class _TableHTMLParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self._in_row = False
        self._in_cell = False
        self._row: list[str] = []
        self._cell: list[str] = []

    def handle_starttag(self, tag: str, _attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "tr":
            self._in_row = True
            self._row = []
        elif tag.lower() in {"td", "th"} and self._in_row:
            self._in_cell = True
            self._cell = []

    def handle_data(self, data: str) -> None:
        if self._in_cell:
            self._cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in {"td", "th"} and self._in_cell:
            self._row.append(" ".join("".join(self._cell).split()))
            self._in_cell = False
        elif tag == "tr" and self._in_row:
            if self._row:
                self.rows.append(self._row)
            self._in_row = False


def _postgres():
    return psycopg2.connect(
        host=os.environ["PG_HOST"],
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.environ["PG_DATABASE"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
        connect_timeout=10,
    )


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
        region_name=os.getenv("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def _eligible_documents(
    limit: int, max_bytes: int | None, ticker: str | None, disclosure_id: str | None,
    run_id: str, page_selection: str
) -> list[dict[str, Any]]:
    """Select pending PDFs without exceeding the cumulative successful-byte budget."""
    connection = _postgres()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_try_advisory_xact_lock(170101020)")
                if not cursor.fetchone()[0]:
                    return []
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS pdf_page_extraction_status (
                        disclosure_id CHAR(64) NOT NULL,
                        object_uri TEXT NOT NULL,
                        file_sha256 TEXT,
                        status TEXT NOT NULL CHECK (status IN ('running','partial','succeeded','failed')),
                        page_selection TEXT NOT NULL DEFAULT '*',
                        page_count INTEGER,
                        file_size_bytes BIGINT,
                        attempt_count INTEGER NOT NULL DEFAULT 0,
                        last_error TEXT,
                        run_id TEXT,
                        started_at TIMESTAMPTZ,
                        processed_at TIMESTAMPTZ,
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        PRIMARY KEY (disclosure_id, object_uri)
                    )
                    """
                )
                cursor.execute(
                    "ALTER TABLE pdf_page_extraction_status "
                    "ADD COLUMN IF NOT EXISTS file_size_bytes BIGINT"
                )

                s3 = _s3_client()
                cursor.execute(
                    """SELECT disclosure_id, object_uri
                       FROM pdf_page_extraction_status
                       WHERE status IN ('succeeded','running')
                         AND file_size_bytes IS NULL"""
                )
                for old_disclosure_id, old_uri in cursor.fetchall():
                    old_bucket, old_key = _parse_s3_uri(old_uri)
                    old_size = int(s3.head_object(Bucket=old_bucket, Key=old_key)["ContentLength"])
                    cursor.execute(
                        "UPDATE pdf_page_extraction_status SET file_size_bytes=%s "
                        "WHERE disclosure_id=%s AND object_uri=%s",
                        (old_size, old_disclosure_id, old_uri),
                    )

                cursor.execute(
                    """SELECT COALESCE(SUM(file_size_bytes), 0)
                       FROM pdf_page_extraction_status
                       WHERE status='succeeded'
                          OR (status='running' AND updated_at >= now() - interval '6 hours')"""
                )
                used_bytes = int(cursor.fetchone()[0])
                if max_bytes is not None and used_bytes >= max_bytes:
                    print(f"Raw PDF byte budget reached: {used_bytes} / {max_bytes} bytes")
                    return []
                cursor.execute(
                    """
                    WITH pdf_objects AS (
                        SELECT d.disclosure_id::text AS disclosure_id,
                               d.source, d.ticker, d.title,
                               d.published_at,
                               f->>'object_uri' AS object_uri,
                               f->>'sha256' AS file_sha256,
                               f->>'content_type' AS content_type
                        FROM financial_disclosures d
                        CROSS JOIN LATERAL jsonb_array_elements(
                            CASE WHEN jsonb_typeof(d.local_files)='array'
                                 THEN d.local_files ELSE '[]'::jsonb END
                        ) f
                        WHERE d.source='ssc'
                          AND f->>'object_uri' IS NOT NULL
                          AND (lower(coalesce(f->>'filename','')) LIKE '%%.pdf'
                               OR lower(coalesce(f->>'content_type',''))='application/pdf')
                          AND (%s IS NULL OR upper(d.ticker)=upper(%s))
                          AND (%s IS NULL OR d.disclosure_id::text=%s)
                    ), candidates AS (
                        SELECT p.* FROM pdf_objects p
                        LEFT JOIN pdf_page_extraction_status s
                          ON s.disclosure_id=p.disclosure_id AND s.object_uri=p.object_uri
                        WHERE s.status IS DISTINCT FROM 'succeeded'
                          AND (s.status IS DISTINCT FROM 'running'
                               OR s.updated_at < now() - interval '6 hours')
                        ORDER BY p.published_at DESC NULLS LAST, p.disclosure_id, p.object_uri
                        LIMIT %s
                    )
                    SELECT disclosure_id, source, ticker, title, published_at,
                           object_uri, file_sha256
                    FROM candidates
                    """,
                    (ticker, ticker, disclosure_id, disclosure_id, limit),
                )
                candidates = cursor.fetchall()
                selected = []
                for row in candidates:
                    candidate_id, _source, _ticker, _title, _published, uri, _sha = row
                    bucket, key = _parse_s3_uri(uri)
                    size_bytes = int(s3.head_object(Bucket=bucket, Key=key)["ContentLength"])
                    if max_bytes is not None and used_bytes + size_bytes > max_bytes:
                        # Leave the object pending; smaller later candidates may still fit.
                        continue
                    selected.append((*row, size_bytes))
                    used_bytes += size_bytes

                for disclosure_id, _source, _ticker, _title, _published, uri, sha, size_bytes in selected:
                    cursor.execute(
                        """
                        INSERT INTO pdf_page_extraction_status
                            (disclosure_id, object_uri, file_sha256, status, page_selection,
                             file_size_bytes, attempt_count, last_error, run_id, started_at,
                             processed_at, updated_at)
                        VALUES (%s,%s,%s,'running',%s,%s,1,NULL,%s,now(),NULL,now())
                        ON CONFLICT (disclosure_id, object_uri) DO UPDATE SET
                            file_sha256=EXCLUDED.file_sha256, status='running',
                            file_size_bytes=EXCLUDED.file_size_bytes,
                            page_selection=EXCLUDED.page_selection,
                            attempt_count=pdf_page_extraction_status.attempt_count+1,
                            last_error=NULL, run_id=EXCLUDED.run_id,
                            started_at=now(), processed_at=NULL, updated_at=now()
                        """,
                        (disclosure_id, uri, sha, page_selection, size_bytes, run_id),
                    )
                return [
                    {
                        "disclosure_id": row[0],
                        "source": row[1],
                        "ticker": row[2] or "",
                        "title": row[3] or "",
                        "published_at": row[4].isoformat() if row[4] else None,
                        "object_uri": row[5],
                        "file_sha256": row[6] or "",
                        "file_size_bytes": row[7],
                    }
                    for row in selected
                ]
    finally:
        connection.close()


def _set_document_statuses(
    documents: list[dict[str, Any]], status: str, page_counts: dict[str, int] | None = None,
    error: str | None = None,
) -> None:
    if not documents:
        return
    connection = _postgres()
    try:
        with connection:
            with connection.cursor() as cursor:
                for doc in documents:
                    cursor.execute(
                        """
                        UPDATE pdf_page_extraction_status
                        SET status=%s, page_count=%s, last_error=%s,
                            page_selection=COALESCE(%s,page_selection),
                            processed_at=CASE WHEN %s IN ('succeeded','partial') THEN now() ELSE NULL END,
                            updated_at=now()
                        WHERE disclosure_id=%s AND object_uri=%s
                        """,
                        (
                            status,
                            (page_counts or {}).get(doc["object_uri"]),
                            error[:4000] if error else None,
                            os.getenv("BRONZE_PAGES") or None,
                            status,
                            doc["disclosure_id"],
                            doc["object_uri"],
                        ),
                    )
    finally:
        connection.close()


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    if parsed.scheme not in {"s3", "s3a"} or not parsed.netloc or not parsed.path:
        raise ValueError(f"Expected an s3://bucket/key URI, got {uri!r}")
    return parsed.netloc, parsed.path.lstrip("/")


def _jsonable(value: Any) -> Any:
    if hasattr(value, "tolist"):
        return value.tolist()
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if hasattr(value, "item"):
        return value.item()
    return value


def _page_schema() -> StructType:
    block = StructType([
        StructField("sequence", IntegerType(), False),
        StructField("text", StringType(), True),
        StructField("confidence", DoubleType(), True),
        StructField("bbox_pdf_points", ArrayType(DoubleType()), True),
    ])
    table = StructType([
        StructField("table_index", IntegerType(), False),
        StructField("html", StringType(), True),
        StructField("rows", ArrayType(ArrayType(StringType())), True),
        StructField("confidence_mean", DoubleType(), True),
    ])
    return StructType([
        StructField("page_extract_id", StringType(), False),
        StructField("document_id", StringType(), False),
        StructField("disclosure_id", StringType(), False),
        StructField("source", StringType(), False),
        StructField("ticker", StringType(), True),
        StructField("published_at", TimestampType(), True),
        StructField("title", StringType(), True),
        StructField("source_uri", StringType(), False),
        StructField("file_sha256", StringType(), True),
        StructField("page_number", IntegerType(), False),
        StructField("page_width_pdf_points", DoubleType(), True),
        StructField("page_height_pdf_points", DoubleType(), True),
        StructField("has_text_layer", BooleanType(), False),
        StructField("extraction_method", StringType(), False),
        StructField("engine_name", StringType(), False),
        StructField("engine_version", StringType(), False),
        StructField("language", StringType(), False),
        StructField("raw_text", StringType(), True),
        StructField("blocks", ArrayType(block), False),
        StructField("tables", ArrayType(table), False),
        StructField("table_extraction_status", StringType(), False),
        StructField("confidence_mean", DoubleType(), True),
        StructField("extractor_version", StringType(), False),
        StructField("processing_run_id", StringType(), False),
        StructField("processed_at", TimestampType(), False),
    ])


def _extract_partition(documents: Iterable[dict[str, Any]], run_id: str, selected_pages: list[int] | None):
    """Extract pages for the single document assigned to this Spark partition."""
    s3 = _s3_client()
    pipeline = None
    for document in documents:
        bucket, key = _parse_s3_uri(document["object_uri"])
        response = s3.get_object(Bucket=bucket, Key=key)
        pdf_bytes = response["Body"].read()
        file_sha = hashlib.sha256(pdf_bytes).hexdigest()
        document_id = file_sha
        pdf = fitz.open(stream=pdf_bytes, filetype="pdf")
        indexes = [page - 1 for page in selected_pages] if selected_pages else list(range(pdf.page_count))
        if any(index < 0 or index >= pdf.page_count for index in indexes):
            raise ValueError(f"Requested pages {selected_pages} outside PDF page count {pdf.page_count}")
        for page_index in indexes:
            page = pdf.load_page(page_index)
            native_text = page.get_text("text").strip()
            tables: list[dict[str, Any]] = []
            table_status = "no_table_detected"
            if len(native_text) >= 50:
                method, text, engine = "pymupdf_text_layer", native_text, "PyMuPDF"
                blocks = []
                sequence = 0
                for raw_block in page.get_text("dict").get("blocks", []):
                    if raw_block.get("type") != 0:
                        continue
                    for line in raw_block.get("lines", []):
                        for span in line.get("spans", []):
                            span_text = span.get("text", "").strip()
                            if span_text:
                                blocks.append({
                                    "sequence": sequence,
                                    "text": span_text,
                                    "confidence": None,
                                    "bbox_pdf_points": [round(float(n), 2) for n in span["bbox"]],
                                })
                                sequence += 1
                try:
                    finder = page.find_tables()
                    for index, found in enumerate(finder.tables if finder else []):
                        rows = [[str(cell or "") for cell in row] for row in (found.extract() or [])]
                        tables.append({
                            "table_index": index,
                            "html": None,
                            "rows": rows,
                            "confidence_mean": None,
                        })
                    if tables:
                        table_status = "native_tables_extracted"
                except Exception:
                    table_status = "native_table_detection_failed"
            else:
                if pipeline is None:
                    os.environ.setdefault("PADDLE_PDX_ENABLE_MKLDNN_BYDEFAULT", "False")
                    from paddleocr import PaddleOCR, PPStructure

                    pipeline = {
                        "ocr": PaddleOCR(lang="vi", show_log=False, use_gpu=False),
                        # Layout and table models in PaddleOCR 2.x support English/Chinese.
                        # Use the Vietnamese OCR model separately for page text.
                        "structure": PPStructure(lang="en", show_log=False, use_gpu=False),
                    }
                dpi = int(os.getenv("BRONZE_OCR_DPI", "100"))
                pixmap = page.get_pixmap(matrix=fitz.Matrix(dpi / 72, dpi / 72), alpha=False)
                with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as temporary:
                    image_path = temporary.name
                try:
                    pixmap.save(image_path)
                    ocr_prediction = _jsonable(pipeline["ocr"].ocr(image_path, cls=True) or [])
                    structure_prediction = _jsonable(pipeline["structure"](image_path) or [])
                finally:
                    try:
                        os.unlink(image_path)
                    except FileNotFoundError:
                        pass
                scale = dpi / 72
                blocks = []
                page_texts = []
                for ocr_line in (ocr_prediction[0] if ocr_prediction else []) or []:
                    try:
                        polygon, recognized = ocr_line
                        value, confidence = recognized
                    except (TypeError, ValueError):
                        continue
                    value = str(value)
                    if not value:
                        continue
                    page_texts.append(value)
                    points = [[round(float(x) / scale, 2), round(float(y) / scale, 2)] for x, y in polygon]
                    bbox = (
                        [min(point[0] for point in points), min(point[1] for point in points),
                         max(point[0] for point in points), max(point[1] for point in points)]
                        if points else []
                    )
                    blocks.append({
                        "sequence": len(blocks),
                        "text": value,
                        "confidence": round(float(confidence), 6) if confidence is not None else None,
                        "bbox_pdf_points": bbox,
                    })
                for region in structure_prediction:
                    region_type = region.get("type")
                    region_result = region.get("res", {}) or {}
                    if region_type == "Table":
                        html = region_result.get("html") if isinstance(region_result, dict) else None
                        parser = _TableHTMLParser()
                        if html:
                            parser.feed(html)
                        tables.append({
                            "table_index": len(tables),
                            "html": html,
                            "rows": parser.rows,
                            "confidence_mean": None,
                        })
                        continue
                table_status = "pp_structure_tables_extracted" if tables else "pp_structure_no_table_detected"
                method, text, engine = "paddleocr_pp_structure", "\n".join(page_texts), "PaddleOCR PP-Structure"

            confidence_values = [block["confidence"] for block in blocks if block["confidence"] is not None]
            published_at = datetime.fromisoformat(document["published_at"]) if document.get("published_at") else None
            page_id = hashlib.sha256(
                f"{document['disclosure_id']}|{document['object_uri']}|{page_index + 1}|{EXTRACTOR_VERSION}".encode()
            ).hexdigest()
            yield {
                "page_extract_id": page_id,
                "document_id": document_id,
                "disclosure_id": document["disclosure_id"],
                "source": document["source"],
                "ticker": document["ticker"],
                "published_at": published_at,
                "title": document["title"],
                "source_uri": document["object_uri"],
                "file_sha256": file_sha,
                "page_number": page_index + 1,
                "page_width_pdf_points": round(float(page.rect.width), 2),
                "page_height_pdf_points": round(float(page.rect.height), 2),
                "has_text_layer": len(native_text) >= 50,
                "extraction_method": method,
                "engine_name": engine,
                "engine_version": NATIVE_VERSION if engine == "PyMuPDF" else OCR_VERSION,
                "language": "vi",
                "raw_text": text,
                "blocks": blocks,
                "tables": tables,
                "table_extraction_status": table_status,
                "confidence_mean": sum(confidence_values) / len(confidence_values) if confidence_values else None,
                "extractor_version": EXTRACTOR_VERSION,
                "processing_run_id": run_id,
                "processed_at": datetime.now(timezone.utc),
            }
        pdf.close()


def _iceberg_spark() -> SparkSession:
    bucket = os.environ["LAKEHOUSE_BUCKET"]
    endpoint = os.environ["MINIO_ENDPOINT"]
    jars = sorted(glob.glob("/opt/spark/extra-jars/*.jar"))
    jar_scheme = "file://" if os.getenv("SPARK_LOCAL_MODE", "false").lower() in {"1", "true", "yes"} else "local://"
    jar_uris = ",".join(f"{jar_scheme}{path}" for path in jars)
    return (
        SparkSession.builder.appName(os.getenv("SPARK_APP_NAME", "ssc-pdf-bronze-extraction"))
        .config("spark.jars", jar_uris)
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", os.getenv("NESSIE_URI", "http://nessie.big-data-capstone.svc.cluster.local:19120/api/v2"))
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.authentication.type", "NONE")
        .config("spark.sql.catalog.nessie.warehouse", f"s3a://{bucket}/warehouse")
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nessie.s3.endpoint", endpoint)
        .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
        .config("spark.sql.catalog.nessie.s3.region", os.getenv("MINIO_REGION", "us-east-1"))
        .config(
            "spark.sql.extensions",
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions,"
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.iceberg.write.format.default", "parquet")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def _create_table(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.bronze.pdf_pages (
          page_extract_id STRING NOT NULL,
          document_id STRING NOT NULL,
          disclosure_id STRING NOT NULL,
          source STRING NOT NULL,
          ticker STRING,
          published_at TIMESTAMP,
          title STRING,
          source_uri STRING NOT NULL,
          file_sha256 STRING,
          page_number INT NOT NULL,
          page_width_pdf_points DOUBLE,
          page_height_pdf_points DOUBLE,
          has_text_layer BOOLEAN NOT NULL,
          extraction_method STRING NOT NULL,
          engine_name STRING NOT NULL,
          engine_version STRING NOT NULL,
          language STRING,
          raw_text STRING,
          blocks ARRAY<STRUCT<sequence:INT,text:STRING,confidence:DOUBLE,bbox_pdf_points:ARRAY<DOUBLE>>>,
          tables ARRAY<STRUCT<table_index:INT,html:STRING,rows:ARRAY<ARRAY<STRING>>,confidence_mean:DOUBLE>>,
          table_extraction_status STRING,
          confidence_mean DOUBLE,
          extractor_version STRING NOT NULL,
          processing_run_id STRING NOT NULL,
          processed_at TIMESTAMP NOT NULL
        ) USING iceberg
        PARTITIONED BY (years(published_at))
        """
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=int(os.getenv("BRONZE_LIMIT", "1")))
    parser.add_argument(
        "--max-bytes", type=int,
        default=int(os.getenv("BRONZE_MAX_BYTES", str(10 * 1024**3))),
        help="Cumulative successful raw PDF byte ceiling (0 disables byte-limited selection)",
    )
    parser.add_argument("--ticker", default=os.getenv("BRONZE_TICKER") or None)
    parser.add_argument("--disclosure-id", default=os.getenv("BRONZE_DISCLOSURE_ID") or None)
    parser.add_argument("--pages", default=os.getenv("BRONZE_PAGES") or None, help="Optional comma-separated 1-based PDF pages")
    parser.add_argument("--run-id", default=os.getenv("BRONZE_RUN_ID", str(uuid.uuid4())))
    args = parser.parse_args()
    if args.limit < 1:
        raise ValueError("--limit must be at least 1")
    args.disclosure_id = args.disclosure_id or None
    if args.max_bytes < 0:
        raise ValueError("--max-bytes must be zero or a positive integer")

    os.environ["BRONZE_RUN_ID"] = args.run_id
    selected_pages = [int(value) for value in args.pages.split(",") if value.strip()] if args.pages else None
    page_selection = args.pages.replace(" ", "") if args.pages else "*"
    documents = _eligible_documents(
        args.limit, args.max_bytes or None, args.ticker, args.disclosure_id,
        args.run_id, page_selection,
    )
    if not documents:
        print(json.dumps({
            "status": "no_pending_documents_or_byte_budget_reached",
            "limit": args.limit,
            "max_bytes": args.max_bytes,
        }))
        return

    spark = _iceberg_spark()
    try:
        _create_table(spark)
        succeeded = 0
        failed = 0
        pages_written = 0
        bytes_committed = 0
        for index, document in enumerate(documents):
            view_name = "bronze_document"
            try:
                # Keep only one document in a Spark job. MERGE commits that document's
                # pages to Iceberg before the next PDF is extracted.
                rows = spark.sparkContext.parallelize([document], 1).mapPartitions(
                    lambda part: _extract_partition(part, args.run_id, selected_pages)
                )
                dataframe = spark.createDataFrame(rows, schema=_page_schema())
                dataframe.createOrReplaceTempView(view_name)
                spark.sql(
                    f"""
                    MERGE INTO nessie.bronze.pdf_pages target
                    USING {view_name} source
                      ON target.page_extract_id=source.page_extract_id
                    WHEN MATCHED THEN UPDATE SET *
                    WHEN NOT MATCHED THEN INSERT *
                    """
                )
                page_count = (
                    spark.table("nessie.bronze.pdf_pages")
                    .where(
                        (F.col("processing_run_id") == args.run_id)
                        & (F.col("source_uri") == document["object_uri"])
                    )
                    .count()
                )
                if page_count == 0:
                    raise RuntimeError("Extraction produced no page rows")

                _set_document_statuses(
                    [document],
                    "partial" if selected_pages else "succeeded",
                    {document["object_uri"]: page_count},
                )
                succeeded += 1
                pages_written += page_count
                bytes_committed += document["file_size_bytes"]
                print(json.dumps({
                    "status": "document_committed",
                    "document_id": document["disclosure_id"],
                    "source_uri": document["object_uri"],
                    "pages_written": page_count,
                    "raw_pdf_bytes": document["file_size_bytes"],
                    "run_id": args.run_id,
                }))
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                _set_document_statuses([document], "failed", error=error)
                failed += 1
                # Stop after a failed Spark job. This is deliberately conservative:
                # a Python worker OOM can leave the executor unhealthy. Earlier files
                # are already committed; this file and the remaining files are retryable.
                unattempted = documents[index + 1:]
                if unattempted:
                    _set_document_statuses(
                        unattempted,
                        "failed",
                        error=f"Not attempted after prior document failed: {error}",
                    )
                failed += len(unattempted)
                print(json.dumps({
                    "status": "document_failed_batch_stopped",
                    "document_id": document["disclosure_id"],
                    "source_uri": document["object_uri"],
                    "error": error,
                    "remaining_documents_marked_retryable": len(unattempted),
                    "run_id": args.run_id,
                }))
                break
            finally:
                try:
                    spark.catalog.dropTempView(view_name)
                except Exception:
                    pass
                if "dataframe" in locals():
                    del dataframe
                if "rows" in locals():
                    del rows

        print(json.dumps({
            "status": "completed" if failed == 0 else "partial",
            "run_id": args.run_id,
            "documents_succeeded": succeeded,
            "documents_failed_or_unattempted": failed,
            "pages_written": pages_written,
            "raw_pdf_bytes_committed": bytes_committed,
            "raw_pdf_bytes_selected": sum(doc["file_size_bytes"] for doc in documents),
            "max_bytes": args.max_bytes,
            "table": "nessie.bronze.pdf_pages",
        }))
        if failed:
            raise RuntimeError(f"Bronze batch stopped with {failed} failed or unattempted documents; committed documents remain available")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
