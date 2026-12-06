"""Clean Bronze page extraction and publish conservative Silver/Gold Iceberg tables."""

from __future__ import annotations

import argparse
import json
import os
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException
from pyspark.sql.window import Window

from bronze_extract import _iceberg_spark
from financial_semantics import build_financial_semantics


def _table_exists(spark: SparkSession, name: str) -> bool:
    try:
        spark.table(name).limit(0)
        return True
    except AnalysisException as exc:
        message = str(exc).lower()
        if "table_or_view_not_found" in message or "table or view not found" in message:
            return False
        raise


def _clean_text(column):
    """Trim, remove control characters, and collapse horizontal whitespace."""
    value = F.regexp_replace(column, r"[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]", " ")
    value = F.regexp_replace(value, r"[\t\x0b\x0c\r ]+", " ")
    return F.trim(value)


def _clean_ticker(column):
    value = F.upper(F.trim(column))
    return F.when(value.rlike(r"^[A-Z0-9]{3,10}$"), value)


def _valid_published_at(column):
    return F.when(F.year(column).between(1990, datetime.now(timezone.utc).year + 1), column)


def _merge(spark: SparkSession, batch: DataFrame, table: str, key: str) -> int:
    if not batch.take(1):
        return 0
    view = f"batch_{uuid.uuid4().hex}"
    batch.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"""MERGE INTO {table} target USING {view} source
                ON target.{key}=source.{key}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *"""
        )
    finally:
        spark.catalog.dropTempView(view)
    return batch.count()


def _create_silver_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.silver.pdf_pages (
        page_extract_id STRING NOT NULL, document_id STRING NOT NULL,
        disclosure_id STRING NOT NULL, source STRING NOT NULL, ticker STRING,
        published_at TIMESTAMP, title STRING, source_uri STRING NOT NULL,
        file_sha256 STRING, page_number INT NOT NULL, page_width_pdf_points DOUBLE,
        page_height_pdf_points DOUBLE, has_text_layer BOOLEAN NOT NULL,
        extraction_method STRING NOT NULL, normalized_text STRING,
        text_char_count INT NOT NULL, block_count INT NOT NULL,
        table_count INT NOT NULL, confidence_mean DOUBLE,
        text_quality_rule STRING NOT NULL, ticker_valid BOOLEAN NOT NULL,
        published_at_valid BOOLEAN NOT NULL, processed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(published_at))""")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.silver.text_blocks (
        block_id STRING NOT NULL, page_extract_id STRING NOT NULL,
        disclosure_id STRING NOT NULL, source_uri STRING NOT NULL,
        ticker STRING, published_at TIMESTAMP, page_number INT NOT NULL,
        sequence INT NOT NULL, text STRING NOT NULL, confidence DOUBLE,
        x0_pdf_points DOUBLE, y0_pdf_points DOUBLE, x1_pdf_points DOUBLE,
        y1_pdf_points DOUBLE, bbox_valid BOOLEAN NOT NULL,
        extraction_method STRING NOT NULL, processed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(published_at))""")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.silver.table_rows (
        row_id STRING NOT NULL, page_extract_id STRING NOT NULL,
        disclosure_id STRING NOT NULL, source_uri STRING NOT NULL,
        ticker STRING, published_at TIMESTAMP, page_number INT NOT NULL,
        table_index INT NOT NULL, row_index INT NOT NULL,
        cells ARRAY<STRING> NOT NULL, cell_count INT NOT NULL,
        row_text STRING, extraction_method STRING NOT NULL,
        processed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(published_at))""")


def _merge_children(spark, frame, table, key, touched_pages):
    """Replace the current children of touched pages, including empty results."""
    cached = frame.persist()
    suffix = uuid.uuid4().hex
    pages_view, keys_view = f"touched_pages_{suffix}", f"child_keys_{suffix}"
    try:
        cached.count()
        touched_pages.createOrReplaceTempView(pages_view)
        cached.select(key).createOrReplaceTempView(keys_view)
        count = _merge(spark, cached, table, key)
        spark.sql(f"""DELETE FROM {table}
            WHERE page_extract_id IN (SELECT page_extract_id FROM {pages_view})
              AND {key} NOT IN (SELECT {key} FROM {keys_view})""")
        return count
    finally:
        spark.catalog.dropTempView(pages_view)
        spark.catalog.dropTempView(keys_view)
        cached.unpersist()


def _silver(spark: SparkSession, run_id: str) -> tuple[int, int, int]:
    if not _table_exists(spark, "nessie.bronze.pdf_pages"):
        print(json.dumps({"status": "bronze_table_not_created_yet", "run_id": run_id}))
        return 0, 0, 0
    source = spark.table("nessie.bronze.pdf_pages").where(F.col("processing_run_id") == run_id)
    if not source.take(1):
        print(json.dumps({"status": "no_bronze_rows", "run_id": run_id}))
        return 0, 0, 0

    _create_silver_tables(spark)
    window = Window.partitionBy("page_extract_id").orderBy(F.col("processed_at").desc())
    pages = (
        source.withColumn("_rn", F.row_number().over(window)).where(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("ticker", _clean_ticker(F.col("ticker")))
        .withColumn("ticker_valid", F.coalesce(F.col("ticker").rlike(r"^[A-Z0-9]{3,10}$"), F.lit(False)))
        .withColumn("ticker", F.when(F.col("ticker_valid"), F.col("ticker")))
        .withColumn("published_at_valid", F.coalesce(
            F.year("published_at").between(1990, datetime.now(timezone.utc).year + 1), F.lit(False)
        ))
        .withColumn("published_at", F.when(F.col("published_at_valid"), F.col("published_at")))
        .withColumn("title", _clean_text(F.col("title")))
        .withColumn("normalized_text", _clean_text(F.col("raw_text")))
        .withColumn("text_char_count", F.coalesce(F.length("normalized_text"), F.lit(0)))
        .withColumn("block_count", F.size("blocks"))
        .withColumn("table_count", F.size("tables"))
        .withColumn(
            "confidence_mean",
            F.when(F.col("confidence_mean").between(0.0, 1.0), F.col("confidence_mean")),
        )
        .withColumn(
            "text_quality_rule",
            F.when(F.col("normalized_text").isNull() | (F.length("normalized_text") == 0), "empty_text")
            .when(F.length("normalized_text") < 50, "short_text_review")
            .otherwise("text_present"),
        )
        .select(
            "page_extract_id", "document_id", "disclosure_id", "source", "ticker",
            "published_at", "title", "source_uri", "file_sha256", "page_number",
            "page_width_pdf_points", "page_height_pdf_points", "has_text_layer",
            "extraction_method", "normalized_text", "text_char_count", "block_count",
            "table_count", "confidence_mean", "text_quality_rule", "ticker_valid",
            "published_at_valid", "processed_at",
        )
    )

    blocks = (
        source.select(
            "page_extract_id", "disclosure_id", "source_uri", "ticker", "published_at",
            "page_number", "page_width_pdf_points", "page_height_pdf_points",
            "extraction_method", "processed_at", F.explode_outer("blocks").alias("b"),
        )
        .select("*", F.col("b.sequence").alias("sequence"), _clean_text(F.col("b.text")).alias("text"),
                F.col("b.confidence").alias("confidence"), F.col("b.bbox_pdf_points").alias("bbox"))
        .where(F.col("text").isNotNull() & (F.length("text") > 0))
        .withColumn("ticker", _clean_ticker(F.col("ticker")))
        .withColumn("published_at", _valid_published_at(F.col("published_at")))
        .withColumn("confidence", F.when(F.col("confidence").between(0.0, 1.0), F.col("confidence")))
        .withColumn("x0_pdf_points", F.element_at("bbox", 1))
        .withColumn("y0_pdf_points", F.element_at("bbox", 2))
        .withColumn("x1_pdf_points", F.element_at("bbox", 3))
        .withColumn("y1_pdf_points", F.element_at("bbox", 4))
        .withColumn("bbox_valid", F.coalesce(
            (F.size("bbox") == 4) & (F.col("x0_pdf_points") >= 0) & (F.col("y0_pdf_points") >= 0)
            & (F.col("x1_pdf_points") >= F.col("x0_pdf_points"))
            & (F.col("y1_pdf_points") >= F.col("y0_pdf_points"))
            & (F.col("x1_pdf_points") <= F.col("page_width_pdf_points"))
            & (F.col("y1_pdf_points") <= F.col("page_height_pdf_points")), F.lit(False)
        ))
        .withColumn("block_id", F.sha2(F.concat_ws("|", "page_extract_id", "sequence"), 256))
        .select("block_id", "page_extract_id", "disclosure_id", "source_uri", "ticker",
                "published_at", "page_number", "sequence", "text", "confidence",
                "x0_pdf_points", "y0_pdf_points", "x1_pdf_points", "y1_pdf_points",
                "bbox_valid", "extraction_method", "processed_at")
    )

    table_rows = (
        source.select(
            "page_extract_id", "disclosure_id", "source_uri", "ticker", "published_at",
            "page_number", "extraction_method", "processed_at", F.explode_outer("tables").alias("t"),
        )
        .select("*", F.col("t.table_index").alias("table_index"), F.posexplode_outer("t.rows").alias("row_index", "row_cells"))
        .where(F.col("row_index").isNotNull())
        .withColumn("ticker", _clean_ticker(F.col("ticker")))
        .withColumn("published_at", _valid_published_at(F.col("published_at")))
        .withColumn("cells", F.transform("row_cells", lambda cell: _clean_text(cell)))
        .withColumn("cell_count", F.size("cells"))
        .withColumn("row_text", F.concat_ws(" | ", "cells"))
        .withColumn("row_id", F.sha2(F.concat_ws("|", "page_extract_id", "table_index", "row_index"), 256))
        .select("row_id", "page_extract_id", "disclosure_id", "source_uri", "ticker",
                "published_at", "page_number", "table_index", "row_index", "cells",
                "cell_count", "row_text", "extraction_method", "processed_at")
    )
    return (
        _merge(spark, pages, "nessie.silver.pdf_pages", "page_extract_id"),
        _merge_children(spark, blocks, "nessie.silver.text_blocks", "block_id", pages.select("page_extract_id")),
        _merge_children(spark, table_rows, "nessie.silver.table_rows", "row_id", pages.select("page_extract_id")),
    )


def _gold(spark: SparkSession) -> tuple[int, int]:
    if not _table_exists(spark, "nessie.silver.pdf_pages"):
        return 0, 0
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.gold.document_quality (
        document_id STRING NOT NULL, source STRING NOT NULL, source_uri STRING NOT NULL, ticker STRING,
        published_at TIMESTAMP, page_count BIGINT NOT NULL, native_text_pages BIGINT NOT NULL,
        ocr_pages BIGINT NOT NULL, table_pages BIGINT NOT NULL,
        missing_ticker_pages BIGINT NOT NULL, invalid_date_pages BIGINT NOT NULL,
        empty_text_pages BIGINT NOT NULL, mean_ocr_confidence DOUBLE,
        extraction_methods ARRAY<STRING>, refreshed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(published_at))""")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.gold.extraction_profile_by_period (
        profile_id STRING NOT NULL, source STRING NOT NULL, ticker STRING,
        published_year INT, published_quarter INT, document_count BIGINT NOT NULL, page_count BIGINT NOT NULL,
        native_text_pages BIGINT NOT NULL, ocr_pages BIGINT NOT NULL,
        table_pages BIGINT NOT NULL, mean_ocr_confidence DOUBLE,
        refreshed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (published_year, published_quarter)""")

    latest_window = Window.partitionBy("source_uri", "page_number").orderBy(F.col("processed_at").desc())
    pages = (
        spark.table("nessie.silver.pdf_pages")
        .withColumn("_rn", F.row_number().over(latest_window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )
    documents = (
        pages.groupBy("source_uri")
        .agg(
            F.first("document_id", ignorenulls=True).alias("document_id"),
            F.first("source", ignorenulls=True).alias("source"),
            F.first("ticker", ignorenulls=True).alias("ticker"),
            F.max("published_at").alias("published_at"),
            F.countDistinct("page_number").alias("page_count"),
            F.sum(F.when(F.col("has_text_layer"), 1).otherwise(0)).cast("long").alias("native_text_pages"),
            F.sum(F.when(~F.col("has_text_layer"), 1).otherwise(0)).cast("long").alias("ocr_pages"),
            F.sum(F.when(F.col("table_count") > 0, 1).otherwise(0)).cast("long").alias("table_pages"),
            F.sum(F.when(~F.col("ticker_valid"), 1).otherwise(0)).cast("long").alias("missing_ticker_pages"),
            F.sum(F.when(~F.col("published_at_valid"), 1).otherwise(0)).cast("long").alias("invalid_date_pages"),
            F.sum(F.when(F.col("text_quality_rule") == "empty_text", 1).otherwise(0)).cast("long").alias("empty_text_pages"),
            F.avg("confidence_mean").alias("mean_ocr_confidence"),
            F.sort_array(F.collect_set("extraction_method")).alias("extraction_methods"),
        )
        .withColumn("refreshed_at", F.current_timestamp())
    )
    profiles = (
        pages.withColumn("published_year", F.year("published_at"))
        .withColumn("published_quarter", F.quarter("published_at"))
        .groupBy("source", "ticker", "published_year", "published_quarter")
        .agg(
            F.countDistinct("source_uri").alias("document_count"),
            F.count(F.lit(1)).alias("page_count"),
            F.sum(F.when(F.col("has_text_layer"), 1).otherwise(0)).cast("long").alias("native_text_pages"),
            F.sum(F.when(~F.col("has_text_layer"), 1).otherwise(0)).cast("long").alias("ocr_pages"),
            F.sum(F.when(F.col("table_count") > 0, 1).otherwise(0)).cast("long").alias("table_pages"),
            F.avg("confidence_mean").alias("mean_ocr_confidence"),
        )
        .withColumn("profile_id", F.sha2(F.concat_ws("|", "source", F.coalesce("ticker", F.lit("")),
                                                       F.coalesce(F.col("published_year").cast("string"), F.lit("")),
                                                       F.coalesce(F.col("published_quarter").cast("string"), F.lit(""))), 256))
        .withColumn("refreshed_at", F.current_timestamp())
        .select("profile_id", "source", "ticker", "published_year", "published_quarter", "document_count", "page_count",
                "native_text_pages", "ocr_pages", "table_pages", "mean_ocr_confidence", "refreshed_at")
    )
    return (
        _merge(spark, documents, "nessie.gold.document_quality", "source_uri"),
        _merge(spark, profiles, "nessie.gold.extraction_profile_by_period", "profile_id"),
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--layer", choices=("silver", "gold", "all"), default="all")
    args = parser.parse_args()
    spark = _iceberg_spark()
    try:
        silver_counts = (0, 0, 0)
        gold_counts = (0, 0)
        if args.layer in {"silver", "all"}:
            silver_counts = _silver(spark, args.run_id)
        financial_counts = (0, 0, 0)
        if args.layer in {"gold", "all"}:
            financial_counts = build_financial_semantics(spark, args.run_id)
        if args.layer in {"gold", "all"} and (args.layer == "gold" or sum(silver_counts) > 0):
            gold_counts = _gold(spark)
        print(json.dumps({
            "status": "completed", "run_id": args.run_id,
            "silver_pages_merged": silver_counts[0], "silver_blocks_merged": silver_counts[1],
            "silver_table_rows_merged": silver_counts[2], "gold_documents_merged": gold_counts[0],
            "gold_period_profiles_merged": gold_counts[1],
            "silver_financial_facts_merged": financial_counts[0],
            "gold_financial_metrics_merged": financial_counts[1],
            "gold_financial_health_features_merged": financial_counts[2],
        }))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
