"""Export compact EDA aggregates from the current Nessie/Iceberg lakehouse."""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import functions as F

from bronze_extract import _iceberg_spark, _s3_client


def _records(frame) -> list[dict]:
    return [row.asDict(recursive=True) for row in frame.collect()]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True, help="Run ID just ingested; recorded in snapshot metadata")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--output-uri")
    args = parser.parse_args()
    if bool(args.output) == bool(args.output_uri):
        parser.error("provide exactly one of --output or --output-uri")

    spark = _iceberg_spark()
    try:
        bronze = spark.table("nessie.bronze.pdf_pages")
        pages = spark.table("nessie.silver.pdf_pages")
        blocks = spark.table("nessie.silver.text_blocks")
        rows = spark.table("nessie.silver.table_rows")
        documents = spark.table("nessie.gold.document_quality")
        profiles = spark.table("nessie.gold.extraction_profile_by_period")
        financial_facts = spark.table("nessie.silver.financial_statement_facts")
        financial_metrics = spark.table("nessie.gold.financial_metrics")
        financial_validations = spark.table("nessie.gold.financial_validations")
        financial_health = spark.table("nessie.gold.financial_health_features")

        snapshot = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "included_run_id": args.run_id,
            "tables": {
                "nessie.bronze.pdf_pages": bronze.count(),
                "nessie.silver.pdf_pages": pages.count(),
                "nessie.silver.text_blocks": blocks.count(),
                "nessie.silver.table_rows": rows.count(),
                "nessie.gold.document_quality": documents.count(),
                "nessie.gold.extraction_profile_by_period": profiles.count(),
                "nessie.silver.financial_statement_facts": financial_facts.count(),
                "nessie.gold.financial_metrics": financial_metrics.count(),
                "nessie.gold.financial_validations": financial_validations.count(),
                "nessie.gold.financial_health_features": financial_health.count(),
            },
            "documents_by_month": _records(
                pages.where(F.col("published_at").isNotNull())
                .withColumn("month", F.date_format("published_at", "yyyy-MM"))
                .groupBy("month").agg(F.countDistinct("source_uri").alias("documents"))
                .orderBy("month")
            ),
            "top_tickers": _records(
                documents.where(F.col("ticker").isNotNull())
                .groupBy("ticker").agg(F.countDistinct("source_uri").alias("documents"))
                .orderBy(F.desc("documents"), "ticker").limit(20)
            ),
            "extraction_methods": _records(
                pages.groupBy("extraction_method").count().orderBy(F.desc("count"))
            ),
            "text_layer_mix": _records(pages.groupBy("has_text_layer").count().orderBy("has_text_layer")),
            "ocr_confidence_bins": _records(
                pages.where((~F.col("has_text_layer")) & F.col("confidence_mean").isNotNull())
                .withColumn("bin", (F.floor(F.col("confidence_mean") * 20) / 20).cast("double"))
                .groupBy("bin").count().orderBy("bin")
            ),
            "quality_rules": _records(pages.groupBy("text_quality_rule").count().orderBy(F.desc("count"))),
            "table_coverage": _records(
                pages.groupBy("extraction_method")
                .agg(F.count("*").alias("pages"),
                     F.sum(F.when(F.col("table_count") > 0, 1).otherwise(0)).alias("pages_with_tables"))
                .withColumn("table_page_share", F.col("pages_with_tables") / F.col("pages"))
                .orderBy("extraction_method")
            ),
            "document_page_counts": _records(
                documents.select("page_count").orderBy("page_count")
            ),
            "quality_summary": _records(pages.agg(
                F.count("*").alias("pages"),
                F.sum(F.when(~F.col("ticker_valid"), 1).otherwise(0)).alias("invalid_or_missing_ticker"),
                F.sum(F.when(~F.col("published_at_valid"), 1).otherwise(0)).alias("invalid_or_missing_date"),
                F.sum(F.when(F.col("text_quality_rule") == "empty_text", 1).otherwise(0)).alias("empty_text"),
                F.sum(F.when(F.col("text_quality_rule") == "short_text_review", 1).otherwise(0)).alias("short_text_review"),
            )),
            "block_quality": _records(blocks.agg(
                F.count("*").alias("text_blocks"),
                F.sum(F.when(~F.col("bbox_valid"), 1).otherwise(0)).alias("invalid_bounding_boxes"),
            )),
            "table_row_count": rows.count(),
            "financial_facts_by_status": _records(
                financial_facts.groupBy("reliability_status").count().orderBy("reliability_status")
            ),
            "financial_metrics_by_status": _records(
                financial_metrics.groupBy("reliability_status").count().orderBy("reliability_status")
            ),
            "financial_validations_by_status": _records(
                financial_validations.groupBy("validation_status").count().orderBy("validation_status")
            ),
            "financial_validation_examples": _records(
                financial_validations.where(F.col("validation_status") == "failed")
                .orderBy("source_uri", "statement_type", "validation_rule").limit(100)
            ),
            "financial_validation_fact_inputs": _records(
                financial_facts.where(F.col("canonical_metric").isin(
                    "current_assets", "noncurrent_assets", "total_assets", "total_liabilities",
                    "equity", "total_liabilities_and_equity", "net_revenue", "cost_of_sales", "gross_profit"))
                .select("ticker", "source_uri", "page_number", "table_index", "row_index", "statement_type",
                        "period_role", "reporting_period_end", "account_code", "account_label", "canonical_metric",
                        "raw_value", "normalized_value", "column_header", "reliability_status", "review_reasons")
                .orderBy("source_uri", "statement_type", "page_number", "row_index").limit(300)
            ),
            "financial_review_reasons": _records(
                financial_facts.where(F.col("reliability_status") == "needs_review")
                .withColumn("review_reason", F.explode(F.split(F.col("review_reasons"), ";")))
                .where(F.length(F.trim("review_reason")) > 0)
                .groupBy("review_reason").agg(F.count("*").alias("facts"),
                    F.countDistinct("source_uri").alias("documents"))
                .orderBy(F.desc("facts"), "review_reason")
            ),
            "financial_excluded_table_reasons": _records(
                financial_facts.where(F.col("reliability_status") == "excluded_non_statement_table")
                .withColumn("review_reason", F.explode(F.split(F.col("review_reasons"), ";")))
                .where(F.length(F.trim("review_reason")) > 0)
                .groupBy("review_reason").agg(F.count("*").alias("facts"),
                    F.countDistinct("source_uri").alias("documents"))
                .orderBy(F.desc("facts"), "review_reason")
            ),
            "financial_review_patterns": _records(
                financial_facts.where(F.col("reliability_status") == "needs_review")
                .groupBy("statement_type", "account_label", "column_header", "review_reasons")
                .agg(F.count("*").alias("facts"), F.countDistinct("source_uri").alias("documents"))
                .orderBy(F.desc("facts"), "statement_type", "account_label").limit(80)
            ),
            "financial_review_samples": _records(
                financial_facts.where(F.col("reliability_status") == "needs_review")
                .select("ticker", "statement_type", "account_code", "account_label", "raw_value",
                        "column_header", "period_role", "mapping_status", "parse_status", "unit_status",
                        "period_status", "source_uri", "page_number", "table_index", "row_index", "review_reasons")
                .orderBy("ticker", "source_uri", "page_number", "table_index", "row_index")
                .limit(200)
            ),
            "financial_health_feature_status": _records(
                financial_health.groupBy("reliability_status")
                .agg(F.count("*").alias("documents"), F.avg("feature_coverage").alias("mean_feature_coverage"))
                .orderBy("reliability_status")
            ),
            "financial_health_feature_coverage": _records(
                financial_health.agg(*[F.sum(F.when(F.col(c).isNotNull(), 1).otherwise(0)).alias(c)
                    for c in ("current_ratio", "quick_ratio_ex_inventory", "cash_ratio", "liabilities_to_assets",
                              "liabilities_to_equity", "gross_margin", "operating_margin", "net_margin",
                              "roa_average_assets", "roe_average_equity", "operating_cashflow_to_net_income",
                              "operating_cashflow_to_current_liabilities")])
            ),
            "financial_health_feature_examples": _records(
                financial_health.select("ticker", "reporting_scope", "source_uri", "reporting_period_end", "flow_period_role", "currency",
                    "current_ratio", "quick_ratio_ex_inventory", "cash_ratio", "liabilities_to_assets",
                    "liabilities_to_equity", "gross_margin", "operating_margin", "net_margin",
                    "roa_average_assets", "roe_average_equity", "operating_cashflow_to_net_income",
                    "operating_cashflow_to_current_liabilities", "feature_coverage", "reliability_status")
                .orderBy("ticker", "reporting_period_end").limit(100)
            ),
            "top_mapped_financial_metrics": _records(
                financial_facts.where(F.col("canonical_metric").isNotNull())
                .groupBy("canonical_metric", "canonical_label")
                .agg(F.countDistinct("source_uri").alias("documents"), F.count("*").alias("values"))
                .orderBy(F.desc("documents"), "canonical_metric").limit(20)
            ),
        }
        body = json.dumps(snapshot, ensure_ascii=False, indent=2, default=str).encode("utf-8")
        if args.output_uri:
            parsed = urlparse(args.output_uri)
            if parsed.scheme not in {"s3", "s3a"} or not parsed.netloc or not parsed.path:
                raise ValueError(f"Expected an s3://bucket/key output URI, got {args.output_uri!r}")
            _s3_client().put_object(
                Bucket=parsed.netloc, Key=parsed.path.lstrip("/"), Body=body,
                ContentType="application/json; charset=utf-8",
            )
            destination = args.output_uri
        else:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_bytes(body)
            destination = str(args.output)
        print(json.dumps({"status": "completed", "output": destination,
                          "table_counts": snapshot["tables"]}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
