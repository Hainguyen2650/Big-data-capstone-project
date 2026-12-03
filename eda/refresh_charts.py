"""Generate shareable quality charts from a Spark-exported Iceberg snapshot."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns


def build_charts(snapshot_path: Path, output_dir: Path) -> dict:
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    output_dir.mkdir(parents=True, exist_ok=True)
    sns.set_theme(style="whitegrid", palette="deep")

    monthly = pd.DataFrame(snapshot["documents_by_month"])
    if not monthly.empty:
        fig, ax = plt.subplots(figsize=(11, 5))
        sns.lineplot(data=monthly, x="month", y="documents", marker="o", ax=ax)
        ax.set(title="Documents by publication month", xlabel="Month", ylabel="Unique documents")
        ax.tick_params(axis="x", rotation=45)
        fig.tight_layout()
        fig.savefig(output_dir / "01_documents_by_month.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    tickers = pd.DataFrame(snapshot["top_tickers"])
    if not tickers.empty:
        fig, ax = plt.subplots(figsize=(8, 7))
        sns.barplot(data=tickers, x="documents", y="ticker", color="#b5122b", ax=ax)
        ax.set(title="Top 20 tickers by document count", xlabel="Documents", ylabel="Ticker")
        fig.tight_layout()
        fig.savefig(output_dir / "02_top_tickers.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    methods = pd.DataFrame(snapshot["extraction_methods"])
    if not methods.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        sns.barplot(data=methods, x="count", y="extraction_method", color="#3977a8", ax=ax)
        ax.set(title="Pages by extraction method", xlabel="Pages", ylabel="Method")
        fig.tight_layout()
        fig.savefig(output_dir / "03_extraction_methods.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    text_layer = pd.DataFrame(snapshot["text_layer_mix"])
    if not text_layer.empty:
        values = text_layer["count"].tolist()
        labels = ["Needs OCR" if not value else "Has text layer" for value in text_layer["has_text_layer"]]
        fig, ax = plt.subplots(figsize=(6, 6))
        ax.pie(values, labels=labels, autopct="%1.1f%%", startangle=90)
        ax.set_title("Pages with native text vs OCR")
        fig.tight_layout()
        fig.savefig(output_dir / "04_text_layer_mix.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    confidence = pd.DataFrame(snapshot["ocr_confidence_bins"])
    if not confidence.empty:
        confidence["confidence_range"] = confidence["bin"].map(lambda x: f"{x:.2f}–{min(x + 0.05, 1):.2f}")
        fig, ax = plt.subplots(figsize=(10, 5))
        sns.barplot(data=confidence, x="confidence_range", y="count", color="#3977a8", ax=ax)
        ax.set(title="OCR page confidence distribution", xlabel="Mean confidence", ylabel="Pages")
        ax.tick_params(axis="x", rotation=45)
        fig.tight_layout()
        fig.savefig(output_dir / "05_ocr_confidence.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    quality = pd.DataFrame(snapshot["quality_rules"])
    if not quality.empty:
        fig, ax = plt.subplots(figsize=(8, 5))
        sns.barplot(data=quality, x="count", y="text_quality_rule", color="#d28b26", ax=ax)
        ax.set(title="Text quality rule outcomes", xlabel="Pages", ylabel="Rule")
        fig.tight_layout()
        fig.savefig(output_dir / "06_quality_rules.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    coverage = pd.DataFrame(snapshot["table_coverage"])
    if not coverage.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        sns.barplot(data=coverage, x="table_page_share", y="extraction_method", color="#7d6ca8", ax=ax)
        ax.set(title="Share of pages with detected tables", xlabel="Page share", ylabel="Extraction method")
        fig.tight_layout()
        fig.savefig(output_dir / "07_table_page_share.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    page_counts = pd.DataFrame(snapshot["document_page_counts"])
    if not page_counts.empty:
        fig, ax = plt.subplots(figsize=(9, 5))
        sns.histplot(data=page_counts, x="page_count", bins=25, color="#4e8b65", ax=ax)
        ax.set(title="Pages per document", xlabel="Pages", ylabel="Documents")
        fig.tight_layout()
        fig.savefig(output_dir / "08_document_page_counts.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    for source_key, title, category, filename in (
        ("financial_facts_by_status", "Normalized financial facts by review status", "reliability_status", "09_financial_fact_status.png"),
        ("financial_metrics_by_status", "Gold financial metrics by reliability status", "reliability_status", "10_financial_metric_status.png"),
        ("financial_validations_by_status", "Accounting checks by result", "validation_status", "11_financial_validation_status.png"),
    ):
        frame = pd.DataFrame(snapshot.get(source_key, []))
        if not frame.empty:
            fig, ax = plt.subplots(figsize=(9, 5))
            sns.barplot(data=frame, x="count", y=category, color="#3977a8", ax=ax)
            ax.set(title=title, xlabel="Rows", ylabel="Status")
            fig.tight_layout()
            fig.savefig(output_dir / filename, dpi=160, bbox_inches="tight")
            plt.close(fig)

    metrics = pd.DataFrame(snapshot.get("top_mapped_financial_metrics", []))
    if not metrics.empty:
        fig, ax = plt.subplots(figsize=(10, 7))
        sns.barplot(data=metrics, x="documents", y="canonical_label", color="#7d6ca8", ax=ax)
        ax.set(title="Documents with mapped financial metrics", xlabel="Documents", ylabel="Metric")
        fig.tight_layout()
        fig.savefig(output_dir / "12_top_financial_metrics.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    review = pd.DataFrame(snapshot.get("financial_review_reasons", []))
    if not review.empty:
        review = review.sort_values("facts", ascending=False).head(12)
        fig, ax = plt.subplots(figsize=(10, 7))
        sns.barplot(data=review, x="facts", y="review_reason", color="#c47a29", ax=ax)
        ax.set(title="Why source facts need review", xlabel="Fact values", ylabel="Review reason")
        fig.tight_layout()
        fig.savefig(output_dir / "13_financial_review_reasons.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    coverage = snapshot.get("financial_health_feature_coverage", [])
    if coverage:
        coverage_frame = pd.DataFrame([
            {"feature": name.replace("_", " "), "documents": count}
            for name, count in coverage[0].items()
        ])
        coverage_frame = coverage_frame.sort_values("documents", ascending=True)
        fig, ax = plt.subplots(figsize=(10, 7))
        sns.barplot(data=coverage_frame, x="documents", y="feature", color="#3977a8", ax=ax)
        ax.set(title="Real documents with calculable health features", xlabel="Documents", ylabel="Feature")
        fig.tight_layout()
        fig.savefig(output_dir / "14_financial_feature_coverage.png", dpi=160, bbox_inches="tight")
        plt.close(fig)

    summary = {
        "snapshot": str(snapshot_path),
        "generated_at_utc": snapshot["generated_at_utc"],
        "included_run_id": snapshot["included_run_id"],
        "tables": snapshot["tables"],
        "quality_summary": snapshot["quality_summary"],
        "block_quality": snapshot["block_quality"],
        "table_row_count": snapshot["table_row_count"],
        "financial_facts_by_status": snapshot.get("financial_facts_by_status", []),
        "financial_metrics_by_status": snapshot.get("financial_metrics_by_status", []),
        "financial_validations_by_status": snapshot.get("financial_validations_by_status", []),
        "top_mapped_financial_metrics": snapshot.get("top_mapped_financial_metrics", []),
        "financial_review_reasons": snapshot.get("financial_review_reasons", []),
        "financial_health_feature_status": snapshot.get("financial_health_feature_status", []),
        "financial_health_feature_coverage": snapshot.get("financial_health_feature_coverage", []),
        "financial_review_patterns": snapshot.get("financial_review_patterns", []),
        "financial_health_feature_examples": snapshot.get("financial_health_feature_examples", []),
        "charts_written": sorted(path.name for path in output_dir.glob("*.png")),
    }
    (output_dir / "lakehouse_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return summary


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, default=Path("eda/data/lakehouse_snapshot.json"))
    parser.add_argument("--output-dir", type=Path, default=Path("eda/output"))
    args = parser.parse_args()
    print(json.dumps(build_charts(args.snapshot, args.output_dir), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
