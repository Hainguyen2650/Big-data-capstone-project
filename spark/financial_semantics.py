"""Conservatively normalize financial-statement table rows with lineage and review flags."""
from __future__ import annotations

import csv
import re
import unicodedata
from urllib.parse import unquote
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    ArrayType, BooleanType, DateType, DecimalType, IntegerType, StringType, StructField, StructType,
)

TAXONOMY_VERSION = "vn-financial-labels-2026-12-v10"
AMOUNT_TYPE = DecimalType(38, 4)
VALUE_KEYS = [
    "total_assets", "current_assets", "noncurrent_assets", "total_liabilities_and_equity",
    "net_revenue", "cost_of_sales", "gross_profit",
]


def _normalize(value: str | None) -> str:
    if not value:
        return ""
    value = value.replace("đ", "d").replace("Đ", "D")
    value = unicodedata.normalize("NFKD", value)
    value = "".join(char for char in value if not unicodedata.combining(char)).lower()
    return re.sub(r"[^a-z0-9]+", " ", value).strip()


def _is_non_account_row(label: str | None) -> bool:
    text = _normalize(label)
    text = re.sub(r"^\s*(?:[a-d]|[ivxlcdm]{1,5})\s+", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    if not text or re.fullmatch(r"\d+", text):
        return True
    if re.fullmatch(r"[a-z]|[ivxlcdm]{1,5}", text) or len(text) > 180:
        # Narrative accounting-policy text and roman/letter section markers
        # are often joined into a table cell by OCR, never account labels.
        return True
    # OCR frequently emits the report title, date, unit, and repeated column
    # headings as data rows when the PDF has no repeated header on later pages.
    if text in {"vnd", "usd", "eur", "vnd vnd", "usd usd", "eur eur"}:
        return True
    if any(token in text for token in (
        "ky ke toan", "for the period ended", "for the six month period ended",
        "for the six months ended", "current period previous period",
        "previous periods", "current period", "previous period",
        "so cuoi ky", "so dau ky", "so cuoi nam", "so dau nam",
        "tai ngay dau nam", "tai ngay cuoi nam",
        "thuyet minh", "account code", "resources",
        "luu chuyen tien tu hoat dong dau tu", "luu chuyen tien tu hoat dong tai chinh",
    )):
        return True
    if any(token in text for token in (
        "joint stock company", "company limited", "one member company limited",
        "limited liability company", "company ltd", "co ltd", "related party of",
    )) or text.endswith(" company"):
        return True
    if re.fullmatch(r"(?:\d{1,2}[./-]){2}\d{2,4}", text):
        return True
    return text in {"tai san", "assets", "asset", "chi tieu", "items", "item",
                    "liabilities", "equity", "liabilities and equity", "nguon von"}


def _taxonomy_rules() -> list[tuple[str, str, str, str]]:
    path = Path(__file__).with_name("financial_account_taxonomy.csv")
    rules: list[tuple[str, str, str, str]] = []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            for alias in row["aliases"].split(";"):
                normalized = _normalize(alias)
                if normalized:
                    rules.append((row["statement_type"], normalized,
                                  row["canonical_metric"], row["canonical_label"]))
    return sorted(rules, key=lambda item: len(item[1]), reverse=True)


_RULES = _taxonomy_rules()
_STATEMENTS_BY_ALIAS: dict[str, set[str]] = {}
for _rule_statement, _rule_alias, _rule_metric, _rule_label in _RULES:
    _STATEMENTS_BY_ALIAS.setdefault(_rule_alias, set()).add(_rule_statement)

# Standard Vietnamese B01-DN / B02-DN / B03-DN statement codes. These are a
# fallback only when the OCR label cannot be mapped; source labels still win.
_CODE_METRICS = {
    "balance_sheet": {
        "100": "current_assets", "110": "cash_and_cash_equivalents", "120": "short_term_investments",
        "130": "short_term_receivables", "131": "short_term_trade_receivables",
        "132": "short_term_advance_to_suppliers", "136": "short_term_other_receivables",
        "140": "inventory", "150": "other_current_assets", "151": "short_term_prepayments",
        "152": "short_term_vat_receivable",
        "200": "noncurrent_assets", "210": "long_term_receivables", "220": "fixed_assets",
        "230": "investment_property", "240": "construction_in_progress", "250": "long_term_investments",
        "252": "investment_in_associates", "261": "long_term_prepayments",
        "253": "equity_investments_in_other_entities", "260": "other_noncurrent_assets",
        "270": "total_assets", "280": "total_assets",
        "300": "total_liabilities", "310": "current_liabilities", "330": "long_term_liabilities",
        "400": "equity", "411": "owners_contributed_capital",
        "430": "total_liabilities_and_equity", "440": "total_liabilities_and_equity",
    },
    "income_statement": {
        "10": "net_revenue", "20": "gross_profit", "21": "financial_income", "22": "financial_expense",
        "23": "selling_expense", "24": "administrative_expense", "30": "operating_profit",
        "31": "other_income", "32": "other_expense", "50": "profit_before_tax", "60": "profit_after_tax",
    },
    "cash_flow": {
        "01": "profit_before_tax", "02": "depreciation_and_amortization", "06": "interest_paid",
        "09": "change_in_receivables", "10": "change_in_inventory", "11": "change_in_prepaid_expenses",
        "12": "change_in_payables", "14": "interest_paid", "15": "corporate_income_tax_paid",
        "20": "operating_cash_flow", "30": "investing_cash_flow", "40": "financing_cash_flow",
        "50": "net_change_in_cash", "60": "beginning_cash", "70": "ending_cash",
    },
}
_CANONICAL_LABEL_BY_METRIC = {metric: label for _statement, _alias, metric, label in _RULES}


def _statement_type(value: str | None) -> str:
    text = _normalize(value)
    if "luu chuyen tien te" in text or "cash flow" in text:
        return "cash_flow"
    if ("ket qua hoat dong kinh doanh" in text or "income statement" in text
            or ("doanh thu thuan" in text and "gia von hang ban" in text)
            or any(token in text for token in (
                "net revenue", "gross profit", "financial income", "financial expenses",
                "operating profit", "profit before tax", "profit after tax",
                "general and administration expenses", "cost of goods sold",
                "doanh thu ban hang", "loi nhuan sau thue",
            ))):
        return "income_statement"
    if ("bang can doi ke toan" in text or "balance sheet" in text
            or "statement of financial position" in text or "tinh hinh tai chinh" in text
            or "tai san ngan han" in text or "tai san dai han" in text
            or "tong cong tai san" in text):
        return "balance_sheet"
    return "unknown"


def _reporting_scope(value: str | None) -> str:
    """Separate consolidated and parent-only reports before cross-document joins."""
    decoded = unquote(value or "")
    path_text = _normalize(decoded.rsplit("/", 1)[-1])
    text = _normalize(decoded)
    if any(token in path_text for token in ("rieng", "separate", "parent company", "company only")) \
            or re.search(r"\bme\b", path_text):
        return "separate"
    if any(token in path_text for token in ("hop nhat", "consolidated", "consolidate", "group financial", "bctc hn")):
        return "consolidated"
    has_separate = any(token in text for token in ("bao cao rieng", "rieng", "cong ty me", "parent company", "separate", "standalone"))
    has_consolidated = any(token in text for token in ("hop nhat", "consolidated", "consolidate", "group financial"))
    if has_separate and not has_consolidated:
        return "separate"
    if has_consolidated and not has_separate:
        return "consolidated"
    return "unknown"


def _is_header(cells: list[str] | None) -> bool:
    text = _normalize(" ".join(str(cell or "") for cell in (cells or [])))
    return len(cells or []) >= 4 and (
        ("ma so" in text and ("thuyet minh" in text or "so cuoi" in text))
        or any(token in text for token in ("ky nay", "ky truoc", "current period", "previous period"))
    )


def _clean_account_label(label: str | None) -> tuple[str, str]:
    normalized = _normalize(label)
    cleaned = re.sub(r"\([^)]*\)", " ", normalized)
    cleaned = re.sub(r"\b\d+\b", " ", cleaned)
    cleaned = re.sub(r"^\s*(?:[a-d]|[ivxlcdm]{1,5})\s+", "", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return normalized, cleaned


def _statement_type_from_account(current: str | None, label: str | None) -> str | None:
    """Resolve misclassified continuation/note pages from a unique full label.

    Only switch statement type when the current type has no exact taxonomy
    match and the label maps to exactly one other statement category.
    """
    normalized, cleaned = _clean_account_label(label)
    if not cleaned:
        return current
    matched_statements = _STATEMENTS_BY_ALIAS.get(normalized, set()) | _STATEMENTS_BY_ALIAS.get(cleaned, set())
    if current in matched_statements or len(matched_statements) != 1:
        return current
    matched = next(iter(matched_statements))
    if current == "cash_flow" and matched == "balance_sheet" and cleaned in {
        "cash", "cash equivalents", "cash and cash equivalents",
    }:
        return current
    if len(cleaned) >= 10 and matched != current:
        return matched
    return current


def _table_column_map(cells: list[str] | None, statement: str | None,
                      data_cells: list[str] | None) -> tuple[int, int, list[int], bool]:
    """Identify account/code/value columns from table headers, never from fixed offsets."""
    cells = cells or []
    labels = [_normalize(str(cell or "")) for cell in cells]
    label_idx = next((i for i, label in enumerate(labels)
        if any(token in label for token in ("chi tieu", "item", "description", "account name", "account title"))), -1)
    code_idx = next((i for i, label in enumerate(labels)
        if "ma so" in label or label == "code" or "account code" in label), -1)
    value_indices = [i for i, label in enumerate(cells) if _period_role(statement, str(label or "")) != "unknown"]
    has_header = label_idx >= 0 or code_idx >= 0 or bool(value_indices)
    if not cells:
        return 1, 2, list(range(3, len(data_cells or []))), False
    if label_idx < 0 and code_idx > 0:
        label_idx = code_idx - 1
    if label_idx < 0:
        label_idx = 0
    if not value_indices:
        start = max(label_idx, code_idx) + 1
        value_indices = list(range(start, len(cells))) if start < len(cells) else []
    # OCR table extraction can leave an empty first cell or omit a blank
    # "Thuyết minh" column. If the inherited label index points at an empty
    # slot, recover the first non-empty textual cell (normally the account
    # label) rather than emitting thousands of blank-label facts.
    data_cells = data_cells or []
    if data_cells and (label_idx >= len(data_cells) or not str(data_cells[label_idx] or "").strip()):
        row_code_idx = next((i for i, cell in enumerate(data_cells)
                             if re.fullmatch(r"\s*\d{3}\s*", str(cell or ""))), -1)
        text_indices = [i for i, cell in enumerate(data_cells)
                        if str(cell or "").strip()
                        and not re.fullmatch(r"\s*[\d.,()\-]+\s*", str(cell or ""))]
        before_values = [i for i in text_indices if i < (row_code_idx if row_code_idx >= 0 else len(data_cells))]
        if before_values:
            label_idx = before_values[0]
        elif text_indices:
            label_idx = text_indices[0]
        if row_code_idx >= 0:
            code_idx = row_code_idx
    return label_idx, code_idx, value_indices, has_header


def _canonical_metric(statement: str | None, label: str | None, code: str | None = None) -> str | None:
    normalized, cleaned = _clean_account_label(label)
    # Drop statement-section prefixes (A/B/C, I/II/III), printed codes, and
    # arithmetic notes such as "(280 = 100 + 200)" before exact alias matching.
    for rule_statement, alias, metric, _label in _RULES:
        if rule_statement == statement and (normalized == alias or cleaned == alias):
            return metric
    if statement and code:
        return _CODE_METRICS.get(statement, {}).get(str(code).strip())
    return None


def _account_semantics(statement: str | None, label: str | None,
                       code: str | None) -> tuple[str, str | None, str | None, str]:
    """Resolve statement type, metric, canonical label and mapping provenance once."""
    resolved_statement = _statement_type_from_account(statement, label) or "unknown"
    metric_from_label = _canonical_metric(resolved_statement, label)
    metric = metric_from_label or _canonical_metric(resolved_statement, label, code)
    mapping_status = ("unmapped_label" if metric is None else
                      "mapped_by_label" if metric_from_label is not None else "mapped_by_account_code")
    return (resolved_statement, metric, _CANONICAL_LABEL_BY_METRIC.get(metric) if metric else None,
            mapping_status)


def _canonical_label(statement: str | None, label: str | None, code: str | None = None) -> str | None:
    metric = _canonical_metric(statement, label, code)
    return _CANONICAL_LABEL_BY_METRIC.get(metric) if metric else None


def _period_role(statement: str | None, header: str | None) -> str:
    text = _normalize(header)
    if not text:
        return "unknown"
    if "luy ke" in text or "year to date" in text:
        return "year_to_date"
    if any(token in text for token in ("nam nay", "current year", "this year")):
        return "current_period" if statement != "balance_sheet" else "closing_balance"
    if any(token in text for token in ("nam truoc", "previous year", "prior year", "last year")):
        return "comparative_period" if statement != "balance_sheet" else "opening_balance"
    if any(token in text for token in ("so cuoi", "ky nay", "current period", "closing balance")):
        return "closing_balance" if statement == "balance_sheet" else "current_period"
    if any(token in text for token in ("so dau nam", "opening balance")):
        return "opening_balance" if statement == "balance_sheet" else "comparative_period"
    if any(token in text for token in ("so dau ky", "ky truoc", "cung ky nam truoc", "previous period")):
        return "opening_balance" if statement == "balance_sheet" else "comparative_period"
    return "unknown"


def _unit_info(text: str | None) -> tuple[str, str, Decimal | None, bool]:
    normalized = _normalize(text)
    if "usd" in normalized or "do la my" in normalized:
        return "USD", "unit", Decimal("1"), True
    if "eur" in normalized or "euro" in normalized:
        return "EUR", "unit", Decimal("1"), True
    if "thousand vnd" in normalized or "thousand dong" in normalized or "nghin dong" in normalized or "ngan dong" in normalized:
        return "VND", "thousand_vnd", Decimal("1000"), True
    if "million vnd" in normalized or "million dong" in normalized or "trieu dong" in normalized:
        return "VND", "million_vnd", Decimal("1000000"), True
    if "billion vnd" in normalized or "billion dong" in normalized or "ty dong" in normalized:
        return "VND", "billion_vnd", Decimal("1000000000"), True
    if "vnd" in normalized or re.search(r"\bdong\b", normalized):
        return "VND", "vnd", Decimal("1"), True
    return None, "unknown", None, False


def _parse_amount(raw: str | None) -> Decimal | None:
    if raw is None:
        return None
    value = raw.strip().replace("\u00a0", " ")
    if not value:
        return None
    if "\n" in value or "\r" in value:
        # OCR sometimes merges the account row and the following numeric row
        # into one cell. Keep the first parseable amount and tag the inference.
        for line in value.splitlines():
            if line.strip():
                amount = _parse_amount(line.strip())
                if amount is not None:
                    return amount
        return None
    # In financial statements a dash conventionally denotes nil. This is tagged
    # as inferred_zero_dash in parse_status so it is never confused with OCR 0.
    if value in {"-", "—", "–"}:
        return Decimal("0")
    negative = value.startswith("(") and value.endswith(")")
    value = value.strip("() ").replace(" ", "")
    value = re.sub(r"[^0-9,.-]", "", value)
    if not value or not re.search(r"\d", value):
        return None
    if value.startswith("-"):
        negative = not negative
        value = value[1:]
    if "," in value and "." in value:
        last = max(value.rfind(","), value.rfind("."))
        suffix = len(value) - last - 1
        if suffix in (1, 2):
            decimal_mark = value[last]
            thousands_mark = "." if decimal_mark == "," else ","
            value = value.replace(thousands_mark, "").replace(decimal_mark, ".")
        elif suffix == 3:
            value = value.replace(",", "").replace(".", "")
        else:
            return None
    elif "," in value or "." in value:
        mark = "," if "," in value else "."
        chunks = value.split(mark)
        if len(chunks) > 2:
            if all(len(chunk) == 3 for chunk in chunks[1:]):
                value = "".join(chunks)
            else:
                return None
        elif len(chunks) == 2:
            if len(chunks[1]) == 3:
                value = "".join(chunks)
            elif len(chunks[1]) in (1, 2):
                value = chunks[0] + "." + chunks[1]
            else:
                return None
    try:
        number = Decimal(value)
        if not number.is_finite():
            return None
        return -number if negative else number
    except InvalidOperation:
        return None


def _period_info(text: str | None, role: str | None, statement: str | None) -> tuple[date | None, date | None, int | None, int | None, str]:
    normalized = _normalize(text)
    raw_text = text or ""
    as_of = None
    match = re.search(r"tai ngay (\d{1,2}) thang (\d{1,2}) nam (\d{4})", normalized)
    if match:
        try:
            as_of = date(int(match.group(3)), int(match.group(2)), int(match.group(1)))
        except ValueError:
            pass
    if as_of is None:
        match = re.search(r"\b(\d{1,2})[/.](\d{1,2})[/.](\d{4})\b", raw_text)
        if match:
            try:
                as_of = date(int(match.group(3)), int(match.group(2)), int(match.group(1)))
            except ValueError:
                pass
    if as_of is None:
        english_months = {"jan": 1, "january": 1, "feb": 2, "february": 2, "mar": 3,
            "march": 3, "apr": 4, "april": 4, "may": 5, "jun": 6, "june": 6,
            "jul": 7, "july": 7, "aug": 8, "august": 8, "sep": 9, "sept": 9,
            "september": 9, "oct": 10, "october": 10, "nov": 11, "november": 11,
            "dec": 12, "december": 12}
        match = re.search(r"\b(\d{1,2})\s+(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|sep(?:t|tember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\s+(20\d{2})\b", raw_text, re.I)
        if match:
            try:
                as_of = date(int(match.group(3)), english_months[match.group(2).lower()], int(match.group(1)))
            except ValueError:
                pass
    if statement == "balance_sheet" and as_of:
        if role == "opening_balance":
            return date(as_of.year, 1, 1), date(as_of.year, 1, 1), as_of.year, None, "recognized_opening_balance"
        if role == "closing_balance":
            return None, as_of, as_of.year, None, "recognized_as_of_date"
        return None, as_of, as_of.year, None, "date_found_role_unclear"
    if statement != "balance_sheet" and as_of:
        year = as_of.year - (1 if role == "comparative_period" else 0)
        end = date(year, as_of.month, as_of.day)
        if role == "year_to_date":
            return date(year, 1, 1), end, year, (as_of.month - 1) // 3 + 1, "recognized_year_to_date"
        start_month = 3 * ((as_of.month - 1) // 3) + 1
        start = date(year, start_month, 1)
        return start, end, year, (as_of.month - 1) // 3 + 1, "recognized_quarter_from_date"

    quarter = re.search(r"\bquy ([1-4]) (?:nam )?(20\d{2})\b", normalized)
    if not quarter:
        quarter = re.search(r"\bquy ([1-4])/(20\d{2})\b", normalized)
    if not quarter:
        quarter = re.search(r"\b(?:quarter|q)\s*([1-4])\s*(?:of\s*)?(20\d{2})\b", normalized)
    if quarter:
        q, year = int(quarter.group(1)), int(quarter.group(2))
        if role == "comparative_period":
            year -= 1
        start_month = 3 * (q - 1) + 1
        start = date(year, start_month, 1)
        end_month = start_month + 2
        end = date(year, end_month, (date(year + (end_month == 12), end_month % 12 + 1, 1) - date(year, end_month, 1)).days)
        if role == "year_to_date":
            return date(year, 1, 1), end, year, q, "recognized_year_to_date"
        return start, end, year, q, "recognized_quarter"

    half = re.search(r"\b(6|9) thang dau nam (20\d{2})\b", normalized)
    if half:
        months, year = int(half.group(1)), int(half.group(2))
        if role == "comparative_period":
            year -= 1
        month = months
        end = date(year, month, (date(year + (month == 12), month % 12 + 1, 1) - date(year, month, 1)).days)
        return date(year, 1, 1), end, year, (month - 1) // 3 + 1, "recognized_half_year"
    return None, None, None, None, "missing_reporting_period"


def _upsert(spark: SparkSession, frame: DataFrame, table: str, key: str,
            scoped_run_id: str | None = None) -> int:
    # Structured sources add lineage columns to the shared table contract.
    # OCR frames retain null provenance for fields they do not supply.
    for field in spark.table(table).schema.fields:
        if field.name not in frame.columns:
            frame = frame.withColumn(field.name, F.lit(None).cast(field.dataType))
    # Materialize once: Iceberg MERGE and the returned count otherwise replay
    # the full OCR/table parsing lineage several times.
    cached = frame.persist()
    row_count = cached.count()
    if row_count == 0:
        if scoped_run_id is not None:
            safe_run_id = scoped_run_id.replace("'", "''")
            spark.sql(f"DELETE FROM {table} WHERE processing_run_id = '{safe_run_id}'")
        cached.unpersist()
        return 0
    view = f"financial_{key}_{abs(hash(table))}"
    cached.createOrReplaceTempView(view)
    try:
        spark.sql(f"""MERGE INTO {table} t USING {view} s ON t.{key}=s.{key}
            WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
        if scoped_run_id is not None:
            safe_run_id = scoped_run_id.replace("'", "''")
            spark.sql(f"""DELETE FROM {table} WHERE processing_run_id = '{safe_run_id}'
                AND {key} NOT IN (SELECT {key} FROM {view})""")
    finally:
        spark.catalog.dropTempView(view)
        cached.unpersist()
    return row_count


def ensure_financial_tables(spark: SparkSession) -> None:
    """Create shared financial table contracts for OCR and structured sources."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS nessie.silver.financial_statement_facts (
        fact_id STRING NOT NULL, processing_run_id STRING NOT NULL, source STRING, source_uri STRING NOT NULL,
        disclosure_id STRING, ticker STRING, published_at TIMESTAMP, page_number INT NOT NULL,
        table_index INT NOT NULL, row_index INT NOT NULL, value_column_index INT NOT NULL,
        statement_type STRING NOT NULL, account_code STRING, account_label STRING NOT NULL,
        canonical_metric STRING, canonical_label STRING, taxonomy_version STRING NOT NULL,
        raw_value STRING, parsed_value DECIMAL(38,4), normalized_value DECIMAL(38,4),
        currency STRING, unit STRING, unit_multiplier DECIMAL(38,4), column_header STRING,
        period_role STRING, reporting_period_start DATE, reporting_period_end DATE,
        fiscal_year INT, fiscal_quarter INT, mapping_status STRING NOT NULL,
        parse_status STRING NOT NULL, unit_status STRING NOT NULL, period_status STRING NOT NULL,
        structure_status STRING NOT NULL, reliability_status STRING NOT NULL,
        review_reasons STRING, processed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(published_at))""")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.gold.financial_validations (
        validation_id STRING NOT NULL, processing_run_id STRING NOT NULL, source_uri STRING NOT NULL,
        statement_type STRING NOT NULL, reporting_period_end DATE, period_role STRING,
        validation_rule STRING NOT NULL, validation_status STRING NOT NULL,
        actual_value DECIMAL(38,4), expected_value DECIMAL(38,4), difference_value DECIMAL(38,4),
        tolerance_value DECIMAL(38,4), checked_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(reporting_period_end))""")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.gold.financial_metrics (
        fact_id STRING NOT NULL, processing_run_id STRING NOT NULL, source STRING, source_uri STRING NOT NULL,
        disclosure_id STRING, ticker STRING, published_at TIMESTAMP, statement_type STRING NOT NULL,
        canonical_metric STRING, canonical_label STRING, account_code STRING, account_label STRING,
        parsed_value DECIMAL(38,4), normalized_value DECIMAL(38,4), currency STRING, unit STRING,
        period_role STRING, reporting_period_start DATE, reporting_period_end DATE,
        fiscal_year INT, fiscal_quarter INT, page_number INT NOT NULL, table_index INT NOT NULL,
        row_index INT NOT NULL, value_column_index INT NOT NULL, column_header STRING,
        taxonomy_version STRING NOT NULL, reliability_status STRING NOT NULL,
        review_reasons STRING, processed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(published_at))""")
    spark.sql("""CREATE TABLE IF NOT EXISTS nessie.gold.financial_health_features (
        feature_id STRING NOT NULL, processing_run_id STRING NOT NULL, ticker STRING,
        source_uri STRING NOT NULL, reporting_scope STRING, reporting_period_end DATE, flow_period_role STRING,
        currency STRING, current_ratio DECIMAL(24,8), quick_ratio_ex_inventory DECIMAL(24,8),
        cash_ratio DECIMAL(24,8), liabilities_to_assets DECIMAL(24,8), liabilities_to_equity DECIMAL(24,8),
        gross_margin DECIMAL(24,8), operating_margin DECIMAL(24,8), net_margin DECIMAL(24,8),
        roa_average_assets DECIMAL(24,8), roe_average_equity DECIMAL(24,8),
        operating_cashflow_to_net_income DECIMAL(24,8), operating_cashflow_to_current_liabilities DECIMAL(24,8),
        feature_coverage INT NOT NULL, reliability_status STRING NOT NULL, review_reasons STRING,
        data_origin STRING NOT NULL, processed_at TIMESTAMP NOT NULL
    ) USING iceberg PARTITIONED BY (years(reporting_period_end))""")
    # Existing local Iceberg catalogs need the additive column before MERGE.
    try:
        spark.sql("ALTER TABLE nessie.gold.financial_health_features ADD COLUMNS (reporting_scope STRING)")
    except Exception as exc:
        if "already exists" not in str(exc).lower() and "duplicate" not in str(exc).lower():
            raise



def build_financial_semantics(spark: SparkSession, run_id: str) -> tuple[int, int, int]:
    """Build auditable normalized rows and document-level accounting checks for one run."""
    if not spark.catalog.tableExists("nessie.silver.table_rows"):
        return 0, 0, 0
    ensure_financial_tables(spark)

    run_pages = (
        spark.table("nessie.bronze.pdf_pages").where(F.col("processing_run_id") == run_id)
        .select("page_extract_id", "source_uri", "processing_run_id").distinct()
    )
    if not run_pages.take(1):
        return 0, 0, 0
    page_info = (
        spark.table("nessie.silver.pdf_pages").join(run_pages.select("source_uri").distinct(), "source_uri")
        .withColumn("page_context", F.concat_ws(" ", "title", "normalized_text"))
    )
    statement_udf = F.udf(_statement_type, StringType())
    period_udf = F.udf(_period_info, StructType([
        StructField("period_start", DateType()), StructField("period_end", DateType()),
        StructField("fiscal_year", IntegerType()), StructField("fiscal_quarter", IntegerType()),
        StructField("period_status", StringType()),
    ]))
    unit_doc_udf = F.udf(_unit_info, StructType([
        StructField("currency", StringType()), StructField("unit", StringType()),
        StructField("multiplier", AMOUNT_TYPE), StructField("recognized", BooleanType()),
    ]))
    page_info = (
        page_info.withColumn("statement_type", statement_udf("page_context"))
        .withColumn("page_period", period_udf("page_context", F.lit(None), F.col("statement_type")))
        .withColumn("page_unit", unit_doc_udf("page_context"))
    )
    statement_window = (Window.partitionBy("source_uri").orderBy(F.col("page_number").cast("int"))
                        .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    statement_timeline = (page_info.select("source_uri", "page_number", "statement_type").distinct()
        .withColumn("nearby_statement_type", F.last(
            F.when(F.col("statement_type") != "unknown", F.col("statement_type")), ignorenulls=True)
            .over(statement_window)))
    doc_info = page_info.groupBy("source_uri").agg(
        F.first("source", ignorenulls=True).alias("source"),
        F.first("disclosure_id", ignorenulls=True).alias("disclosure_id"),
        F.first("document_id", ignorenulls=True).alias("document_id"),
        F.first("ticker", ignorenulls=True).alias("balance_ticker"),
        F.first("published_at", ignorenulls=True).alias("published_at"),
        F.first(F.when(F.col("page_period.period_end").isNotNull(), F.col("page_period.period_end")), True).alias("doc_period_end"),
        F.first(F.when(F.col("page_period.period_start").isNotNull(), F.col("page_period.period_start")), True).alias("doc_period_start"),
        F.first(F.when(F.col("page_period.fiscal_year").isNotNull(), F.col("page_period.fiscal_year").cast("int")), True).alias("doc_fiscal_year"),
        F.first(F.when(F.col("page_period.fiscal_quarter").isNotNull(), F.col("page_period.fiscal_quarter").cast("int")), True).alias("doc_fiscal_quarter"),
        F.first(F.when(F.col("page_unit.recognized"), F.col("page_unit.currency")), True).alias("doc_currency"),
        F.first(F.when(F.col("page_unit.recognized"), F.col("page_unit.unit")), True).alias("doc_unit"),
        F.first(F.when(F.col("page_unit.recognized"), F.col("page_unit.multiplier")), True).alias("doc_unit_multiplier"),
        F.max(F.when(F.col("page_unit.recognized"), 1).otherwise(0)).alias("doc_unit_known"),
        F.concat_ws(" ", F.collect_list("page_context")).alias("document_context"),
    )
    scope_udf = F.udf(_reporting_scope, StringType())
    doc_info = (doc_info
        .withColumn("_uri_scope", scope_udf("source_uri"))
        .withColumn("_context_scope", scope_udf("document_context"))
        .withColumn("reporting_scope", F.when(F.col("_uri_scope") != "unknown", F.col("_uri_scope"))
                    .otherwise(F.col("_context_scope")))
        .drop("_uri_scope", "_context_scope"))
    rows = (
        spark.table("nessie.silver.table_rows").join(
            run_pages.select("page_extract_id", "processing_run_id"), "page_extract_id")
        .join(spark.table("nessie.silver.pdf_pages").select(
            "page_extract_id", "title", "normalized_text", "source"),
            "page_extract_id", "inner")
        .withColumn("page_context", F.concat_ws(" ", "title", "normalized_text"))
        .withColumn("statement_type", statement_udf("page_context"))
        .join(doc_info.select("source_uri", "doc_period_start", "doc_period_end",
                              "doc_fiscal_year", "doc_fiscal_quarter", "doc_currency", "doc_unit",
                              "doc_unit_multiplier", "doc_unit_known", "reporting_scope"), "source_uri", "left")
        .join(statement_timeline.select("source_uri", "page_number", "nearby_statement_type"),
              ["source_uri", "page_number"], "left")
        .withColumn("statement_type", F.when(F.col("statement_type") == "unknown",
                    F.coalesce(F.col("nearby_statement_type"), F.lit("unknown")))
                    .otherwise(F.col("statement_type")))
        .drop("nearby_statement_type")
    )
    # On continuation pages OCR often omits the statement title. Use the page's
    # extracted table labels as additional context before applying templates.
    page_row_context = (rows.groupBy("page_extract_id").agg(
        F.first("statement_type", ignorenulls=True).alias("context_statement_type"),
        F.first("page_context", ignorenulls=True).alias("page_context_text"),
        F.concat_ws(" ", F.collect_list(F.array_join("cells", " "))).alias("all_table_labels")))
    page_row_context = page_row_context.withColumn(
        "rows_statement_type", statement_udf(F.concat_ws(" ", "page_context_text", "all_table_labels")))
    rows = (rows.join(page_row_context.select("page_extract_id", "rows_statement_type"), "page_extract_id", "left")
        .withColumn("statement_type", F.when(F.col("statement_type") == "unknown", F.col("rows_statement_type"))
                    .otherwise(F.col("statement_type")))
        .drop("rows_statement_type"))
    normalize_udf = F.udf(_normalize, StringType())
    non_account_udf = F.udf(_is_non_account_row, BooleanType())
    is_header_udf = F.udf(_is_header, BooleanType())
    header_rows = (
        rows.where((F.col("row_index") <= 5) & is_header_udf("cells"))
        .groupBy("page_extract_id", "table_index")
        .agg(F.min_by("cells", "row_index").alias("header_cells"))
    )
    rows = rows.join(header_rows, ["page_extract_id", "table_index"], "left")
    rows = rows.withColumn("table_width", F.size("cells"))
    header_type_udf = F.udf(lambda h: _statement_type(" ".join(str(v or "") for v in (h or []))), StringType())
    rows = rows.withColumn("header_statement_type", header_type_udf("header_cells"))
    document_headers = (rows
        .where(F.col("header_cells").isNotNull())
        .withColumn("template_statement_type", F.when(F.col("header_statement_type") != "unknown", F.col("header_statement_type"))
                    .otherwise(F.col("statement_type")))
        .groupBy("source_uri", "template_statement_type", "table_index")
        .agg(F.min_by("header_cells", "page_number").alias("template_header")))
    # Do not require equal row width: OCR routinely drops blank note columns on
    # continuation pages. Prefer matching statement/table, then statement-wide
    # fallback; document boundaries prevent header leakage across PDFs.
    statement_headers = (document_headers.groupBy("source_uri", "template_statement_type")
        .agg(F.first("template_header", ignorenulls=True).alias("statement_header_template")))
    row_alias, table_alias, fallback_alias = rows.alias("r"), document_headers.alias("t"), statement_headers.alias("f")
    rows = (row_alias.join(table_alias,
            (F.col("r.source_uri") == F.col("t.source_uri"))
            & (F.col("r.statement_type") == F.col("t.template_statement_type"))
            & (F.col("r.table_index") == F.col("t.table_index")), "left")
        .join(fallback_alias,
            (F.col("r.source_uri") == F.col("f.source_uri"))
            & (F.col("r.statement_type") == F.col("f.template_statement_type")), "left")
        .select("r.*", F.coalesce(F.col("r.header_cells"), F.col("t.template_header"),
                                   F.col("f.statement_header_template")).alias("resolved_header_cells"))
        .drop("header_cells").withColumnRenamed("resolved_header_cells", "header_cells"))
    column_map_udf = F.udf(_table_column_map, StructType([
        StructField("label_index", IntegerType()), StructField("code_index", IntegerType()),
        StructField("value_indices", ArrayType(IntegerType())),
        StructField("has_header", BooleanType()),
    ]))
    rows = rows.withColumn("column_map", column_map_udf("header_cells", "statement_type", "cells"))
    exploded = (
        rows.select("page_extract_id", "processing_run_id", "source_uri", "disclosure_id", "source",
                    "ticker", "published_at", "page_number", "table_index", "row_index", "cells",
                    "header_cells", "column_map", "statement_type", "page_context", "doc_period_start",
                    "doc_period_end", "doc_fiscal_year", "doc_fiscal_quarter", "doc_currency",
                    "doc_unit", "doc_unit_multiplier", "doc_unit_known",
                    F.posexplode_outer("cells").alias("value_column_index", "raw_value"))
        .where(F.array_contains(F.col("column_map.value_indices"), F.col("value_column_index")) & F.col("raw_value").isNotNull()
               & (F.length(F.trim("raw_value")) > 0))
        .withColumn("account_label", F.element_at("cells", F.col("column_map.label_index") + 1))
        .withColumn("account_code_raw", F.when(F.col("column_map.code_index") >= 0,
            F.element_at("cells", F.col("column_map.code_index") + 1)))
        .withColumn("account_code", F.when(F.trim("account_code_raw").rlike(r"^\d{1,3}$"), F.trim("account_code_raw")))
        .withColumn("column_header", F.element_at("header_cells", F.col("value_column_index") + 1))
        .withColumn("normalized_label", normalize_udf("account_label"))
    )
    role_udf = F.udf(_period_role, StringType())
    account_semantics_udf = F.udf(_account_semantics, StructType([
        StructField("statement_type", StringType()), StructField("canonical_metric", StringType()),
        StructField("canonical_label", StringType()), StructField("mapping_status", StringType()),
    ]))
    amount_udf = F.udf(_parse_amount, AMOUNT_TYPE)
    unit_udf = F.udf(_unit_info, StructType([
        StructField("currency", StringType()), StructField("unit", StringType()),
        StructField("multiplier", AMOUNT_TYPE), StructField("recognized", BooleanType()),
    ]))
    period_value_udf = F.udf(_period_info, StructType([
        StructField("period_start", DateType()), StructField("period_end", DateType()),
        StructField("fiscal_year", IntegerType()), StructField("fiscal_quarter", IntegerType()),
        StructField("period_status", StringType()),
    ]))
    facts = (
        exploded.withColumn("account_semantics", account_semantics_udf(
            "statement_type", "account_label", "account_code"))
        .withColumn("statement_type", F.col("account_semantics.statement_type"))
        .withColumn("canonical_metric", F.col("account_semantics.canonical_metric"))
        .withColumn("canonical_label", F.col("account_semantics.canonical_label"))
        .withColumn("mapping_status", F.col("account_semantics.mapping_status"))
        .drop("account_semantics")
        .withColumn("period_role", role_udf("statement_type", "column_header"))
        .withColumn("_non_account_row", non_account_udf("account_label"))
        .withColumn("parsed_value", amount_udf("raw_value"))
        .withColumn("unit_info", unit_udf("page_context"))
        .withColumn("period_info", period_value_udf("page_context", "period_role", "statement_type"))
        .withColumn("currency", F.coalesce(F.col("unit_info.currency"), F.col("doc_currency")))
        .withColumn("unit", F.coalesce(F.col("unit_info.unit"), F.col("doc_unit")))
        .withColumn("unit_multiplier", F.coalesce(F.col("unit_info.multiplier"), F.col("doc_unit_multiplier")))
        .withColumn("normalized_value", F.col("parsed_value") * F.col("unit_multiplier"))
        .withColumn("fiscal_year", F.coalesce(F.col("period_info.fiscal_year").cast("int"), F.col("doc_fiscal_year")))
        .withColumn("fiscal_quarter", F.coalesce(F.col("period_info.fiscal_quarter").cast("int"), F.col("doc_fiscal_quarter")))
        .withColumn("opening_balance_date", F.to_date(F.concat(F.col("fiscal_year").cast("string"), F.lit("-01-01"))))
        .withColumn("period_start", F.when(
            (F.col("statement_type") == "balance_sheet") & (F.col("period_role") == "opening_balance"),
            F.col("opening_balance_date"))
            .otherwise(F.coalesce(F.col("period_info.period_start"), F.col("doc_period_start"))))
        .withColumn("reporting_period_end", F.when(
            (F.col("statement_type") == "balance_sheet") & (F.col("period_role") == "opening_balance"),
            F.coalesce(F.col("doc_period_end"), F.col("opening_balance_date")))
            .otherwise(F.coalesce(F.col("period_info.period_end"), F.col("doc_period_end"))))
        .withColumn("period_status", F.when(F.col("period_info.period_status") == "missing_reporting_period",
            F.when(F.col("doc_period_end").isNotNull(), "recognized_from_document")
             .otherwise("missing_reporting_period")).otherwise(F.col("period_info.period_status")))
        .withColumn("unit_status", F.when(F.col("unit_info.recognized") | (F.coalesce(F.col("doc_unit_known"), F.lit(0)) == 1),
                                            "recognized").otherwise("unknown_unit"))
        .withColumn("parse_status", F.when(F.trim("raw_value").isin("-", "—", "–"), "inferred_zero_dash")
                    .when((F.instr("raw_value", "\n") > 0) & F.col("parsed_value").isNotNull(),
                          "inferred_first_numeric_line_multiline")
                    .when(F.col("parsed_value").isNotNull(), "parsed").otherwise("unparsed_value"))
        .withColumn("structure_status", F.when(
            F.exists("cells", lambda c: c.rlike(r"[\r\n]") & (F.length(F.trim(c)) > 0)),
            "multi_line_row_review").otherwise("single_line"))
        .withColumn("review_reasons", F.concat_ws(";",
            F.when(F.col("statement_type") == "unknown", "unknown_statement_type"),
            F.when(F.col("canonical_metric").isNull(), "unmapped_account_label"),
            F.when(F.col("_non_account_row"), "non_account_section_row"),
            F.when(F.col("parsed_value").isNull(), "amount_not_parsed"),
            F.when(~(F.col("unit_info.recognized") | (F.coalesce(F.col("doc_unit_known"), F.lit(0)) == 1)), "unit_not_identified"),
            F.when(F.col("period_role") == "unknown", "period_column_not_identified"),
            F.when(F.col("reporting_period_end").isNull(), "reporting_period_not_identified"),
            F.when(F.col("structure_status") != "single_line", "table_row_has_multiple_lines"),
            F.when(~F.col("column_map.has_header"), "table_header_not_recognized"),
            F.when(F.col("parse_status") == "inferred_zero_dash", "value_inferred_zero_from_dash"),
            F.when(F.col("parse_status") == "inferred_first_numeric_line_multiline", "value_inferred_first_line_from_multiline_cell"),
        ))
        .withColumn("_required_fields_ready",
            F.col("canonical_metric").isNotNull() & F.col("parsed_value").isNotNull()
            & (F.col("unit_status") == "recognized") & (F.col("period_role") != "unknown")
            & F.col("reporting_period_end").isNotNull() & F.col("column_map.has_header"))
        .withColumn("reliability_status", F.when(~F.col("column_map.has_header"), "excluded_non_statement_table")
            .when(F.col("_non_account_row"), "excluded_non_account_row")
            .when(F.col("_required_fields_ready") & F.col("parse_status").isin(
                "inferred_zero_dash", "inferred_first_numeric_line_multiline"), "normalized_inferred_candidate")
            .when(F.col("_required_fields_ready"), "normalized_candidate").otherwise("needs_review"))
        .drop("_required_fields_ready", "_non_account_row")
        .withColumn("fact_id", F.sha2(F.concat_ws("|", "page_extract_id", "table_index", "row_index",
                                                   "value_column_index"), 256))
        .withColumn("taxonomy_version", F.lit(TAXONOMY_VERSION))
        .withColumn("processed_at", F.current_timestamp())
        .select("fact_id", "processing_run_id", "source", "source_uri", "disclosure_id", "ticker",
                "published_at", "page_number", "table_index", "row_index", "value_column_index",
                "statement_type", "account_code", "account_label", "canonical_metric", "canonical_label",
                "taxonomy_version", "raw_value", "parsed_value", "normalized_value", "currency", "unit",
                "unit_multiplier", "column_header", "period_role",
                F.col("period_start").alias("reporting_period_start"), "reporting_period_end",
                "fiscal_year", "fiscal_quarter", "mapping_status", "parse_status", "unit_status",
                "period_status", "structure_status", "reliability_status", "review_reasons", "processed_at")
    )
    facts_count = _upsert(spark, facts, "nessie.silver.financial_statement_facts", "fact_id", run_id)

    candidates = facts.where(F.col("reliability_status").isin("normalized_candidate", "normalized_inferred_candidate")
                             & F.col("canonical_metric").isNotNull()
                             & F.col("normalized_value").isNotNull())
    group_keys = ["processing_run_id", "source_uri", "statement_type", "reporting_period_end", "period_role"]
    rollup = candidates.groupBy(*group_keys).agg(
        *[F.sum(F.when(F.col("canonical_metric") == metric, F.col("normalized_value"))).alias(metric)
          for metric in VALUE_KEYS],
        *[F.sum(F.when(F.col("canonical_metric") == metric, 1).otherwise(0)).alias(f"{metric}_count")
          for metric in VALUE_KEYS],
    )

    def check(rule: str, statement: str, required: list[str], actual, expected) -> DataFrame:
        counts_ok = None
        for metric in required:
            condition = F.col(f"{metric}_count") == 1
            counts_ok = condition if counts_ok is None else (counts_ok & condition)
        actual_value, expected_value = actual(rollup), expected(rollup)
        tolerance = F.greatest(F.lit(Decimal("1.0000")), F.abs(expected_value) * F.lit(Decimal("0.0001")))
        return (rollup.where(F.col("statement_type") == statement)
                .select(*group_keys, F.lit(rule).alias("validation_rule"), actual_value.alias("actual_value"),
                        expected_value.alias("expected_value"), tolerance.alias("tolerance_value"), counts_ok.alias("_inputs_ok"))
                .withColumn("difference_value", F.col("actual_value") - F.col("expected_value"))
                .withColumn("validation_status", F.when(~F.col("_inputs_ok"), "not_evaluable")
                    .when(F.abs("difference_value") <= F.col("tolerance_value"), "passed").otherwise("failed"))
                .drop("_inputs_ok")
                .withColumn("validation_id", F.sha2(F.concat_ws("|", *group_keys, "validation_rule"), 256))
                .withColumn("checked_at", F.current_timestamp())
                .select("validation_id", "processing_run_id", "source_uri", "statement_type",
                        F.col("reporting_period_end"), "period_role", "validation_rule", "validation_status",
                        "actual_value", "expected_value", "difference_value", "tolerance_value", "checked_at"))

    checks = [
        check("balance_sheet_assets_equals_liabilities_equity", "balance_sheet",
              ["total_assets", "total_liabilities_and_equity"],
              lambda d: F.col("total_assets"), lambda d: F.col("total_liabilities_and_equity")),
        check("balance_sheet_assets_split", "balance_sheet",
              ["current_assets", "noncurrent_assets", "total_assets"],
              lambda d: F.col("current_assets") + F.col("noncurrent_assets"), lambda d: F.col("total_assets")),
        check("income_statement_gross_profit", "income_statement",
              ["net_revenue", "cost_of_sales", "gross_profit"],
              lambda d: F.col("net_revenue") - F.col("cost_of_sales"), lambda d: F.col("gross_profit")),
    ]
    validation_rows = checks[0].unionByName(checks[1]).unionByName(checks[2])
    _upsert(spark, validation_rows, "nessie.gold.financial_validations", "validation_id", run_id)
    validation_summary = validation_rows.groupBy(*group_keys).agg(
        F.max(F.when(F.col("validation_status") == "failed", 1).otherwise(0)).alias("has_failed_check"),
        F.max(F.when(F.col("validation_status") == "passed", 1).otherwise(0)).alias("has_passed_check"),
    ).withColumn("document_validation_status", F.when(F.col("has_failed_check") == 1, "failed")
        .when(F.col("has_passed_check") == 1, "partial_reconciled").otherwise("pending_reconciliation"))

    gold = (facts.where(~F.col("reliability_status").isin("excluded_non_statement_table", "excluded_non_account_row"))
        .join(validation_summary, group_keys, "left")
        .withColumn("reliability_status", F.when(F.col("reliability_status") == "excluded_non_statement_table", "excluded_non_statement_table")
            .when(F.col("reliability_status") == "needs_review", "needs_review")
            .when(F.col("document_validation_status") == "failed", "accounting_check_failed")
            .when(F.col("document_validation_status") == "partial_reconciled", "partial_reconciled_candidate")
            .otherwise("pending_reconciliation"))
        .select("fact_id", "processing_run_id", "source", "source_uri", "disclosure_id", "ticker",
                "published_at", "statement_type", "canonical_metric", "canonical_label", "account_code",
                "account_label", "parsed_value", "normalized_value", "currency", "unit", "period_role",
                "reporting_period_start", "reporting_period_end",
                "fiscal_year", "fiscal_quarter", "page_number",
                "table_index", "row_index", "value_column_index", "column_header", "taxonomy_version",
                "reliability_status", "review_reasons", "processed_at"))
    gold_count = _upsert(spark, gold, "nessie.gold.financial_metrics", "fact_id", run_id)

    # Ratios are computed only from uniquely mapped, normalized candidates.
    # Missing, duplicated, scope-ambiguous, or cross-currency inputs stay null.
    facts_with_scope = facts.join(doc_info.select("source_uri", "reporting_scope"), "source_uri", "left")
    # Three statements are often published as separate PDFs. Join across those
    # documents at issuer, period, currency, and reporting-scope grain.
    # Never combine parent-only figures with consolidated figures.
    doc_keys = ["processing_run_id", "currency", "ticker_key", "reporting_scope",
                "scope_source_key", "reporting_period_end"]
    dedup_keys = ["source_uri", "statement_type", "reporting_period_end", "period_role",
                  "canonical_metric", "normalized_value", "currency"]
    dedup_window = Window.partitionBy(*dedup_keys).orderBy("page_number", "table_index", "row_index")
    clean = (facts_with_scope.withColumn("ticker_key", F.coalesce("ticker", F.lit("__unknown_ticker__")))
        .withColumn("scope_source_key", F.when(
                    (F.col("reporting_scope") == "unknown") | F.col("ticker").isNull(), F.col("source_uri"))
                    .otherwise(F.lit("__known_scope__")))
        # Some bilingual statements repeat the same account/value in adjacent
        # Vietnamese and English tables. Keep the raw facts intact, but count
        # one exact source-level duplicate when deriving ratios.
        .withColumn("_ratio_duplicate_count", F.count("*").over(dedup_window))
        .withColumn("_ratio_duplicate_rank", F.row_number().over(dedup_window))
        .where(F.col("reliability_status").isin("normalized_candidate", "normalized_inferred_candidate")
                        & F.col("normalized_value").isNotNull()
                        & F.col("currency").isNotNull())
        .where(F.col("_ratio_duplicate_rank") == 1))
    balance_keys = [
        "current_assets", "current_liabilities", "total_assets", "total_liabilities", "equity",
        "inventory", "cash_and_cash_equivalents", "cash", "cash_equivalents", "short_term_investments",
    ]
    balance = clean.where(F.col("statement_type") == "balance_sheet").groupBy(*doc_keys).agg(
        F.first("ticker", ignorenulls=True).alias("balance_ticker"),
        F.concat_ws(";", F.sort_array(F.collect_set("source_uri"))).alias("balance_source_uris"),
        F.max(F.when(F.col("parse_status").isin("inferred_zero_dash", "inferred_first_numeric_line_multiline")
                      | (F.col("_ratio_duplicate_count") > 1), 1).otherwise(0)).alias("balance_has_rule_inference"),
        *[F.sum(F.when((F.col("period_role") == "closing_balance") & (F.col("canonical_metric") == m), F.col("normalized_value"))).alias(f"close_{m}") for m in balance_keys],
        *[F.sum(F.when((F.col("period_role") == "closing_balance") & (F.col("canonical_metric") == m), 1).otherwise(0)).alias(f"close_{m}_n") for m in balance_keys],
        *[F.sum(F.when((F.col("period_role") == "opening_balance") & (F.col("canonical_metric") == m), F.col("normalized_value"))).alias(f"open_{m}") for m in ("total_assets", "equity")],
        *[F.sum(F.when((F.col("period_role") == "opening_balance") & (F.col("canonical_metric") == m), 1).otherwise(0)).alias(f"open_{m}_n") for m in ("total_assets", "equity")],
    )
    flow_metrics = ["net_revenue", "cost_of_sales", "gross_profit", "operating_profit", "profit_after_tax", "operating_cash_flow"]
    flow_source = clean.where(F.col("period_role").isin("current_period", "year_to_date")).withColumnRenamed("period_role", "flow_period_role")
    flows = flow_source.groupBy(*doc_keys, "flow_period_role").agg(
        F.first("ticker", ignorenulls=True).alias("flow_ticker"),
        F.concat_ws(";", F.sort_array(F.collect_set("source_uri"))).alias("flow_source_uris"),
        F.max(F.when(F.col("parse_status").isin("inferred_zero_dash", "inferred_first_numeric_line_multiline")
                      | (F.col("_ratio_duplicate_count") > 1), 1).otherwise(0)).alias("flow_has_rule_inference"),
        *[F.sum(F.when(F.col("canonical_metric") == m, F.col("normalized_value"))).alias(m) for m in flow_metrics],
        *[F.sum(F.when(F.col("canonical_metric") == m, 1).otherwise(0)).alias(f"{m}_n") for m in flow_metrics],
    )
    # Preserve documents without an income/cash-flow table as feature rows with null ratios.
    feature_base = (flows.join(balance, doc_keys, "full_outer")
        .withColumn("ticker", F.coalesce("flow_ticker", "balance_ticker"))
        .withColumn("source_uri", F.concat_ws(";", F.sort_array(F.filter(F.array_distinct(F.concat(
            F.split(F.coalesce("flow_source_uris", F.lit("")), ";"),
            F.split(F.coalesce("balance_source_uris", F.lit("")), ";"))), lambda u: u != ""))))
        .withColumn("flow_period_role", F.coalesce("flow_period_role", F.lit("missing_flow_statement")))
        .withColumn("has_rule_inference", F.greatest(F.coalesce("flow_has_rule_inference", F.lit(0)),
                                                      F.coalesce("balance_has_rule_inference", F.lit(0))))
        .drop("flow_ticker", "balance_ticker", "flow_source_uris", "balance_source_uris",
              "flow_has_rule_inference", "balance_has_rule_inference"))
    null_ratio = F.lit(None).cast("decimal(24,8)")
    def ratio(numerator, denominator):
        return F.when((denominator.isNotNull()) & (denominator != 0), numerator.cast("decimal(24,8)") / denominator).otherwise(null_ratio)
    def exact(metric, prefix="close"):
        return F.col(f"{prefix}_{metric}_n") == 1
    current_assets = F.when(exact("current_assets"), F.col("close_current_assets"))
    current_liabilities = F.when(exact("current_liabilities"), F.col("close_current_liabilities"))
    total_assets = F.when(exact("total_assets"), F.col("close_total_assets"))
    liabilities = F.when(exact("total_liabilities"), F.col("close_total_liabilities"))
    equity = F.when(exact("equity"), F.col("close_equity"))
    cash = (F.when(exact("cash_and_cash_equivalents"), F.col("close_cash_and_cash_equivalents"))
        .when((F.col("close_cash_and_cash_equivalents_n") == 0)
              & ((F.col("close_cash_n") + F.col("close_cash_equivalents_n")) > 0)
              & (F.col("close_cash_n") <= 1) & (F.col("close_cash_equivalents_n") <= 1),
              F.coalesce(F.when(exact("cash"), F.col("close_cash")), F.lit(0))
              + F.coalesce(F.when(exact("cash_equivalents"), F.col("close_cash_equivalents")), F.lit(0))))
    inventory = F.when(exact("inventory"), F.col("close_inventory"))
    for metric in flow_metrics:
        if metric not in feature_base.columns:
            feature_base = feature_base.withColumn(metric, null_ratio).withColumn(f"{metric}_n", F.lit(0))
    avg_assets_ready = (F.col("open_total_assets_n") == 1) & (F.col("close_total_assets_n") == 1)
    avg_equity_ready = (F.col("open_equity_n") == 1) & (F.col("close_equity_n") == 1)
    coverage_checks = [
        current_assets.isNotNull() & current_liabilities.isNotNull(),
        current_assets.isNotNull() & inventory.isNotNull() & current_liabilities.isNotNull(),
        cash.isNotNull() & current_liabilities.isNotNull(),
        liabilities.isNotNull() & total_assets.isNotNull(), liabilities.isNotNull() & equity.isNotNull(),
        (F.col("net_revenue_n") == 1) & (F.col("gross_profit_n") == 1),
        (F.col("net_revenue_n") == 1) & (F.col("operating_profit_n") == 1),
        (F.col("net_revenue_n") == 1) & (F.col("profit_after_tax_n") == 1),
        (F.col("profit_after_tax_n") == 1) & avg_assets_ready,
        (F.col("profit_after_tax_n") == 1) & avg_equity_ready,
        (F.col("operating_cash_flow_n") == 1) & (F.col("profit_after_tax_n") == 1),
        (F.col("operating_cash_flow_n") == 1) & current_liabilities.isNotNull(),
    ]
    health = (feature_base
        .withColumn("current_ratio", ratio(current_assets, current_liabilities))
        .withColumn("quick_ratio_ex_inventory", ratio(current_assets - inventory, current_liabilities))
        .withColumn("cash_ratio", ratio(cash, current_liabilities))
        .withColumn("liabilities_to_assets", ratio(liabilities, total_assets))
        .withColumn("liabilities_to_equity", ratio(liabilities, equity))
        .withColumn("gross_margin", ratio(F.when(F.col("gross_profit_n") == 1, F.col("gross_profit")), F.when(F.col("net_revenue_n") == 1, F.col("net_revenue"))))
        .withColumn("operating_margin", ratio(F.when(F.col("operating_profit_n") == 1, F.col("operating_profit")), F.when(F.col("net_revenue_n") == 1, F.col("net_revenue"))))
        .withColumn("net_margin", ratio(F.when(F.col("profit_after_tax_n") == 1, F.col("profit_after_tax")), F.when(F.col("net_revenue_n") == 1, F.col("net_revenue"))))
        .withColumn("roa_average_assets", ratio(F.when((F.col("profit_after_tax_n") == 1) & (F.col("open_total_assets_n") == 1) & (F.col("close_total_assets_n") == 1), F.col("profit_after_tax")), F.when((F.col("open_total_assets_n") == 1) & (F.col("close_total_assets_n") == 1), (F.col("open_total_assets") + F.col("close_total_assets")) / 2)))
        .withColumn("roe_average_equity", ratio(F.when((F.col("profit_after_tax_n") == 1) & (F.col("open_equity_n") == 1) & (F.col("close_equity_n") == 1), F.col("profit_after_tax")), F.when((F.col("open_equity_n") == 1) & (F.col("close_equity_n") == 1), (F.col("open_equity") + F.col("close_equity")) / 2)))
        .withColumn("operating_cashflow_to_net_income", ratio(F.when(F.col("operating_cash_flow_n") == 1, F.col("operating_cash_flow")), F.when(F.col("profit_after_tax_n") == 1, F.col("profit_after_tax"))))
        .withColumn("operating_cashflow_to_current_liabilities", ratio(F.when(F.col("operating_cash_flow_n") == 1, F.col("operating_cash_flow")), current_liabilities))
        .withColumn("feature_coverage", sum([F.when(c, 1).otherwise(0) for c in coverage_checks]))
        .withColumn("reliability_status", F.when(F.col("feature_coverage") == 0, "insufficient_inputs").otherwise("candidate_needs_source_review"))
        .withColumn("review_reasons", F.when(F.col("feature_coverage") < len(coverage_checks), "missing_or_ambiguous_financial_inputs"))
        .withColumn("feature_id", F.sha2(F.concat_ws("|", "processing_run_id", "ticker", "reporting_scope",
                                                     "reporting_period_end", "flow_period_role", "currency",
                                                     "source_uri"), 256))
        .withColumn("data_origin", F.when(F.col("has_rule_inference") == 1, "source_ocr_with_rule_inference")
                    .otherwise("source_ocr_candidate"))
        .withColumn("processed_at", F.current_timestamp())
        .drop("ticker_key", "scope_source_key", "has_rule_inference")
        .select("feature_id", "processing_run_id", "ticker", "source_uri", "reporting_scope", "reporting_period_end", "flow_period_role", "currency",
            "current_ratio", "quick_ratio_ex_inventory", "cash_ratio", "liabilities_to_assets", "liabilities_to_equity",
            "gross_margin", "operating_margin", "net_margin", "roa_average_assets", "roe_average_equity",
            "operating_cashflow_to_net_income", "operating_cashflow_to_current_liabilities", "feature_coverage",
            "reliability_status", "review_reasons", "data_origin", "processed_at"))
    health_count = _upsert(spark, health, "nessie.gold.financial_health_features", "feature_id", run_id)
    return facts_count, gold_count, health_count
