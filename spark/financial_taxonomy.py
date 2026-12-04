"""Statement-aware financial labels; deliberately independent of Spark and OCR."""
from __future__ import annotations
import csv
import re
import unicodedata
from pathlib import Path

TAXONOMY_VERSION = "vn-financial-labels-2026-12-v11"

def _normalize(value: str | None) -> str:
    if not value:
        return ""
    value = value.replace("đ", "d").replace("Đ", "D")
    value = unicodedata.normalize("NFKD", value)
    value = "".join(char for char in value if not unicodedata.combining(char)).lower()
    return re.sub(r"[^a-z0-9]+", " ", value).strip()

def _clean_account_label(label: str | None) -> tuple[str, str]:
    normalized = _normalize(label)
    # FiinPro DE exports prefix statement names; never strip TM/plan prefixes.
    unprefixed = re.sub(r"^\s*(?:cđkt|cdkt|kqkd|lctt)\s*\.\s*", "", label or "", flags=re.IGNORECASE)
    cleaned = _normalize(re.sub(r"\([^)]*\)", " ", unprefixed))
    cleaned = re.sub(r"\b\d+\b", " ", cleaned)
    cleaned = re.sub(r"^\s*(?:[a-d]|[ivxlcdm]{1,5})\s+", "", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return normalized, cleaned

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
        "23": "interest_expense", "24": "selling_expense", "25": "administrative_expense", "30": "operating_profit",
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

def _canonical_label(statement: str | None, label: str | None, code: str | None = None) -> str | None:
    metric = _canonical_metric(statement, label, code)
    return _CANONICAL_LABEL_BY_METRIC.get(metric) if metric else None
