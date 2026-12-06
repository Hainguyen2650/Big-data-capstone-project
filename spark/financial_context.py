"""Financial context rules. Ambiguity stays visible instead of becoming a number."""
from __future__ import annotations

import calendar
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from urllib.parse import unquote

from financial_taxonomy import _normalize


def _reporting_scope(value):
    decoded = unquote(value or "")
    # Only a URI/path is a filename; narrative mentions of a parent do not
    # override an explicit consolidated report title.
    text = _normalize(decoded.rsplit("/", 1)[-1] if "/" in decoded else decoded)
    if any(t in text for t in ("bao cao tai chinh hop nhat", "consolidated", "hop nhat", "bctc hn")):
        return "consolidated"
    if any(t in text for t in ("bao cao tai chinh rieng", "bao cao rieng", "bctc rieng", "separate", "standalone", "company only")):
        return "separate"
    if "/" in decoded and re.search(r"\b(?:me|rieng)\b", text):
        return "separate"
    return "unknown"


def _period_role(statement, header):
    text = _normalize(header)
    previous = any(t in text for t in ("nam truoc", "ky truoc", "prior year", "previous", "last year"))
    ytd = "luy ke" in text or "year to date" in text
    if statement == "balance_sheet":
        if any(t in text for t in ("so dau", "dau nam", "opening")):
            return "opening_balance"
        if any(t in text for t in ("so cuoi", "cuoi nam", "cuoi ky", "closing", "nam nay", "current")):
            return "closing_balance"
        return "unknown"
    if previous:
        return "comparative_year_to_date" if ytd else "comparative_period"
    if ytd:
        return "year_to_date"
    if any(t in text for t in ("nam nay", "ky nay", "current", "this year")):
        return "current_period"
    return "unknown"


def _fact_period_role(statement, header, report_year):
    role = _period_role(statement, header)
    if role != "unknown":
        return role
    years = re.findall(r"\b20\d{2}\b", header or "")
    if len(set(years)) != 1 or report_year is None:
        return "unknown"
    if statement == "balance_sheet":
        return "closing_balance"
    year = int(years[0])
    if year == report_year:
        return "current_period"
    if year == report_year-1:
        return "comparative_period"
    return "unknown"


def _unit_info(text):
    raw = text or ""
    # Process clauses before accent/punctuation normalisation. A nearby FX
    # disclosure is not the reporting currency declaration.
    clauses = [_normalize(x) for x in re.split(r"[\n\r;]|\.(?=\s|$)", raw)]
    declarations = []
    for clause in clauses:
        match = re.search(r"(?:don vi(?: tinh| trinh bay| tien te)?|unit(?: of measurement)?|amounts(?: are)? in)\s*(.*)", clause)
        if match:
            declarations.append(match.group(1)[:80])
    candidates = declarations or clauses
    found = set()
    for clause in candidates:
        currencies = list(re.finditer(r"\b(vnd|dong|usd|do la my|eur|euro)\b", clause))
        if declarations:
            currencies = currencies[:1]
        for match in currencies:
            currency = {"dong": "VND", "vnd": "VND", "usd": "USD", "do la my": "USD", "eur": "EUR", "euro": "EUR"}[match.group()]
            prefix = clause[max(0, match.start()-25):match.start()]
            suffix = clause[match.end():match.end()+20]
            scale = Decimal(1)
            for pattern, multiplier in ((r"\b(ty|billion)\s*$", 10**9), (r"\b(trieu|million)\s*$", 10**6), (r"\b(nghin|ngan|thousand)\s*$", 1000)):
                if re.search(pattern, prefix) or re.match(pattern.replace(r"\s*$", r"\b"), suffix.strip()):
                    scale = Decimal(multiplier)
                    break
            if re.search(r"\b000\s*$", prefix) or re.match(r"000\b", suffix.strip()):
                scale = Decimal(1000)
            found.add((currency, scale))
    if len(found) != 1:
        status = "conflicting_units" if found else "incomplete_unit_declaration" if declarations else "unknown"
        return None, status, None, False
    currency, scale = next(iter(found))
    return currency, f"{currency.lower()}_x{scale}", scale, True


def _parse_amount(raw):
    if raw is None:
        return None
    value = str(raw).strip().replace("\u00a0", " ")
    if value in {"-", "—", "–"}:
        return Decimal(0)
    # Merged lines, exponents, percentages and text require an explicit parser
    # contract. Never turn '1e3' into 13 by deleting the letter.
    if not value or "\n" in value or "\r" in value or not re.fullmatch(r"\(?-?[\d., ]+\)?", value):
        return None
    if value.startswith("(") != value.endswith(")"):
        return None
    negative = value.startswith("(")
    value = value.strip("() ").replace(" ", "")
    if negative and value.startswith("-"):
        return None
    if "," in value and "." in value:
        decimal_mark = "," if value.rfind(",") > value.rfind(".") else "."
        grouping = "." if decimal_mark == "," else ","
        integer, fraction = value.rsplit(decimal_mark, 1)
        if not (1 <= len(fraction) <= 4) or not re.fullmatch(r"-?\d{1,3}(?:"+re.escape(grouping)+r"\d{3})+", integer):
            return None
        value = integer.replace(grouping, "") + "." + fraction
    elif "," in value or "." in value:
        mark = "," if "," in value else "."
        parts = value.split(mark)
        if all(len(p) == 3 and p.isdigit() for p in parts[1:]) and re.fullmatch(r"-?\d{1,3}", parts[0]):
            value = "".join(parts)
        elif len(parts) == 2 and 1 <= len(parts[1]) <= 4 and parts[1].isdigit():
            value = parts[0] + "." + parts[1]
        else:
            return None
    try:
        result = Decimal(value)
        return (-result if negative else result) if result.is_finite() else None
    except InvalidOperation:
        return None


def _period_info(text, role, statement):
    raw, normal = text or "", _normalize(text)
    header = raw.split("__context__", 1)[0].replace("__column__", "") if raw.startswith("__column__") else ""
    header_dates = []
    for match in re.finditer(r"\b(\d{1,2})[/.\-](\d{1,2})[/.\-](20\d{2})\b", header):
        try:
            header_dates.append(date(int(match[3]), int(match[2]), int(match[1])))
        except ValueError:
            pass
    dates = []
    patterns = (r"\b(\d{1,2})[/.\-](\d{1,2})[/.\-](20\d{2})\b",
                r"\b(\d{1,2})\s+thang\s+(\d{1,2})\s+nam\s+(20\d{2})\b")
    for pattern, source in ((patterns[0], raw), (patterns[1], normal)):
        for match in re.finditer(pattern, source):
            try:
                dates.append(date(int(match[3]), int(match[2]), int(match[1])))
            except ValueError:
                pass
    if not dates:
        months = {name: i for i, name in enumerate(calendar.month_name) if name}
        months.update({name: i for i, name in enumerate(calendar.month_abbr) if name})
        for match in re.finditer(r"\b(\d{1,2})\s+([A-Za-z]+)\s+(20\d{2})\b", raw):
            try:
                dates.append(date(int(match[3]), months[match[2].title()], int(match[1])))
            except (KeyError, ValueError):
                pass
    anchored_dates = []
    for match in re.finditer(r"(?:tai ngay|ket thuc ngay|as at|ended on|ended)\s+(\d{1,2})\s+(?:thang\s+)?(\d{1,2})\s+(?:nam\s+)?(20\d{2})\b", normal):
        try:
            anchored_dates.append(date(int(match[3]), int(match[2]), int(match[1])))
        except ValueError:
            pass
    if anchored_dates:
        dates = anchored_dates
    comparative = role in {"comparative_period", "comparative_year_to_date"}
    years = [int(y) for y in re.findall(r"\b20\d{2}\b", normal)]
    annual_year = re.search(r"bao cao tai chinh(?: hop nhat| rieng)? nam (20\d{2})\b", normal)
    if annual_year and not anchored_dates:
        # A signature/publication date in the following year is not the annual
        # reporting period declared by the document title.
        dates = [d for d in dates if d.year == int(annual_year[1])]
        years = [int(annual_year[1])]
    header_years = [int(y) for y in re.findall(r"\b20\d{2}\b", header)]
    year = max(header_years or years) if (header_years or years) else None
    if year is None:
        return None, None, None, None, "missing_reporting_period"
    # A dated value column takes precedence over dates elsewhere on the page.
    explicit = sorted(set(header_dates or dates))
    end = max(explicit) if explicit else None
    if end and header_years and not header_dates:
        end = date(year, end.month, min(end.day, calendar.monthrange(year,end.month)[1]))
    if end:
        year = end.year
    if comparative and not header_years:
        year -= 1
        end = date(end.year-1, end.month, min(end.day, calendar.monthrange(end.year-1, end.month)[1])) if end else None
    if statement == "balance_sheet":
        # Opening means previous year end only when the header explicitly says
        # beginning of year. Beginning of period needs its own date.
        if role == "opening_balance":
            if header_dates:
                opening = max(header_dates)
                return opening, opening, opening.year, None, "recognized_opening_balance"
            if "dau nam" in normal or "beginning of year" in normal:
                opening = date(year-1, 12, 31)
                return opening, opening, opening.year, None, "recognized_opening_balance"
            return None, None, year, None, "ambiguous_opening_date"
        return None, end, year, None, "recognized_as_of_date" if end else "missing_reporting_period"
    annual = bool(re.search(r"nam tai chinh|fiscal year|year ended|cho nam ket thuc|ca nam|12 thang|annual|bao cao tai chinh(?: hop nhat| rieng)? nam 20\d{2}", normal))
    quarter = re.search(r"\b(?:quy|quarter|q)\s*([1-4])\s*(?:nam|of)?\s*20\d{2}", normal)
    half = re.search(r"\b(6|9) thang", normal)
    if len(explicit) >= 2 and explicit[-2].year == explicit[-1].year:
        start = explicit[-2]
        finish = explicit[-1]
        if comparative and not header_years:
            start = date(start.year-1, start.month, min(start.day, calendar.monthrange(start.year-1,start.month)[1]))
            finish = end
        return start, finish, finish.year, (finish.month-1)//3+1, "recognized_explicit_interval"
    if end is None:
        month = 3*int(quarter[1]) if quarter else int(half[1]) if half else 12 if annual else None
        if month:
            end = date(year, month, calendar.monthrange(year, month)[1])
    if end is None:
        return None, None, year, None, "missing_reporting_period"
    if annual:
        if end.month != 12 or end.day != 31:
            return None, end, year, None, "unsupported_fiscal_calendar"
        start, status = date(year,1,1), "recognized_annual"
    elif role in {"year_to_date", "comparative_year_to_date"} or half:
        start, status = date(year,1,1), "recognized_year_to_date"
    elif quarter:
        start, status = date(year, 3*(int(quarter[1])-1)+1,1), "recognized_quarter"
    else:
        return None, end, year, None, "ambiguous_flow_duration"
    return start, end, year, (end.month-1)//3+1, status
