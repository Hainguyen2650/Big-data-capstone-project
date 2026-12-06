# Financial Health dashboard

The dashboard uses the navy/lavender sidebar, white rounded panels and six-KPI layout of `D:/DataViz.pbix`. The original template is preserved. The report has six pages: Executive Overview, Sector Comparison, Company Detail, Cash Flow, Data Quality, and Facts and Lineage.

## Data and measures

Sources are the current CSV exports under `eda/data`, identified by `gold_csv_manifest.json`. The model imports five Gold tables plus Company and two year dimensions. Relationships run one way from Company/Year to Health, Facts and Validations. TrendYear is disconnected so annual trends remain visible when the main year slicer selects one year. Extraction quality is a separate corpus measure; a PDF publication year is not treated as the financial reporting year.

Company-period inputs have a unique ticker/start/end/scope/currency grain: 990 rows, 100 issuers, 2016–2025. Current exports are consolidated and VND. Monetary cards show VND billion or trillion. A ratio is never summed. Overview uses medians; individual ratios require one issuer-period. Bank current/quick/cash ratios and corporate net-margin comparisons are excluded. CFO/profit requires positive profit. Empty source values remain null, not zero.

Historical checks with equivalent names are canonicalized before selecting the latest checked_at per ticker/report date/canonical rule. `not_evaluable`, `not_applicable`, `failed` and `passed` remain different. Current v12 features are identified separately from the legacy cohort. Accounting coverage does not certify the economic truth of every input. No financial amounts are generated to pass checks.

Facts and Lineage shows numeric source cells with their original units and source locations; it does not sum parent/child accounts, notes or multiple report versions. `Fact Value Bn` is usable only at one fact_id and only for monetary VND facts; the provided explorer shows original values and units instead. Large VND amounts are floating-point approximations inside Power BI; the original Decimal text remains in CSV/Iceberg for exact reconciliation.

## Usage

Open `output/powerbi/FinancialHealth.pbix` when available for the self-contained imported report. The editable project is `output/powerbi/FinancialHealth.pbip`; keep its Report and SemanticModel folders together. Project files without a saved cache need Home → Refresh, then Apply changes if prompted. `DataDir` is a Power Query parameter pointing to `eda/data`; change it when moving to another machine. Refresh requires the CSVs, but viewing an imported PBIX does not require Docker, MinIO or Spark.

Default year is 2025. Company Detail, Cash Flow and Facts and Lineage default to FPT. Change ticker/sector/year using the sidebar. In Desktop editing mode, page navigator buttons may require Ctrl+click; page tabs work directly. Selecting a chart cross-filters the other visuals; click a blank plot area to clear that selection. A blank individual ratio can mean no single issuer selected, unavailable input, a quality block or an inapplicable bank ratio.

## Verified observations from this dataset

- FY2025 has 100 companies, with 31 negative CFO observations and no negative net-profit observations. Of the 31 negative CFO observations, 22 belong to the broad Financials group. This is a selected dataset, not the whole listed market; it does not imply there were no loss-making listed companies.
- FPT: current ratio 1.4001x, quick ratio 1.3472x, CFO/profit 0.9024x, ROA 14.0280%, ROE 28.2661%. Profit growth is 19.1454%. Its accounting coverage is partial, so the dashboard does not label the entire statement fully verified.
- HPG: current ratio 1.1006x versus quick ratio 0.5397x. Inventory explains the gap between these two measures. CFO/profit is 1.1193x; neither ratio alone establishes distress.
- VNM: quick ratio 1.5886x and liabilities/assets 35.3189%, with ROA 17.3744%. Profit growth is -0.4158%, so high profitability does not imply positive annual profit growth.
- ACB: ROA 1.6535%, ROE 17.5577%, liabilities/assets 90.7862%. Read this funding structure against bank peers, not a manufacturer's threshold; corporate liquidity ratios are intentionally blank. Profit growth is -6.9392%.
- Sector median ROA: Consumer Goods 10.0123% (13 companies), IT 9.8201% (2), Utilities 7.6190% (6), Banks 1.5363% (18). The IT median is based on only two issuers; sample sizes matter.

The checks in `output/powerbi/dashboard_checks.json` and `financial_insights.json` compare business-key uniqueness, A=L+E, four directly reproducible ratios, and ROA/ROE with the exact previous calendar-year balances where available. No mismatch above the documented tolerances was found in that scope. This is arithmetic validation, not an independent source audit.

## Rebuilding

`python powerbi/build_dashboard.py` regenerates the PBIP project from the template and current CSVs. Close the generated project before rebuilding; a saved `.pbi/cache.abf` can override external model edits. Keep the raw export manifest alongside the source CSVs. Do not rebuild over a manually edited report without first keeping a copy.

The file formats follow Microsoft's [Power BI project report](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report) and [semantic model](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-dataset) specifications.
