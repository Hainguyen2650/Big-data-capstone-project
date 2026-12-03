"""Compare exported Gold cells with source XLSX and recompute selected ratios."""
import csv, gzip, json
from collections import Counter
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlparse, unquote
from openpyxl import load_workbook

ROOT=Path(__file__).resolve().parents[1]
def audit():
    selected={}
    with gzip.open(ROOT/'eda/data/gold_facts.csv.gz','rt',encoding='utf-8-sig',newline='') as f:
        for r in csv.DictReader(f):
            if r['fiscal_year']=='2025' and r['canonical_metric'] in ('total_assets','profit_after_tax') and r['statement_type'] in ('balance_sheet','income_statement'):
                selected[(r['ticker'],r['statement_type'],r['canonical_metric'])]=r
    by_file={}
    for r in selected.values(): by_file.setdefault(Path(unquote(urlparse(r['source_uri']).path)).name,[]).append(r)
    outcomes=[]
    for name,rows in by_file.items():
        paths=[p for folder in ('bctc','bctc bank') for p in (ROOT/folder).glob('*.xlsx') if p.name==name]
        if len(paths)!=1: raise ValueError('Source workbook unavailable or ambiguous: '+name)
        w=load_workbook(paths[0],data_only=True,read_only=False)
        for r in rows:
            cell=w[r['source_sheet']].cell(int(r['row_index']),int(r['value_column_index']))
            raw=Decimal(str(cell.value)); exported=Decimal(r['parsed_value'])
            expected=(raw*Decimal(r['unit_multiplier'])).quantize(Decimal('.0001'))
            passed=raw==exported and expected==Decimal(r['normalized_value'])
            outcomes.append(dict(ticker=r['ticker'],metric=r['canonical_metric'],sheet=r['source_sheet'],cell=cell.coordinate,
                value=str(expected),matches=passed))
        w.close()
    with (ROOT/'eda/data/gold_health_features.csv').open(encoding='utf-8-sig',newline='') as f: features=list(csv.DictReader(f))
    formula_checks=Counter()
    for h in features:
        for metric,num,den in [('liabilities_to_assets','total_liabilities','total_assets'),('liabilities_to_equity','total_liabilities','equity'),('net_margin','profit_after_tax','net_revenue'),('operating_cashflow_to_net_income','operating_cash_flow','profit_after_tax')]:
            if not all(h.get(k) for k in (metric,num,den)) or Decimal(h[den])==0: continue
            expected=Decimal(h[num])/Decimal(h[den]); valid=abs(Decimal(h[metric])-expected)<=Decimal('.000000011')
            formula_checks['passed' if valid else 'failed']+=1
    report={'sampled_cells':len(outcomes),'sampled_tickers':len({r['ticker'] for r in outcomes}),
        'source_cell_matches':sum(r['matches'] for r in outcomes),'ratio_recalculations':dict(formula_checks),'cells':outcomes}
    (ROOT/'eda/data/gold_source_audit.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    if any(not r['matches'] for r in outcomes) or formula_checks['failed']: raise ValueError('Source/ratio audit failed; see gold_source_audit.json')
    print(json.dumps({k:v for k,v in report.items() if k!='cells'}))
if __name__=='__main__': audit()
