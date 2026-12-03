"""Normalize FiinProX XLSX exports without changing the source workbooks."""
from __future__ import annotations
import argparse, csv, hashlib, json, re, unicodedata
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from openpyxl import load_workbook

RUN_ID = 'structured-bctc-v1'
def norm(x):
    return re.sub(r'\s+', ' ', ''.join(c for c in unicodedata.normalize('NFD', str(x or '').lower().replace('đ','d')) if unicodedata.category(c) != 'Mn')).strip()
def sha(x): return hashlib.sha256(x if isinstance(x,bytes) else str(x).encode()).hexdigest()

# Column identities are verified against the exported header, never ticker row positions.
CORE = {
 'tai san ngan han':'current_assets','tien va tuong duong tien':'cash_and_cash_equivalents',
 'dau tu tai chinh ngan han':'short_term_investments','cac khoan phai thu ngan han':'short_term_receivables',
 'hang ton kho, rong':'inventory','tai san dai han':'noncurrent_assets','tong cong tai san':'total_assets',
 'no phai tra':'total_liabilities','tong no phai tra':'total_liabilities','no ngan han':'current_liabilities',
 'no dai han':'noncurrent_liabilities','von chu so huu':'equity','tong cong nguon von':'total_liabilities_and_equity',
 'tong tai san':'total_assets','no phai tra va von chu so huu':'total_liabilities_and_equity',
 'doanh thu thuan':'net_revenue','loi nhuan gop ve ban hang va cung cap dich vu':'gross_profit',
 'loi nhuan gop':'gross_profit','loi nhuan thuan tu hoat dong kinh doanh':'operating_profit',
 'ket qua hoat dong':'operating_profit','loi nhuan sau thue thu nhap doanh nghiep':'profit_after_tax',
 'loi nhuan sau thue':'profit_after_tax','loi nhuan ke toan sau thue':'profit_after_tax',
 'tong loi nhuan ke toan truoc thue':'profit_before_tax','tong loi nhuan truoc thue':'profit_before_tax',
 'trong do: chi phi lai vay':'interest_expense','chi phi lai vay':'interest_expense',
 'luu chuyen tien te rong tu cac hoat dong san xuat kinh doanh (tt)':'operating_cash_flow',
 'luu chuyen tien thuan tu cac hoat dong san xuat kinh doanh':'operating_cash_flow',
 'luu chuyen thuan tu hoat dong kinh doanh':'operating_cash_flow',
 'luu chuyen tien thuan tu hoat dong kinh doanh':'operating_cash_flow',
 'thu nhap lai thuan':'net_interest_income','tong thu nhap hoat dong':'total_operating_income',
 'cho vay khach hang':'customer_loans','tien gui cua khach hang':'customer_deposits',
 'vay va no thue tai chinh ngan han':'short_term_borrowings','vay va no thue tai chinh dai han':'long_term_borrowings',
 'doanh thu hoat dong':'operating_revenue',
}

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--root',default='.'); ap.add_argument('--output',default='data/structured'); a=ap.parse_args()
    root=Path(a.root).resolve(); out=Path(a.output); out.mkdir(parents=True,exist_ok=True)
    aliases={}
    with (root/'spark/financial_account_taxonomy.csv').open(encoding='utf-8-sig') as f:
        for r in csv.DictReader(f):
            for label in [r['canonical_label'],*r['aliases'].split(';')]: aliases[(r['statement_type'],norm(label))]=r['canonical_metric']
    counts=Counter(); tickers=set(); years=set(); companies={}; manifest=[]; mapping={}
    now=datetime.now(timezone.utc).isoformat()
    dest=(out/'facts.jsonl').open('w',encoding='utf-8')
    def emit(p,digest,sheet,si,r,c,ticker,label,statement,year,value,multiplier,sector,company,header,priority):
        if isinstance(value,bool) or value is None: return
        try: amount=Decimal(str(value))
        except InvalidOperation: return
        if not amount.is_finite(): return
        key=norm(re.sub(r'^(CĐKT|KQKD|LCTT|TM)\.\s*','',label,flags=re.I))
        metric=CORE.get(key) or aliases.get((statement,key))
        # Repeated leaf labels in detailed statements must not collide with their parent totals.
        if statement not in ('balance_sheet','income_statement','cash_flow'): metric=None
        if metric is None:
            metric='source_'+sha(f'{statement}|{sheet}|{key}|{r}' if priority==2 else statement+'|'+key)[:20]
        unit='vnd'; mul=multiplier
        if 'tren co phieu' in key or '(vnd)' in key: mul=1; unit='vnd_per_share'
        if 'ty le' in key or 'he so' in key: mul=1; unit='ratio'
        normalized=(amount*Decimal(mul)).quantize(Decimal('.0001'))
        uri='s3://big-data-capstone-lakehouse/warehouse/sources/xlsx/'+digest+'/'+p.name
        ident=sha(digest+'|'+sheet+'|'+str(r)+'|'+str(c))
        row=dict(fact_id=ident,processing_run_id=RUN_ID,source='fiinpro_xlsx',source_uri=uri,disclosure_id=digest,
            ticker=ticker,published_at=None,page_number=si,table_index=0,row_index=r,value_column_index=c,
            statement_type=statement,account_code=None,account_label=label,canonical_metric=metric,canonical_label=label,
            taxonomy_version='fiinpro-structured-v1',raw_value=str(value),parsed_value=str(amount),normalized_value=str(normalized),
            currency='VND',unit=unit,unit_multiplier=str(mul),column_header=header,
            period_role='closing_balance' if statement=='balance_sheet' else ('year_to_date' if statement in ('income_statement','cash_flow') else 'annual_supplement'),
            reporting_period_start=f'{year}-01-01',reporting_period_end=f'{year}-12-31',fiscal_year=year,fiscal_quarter=None,
            mapping_status='source_label_preserved' if metric.startswith('source_') else 'mapped_label',parse_status='parsed',
            unit_status='recognized',period_status='explicit_annual_header',structure_status='structured_cell',
            reliability_status='normalized_structured_candidate',review_reasons=None,processed_at=now,
            data_origin='structured_workbook',source_sheet=sheet,source_cell=f'{r}:{c}',reporting_scope='consolidated',
            sector=sector,company_name=company,source_priority=priority)
        dest.write(json.dumps(row,ensure_ascii=False)+'\n'); counts[statement]+=1; tickers.add(ticker); years.add(year)
        mapping[(statement,key,metric)]=mapping.get((statement,key,metric),0)+1
    paths=sorted((root/'bctc').glob('*.xlsx'))+sorted((root/'bctc bank').glob('*.xlsx'))
    for p in paths:
        digest=sha(p.read_bytes()); wb=load_workbook(p,read_only=True,data_only=True)
        manifest.append(dict(path=p.relative_to(root).as_posix(),sha256=digest,bytes=p.stat().st_size))
        if p.parent.name=='bctc':
            ws=wb.active; rows=list(ws.values)
            for ri,rr in enumerate(rows[9:],10):
                ticker=str(rr[1] or '').strip().upper()
                if not re.fullmatch('[A-Z0-9]{3,10}',ticker) or not isinstance(rr[0],(int,float)): continue
                companies[ticker]=dict(ticker=ticker,company_name=rr[2],sector=rr[4],exchange=rr[3])
                for ci,h in enumerate(rows[8],1):
                    if ci<14 or not isinstance(h,str): continue
                    lines=h.splitlines(); label=lines[0].strip(); y=re.search(r'nam:\s*(\d{4})',norm(h))
                    if not y: continue
                    statement={'cdkt':'balance_sheet','kqkd':'income_statement','lctt':'cash_flow','tm':'notes'}.get(norm(label).split('.')[0],'plan')
                    if 'ty vnd' not in norm(h) and 'vnd' not in norm(h): continue
                    emit(p,digest,ws.title,1,ri,ci,ticker,label,statement,int(y[1]),rr[ci-1],10**9,rr[4],rr[2],h,1)
        else:
            for si,ws in enumerate(wb.worksheets,1):
                rows=list(ws.values)
                if len(rows)<11: continue
                ticker=str(rows[7][1] or '').strip().upper()
                if not re.fullmatch('[A-Z0-9]{3,10}',ticker): raise ValueError(f'Ticker missing: {p}')
                sector=companies.get(ticker,{}).get('sector','Financial services')
                if norm(rows[8][1]) != 'hop nhat' or norm(rows[8][5]) != 'trieu vnd':
                    raise ValueError(f'Unsupported scope/unit header: {p.name}, {ws.title}')
                statement={'bang can doi ke toan':'balance_sheet','ket qua kinh doanh':'income_statement','luu chuyen tien te':'cash_flow'}.get(norm(ws.title),'notes')
                yc=[(j,int(str(v))) for j,v in enumerate(rows[10]) if re.fullmatch(r'20\d{2}',str(v or ''))]
                for ri,rr in enumerate(rows[11:],12):
                    if not rr[0]: continue
                    label=str(rr[0]).strip()
                    for j,y in yc: emit(p,digest,ws.title,si,ri,j+1,ticker,label,statement,y,rr[j],10**6,sector,companies.get(ticker,{}).get('company_name',ticker),str(y),2)
        wb.close()
    dest.close()
    summary=dict(run_id=RUN_ID,files=len(paths),tickers=len(tickers),years=sorted(years),facts_by_statement=dict(counts),total_facts=sum(counts.values()),manifest=manifest)
    (out/'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
    (out/'companies.json').write_text(json.dumps(list(companies.values()),ensure_ascii=False),encoding='utf-8')
    with (out/'mapping.csv').open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.writer(f); w.writerow(['statement_type','normalized_source_label','canonical_metric','facts']); w.writerows((*k,v) for k,v in sorted(mapping.items()))
    print(json.dumps({k:v for k,v in summary.items() if k!='manifest'}))
if __name__=='__main__': main()
