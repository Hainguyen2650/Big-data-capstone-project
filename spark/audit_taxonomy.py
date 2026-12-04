"""Measure label-mapping coverage without rewriting financial data.

Uses openpyxl only for reading source workbooks; never writes a workbook or table.
"""
import argparse
import csv
import gzip
import json
import re
import subprocess
import io
from pathlib import Path
from financial_taxonomy import TAXONOMY_VERSION, _canonical_metric, _normalize

def workbook_inventory(folders):
    from openpyxl import load_workbook
    from openpyxl.utils import get_column_letter
    labels={};files=0
    def add(statement,label,count,path,sheet,cell):
        if not count:return
        key=(statement,label)
        if key not in labels:labels[key]={'statement_type':statement,'label':label,'numeric_cells':0,
            'file':str(path),'sheet':sheet,'cell':cell}
        labels[key]['numeric_cells']+=count
    def numeric(v):return isinstance(v,(int,float)) and not isinstance(v,bool)
    statements={'Bảng cân đối kế toán':'balance_sheet','Kết quả kinh doanh':'income_statement','Lưu chuyển tiền tệ':'cash_flow'}
    for folder in folders:
        for path in sorted(Path(folder).glob('*.xlsx')):
            files+=1;book=load_workbook(path,read_only=True,data_only=True)
            for sheet in book:
                if sheet.title in statements:
                    for n,row in enumerate(sheet.iter_rows(min_row=15,values_only=True),15):
                        if isinstance(row[0],str):add(statements[sheet.title],row[0].strip(),
                            sum(numeric(v) for v in row[1:]),path,sheet.title,f'A{n}')
                elif sheet.title=='Sheet1':
                    rows=list(sheet.iter_rows(values_only=True))
                    for i,h in enumerate(rows[8]):
                        if not isinstance(h,str):continue
                        label=h.splitlines()[0].strip();prefix=label.split('.')[0].strip().upper()
                        st={'CĐKT':'balance_sheet','KQKD':'income_statement','LCTT':'cash_flow'}.get(prefix)
                        if st:add(st,label,sum(i<len(r) and numeric(r[i]) for r in rows[9:]),
                            path,sheet.title,f'{get_column_letter(i+1)}9')
            book.close()
    return {'files':files,'labels':list(labels.values())}

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--previous-taxonomy')
    p.add_argument('--baseline-ref',default='ada4998')
    p.add_argument('--workbooks',nargs='+',default=['bctc','bctc bank'])
    p.add_argument('--facts',required=True)
    p.add_argument('--output',default='docs/benchmarks/taxonomy_coverage.json')
    args=p.parse_args()
    previous={}
    baseline=(Path(args.previous_taxonomy).read_text(encoding='utf-8-sig') if args.previous_taxonomy else
        subprocess.check_output(['git','show',f'{args.baseline_ref}:spark/financial_account_taxonomy.csv']).decode('utf-8-sig'))
    with io.StringIO(baseline) as f:
        for row in csv.DictReader(f):
            for alias in row['aliases'].split(';'):
                previous[(row['statement_type'],_normalize(alias))]=row['canonical_metric']
    def old(statement,label):
        # Freeze the v10 cleaning behavior for a fair before/after comparison.
        normalized=_normalize(label)
        cleaned=re.sub(r'\b\d+\b',' ',normalized)
        cleaned=re.sub(r'^\s*(?:[a-d]|[ivxlcdm]{1,5})\s+','',cleaned)
        cleaned=re.sub(r'\s+',' ',cleaned).strip()
        return previous.get((statement,normalized)) or previous.get((statement,cleaned))
    def stats(rows,weight):
        total=sum(r[weight] for r in rows)
        before=sum(r[weight] for r in rows if old(r['statement_type'],r['label']))
        after=sum(r[weight] for r in rows if _canonical_metric(r['statement_type'],r['label']))
        return {'total':total,'mapped_before':before,'mapped_after':after,
            'coverage_before_pct':round(100*before/total,3),'coverage_after_pct':round(100*after/total,3)}
    inventory=workbook_inventory(args.workbooks)
    labels=inventory['labels']
    counts={}; stored_mapped=0;stored_total=0
    with gzip.open(args.facts,'rt',encoding='utf-8-sig',newline='') as f:
        for r in csv.DictReader(f):
            key=(r['statement_type'],r['account_label'])
            counts[key]=counts.get(key,0)+1;stored_total+=1
            stored_mapped+=bool(r['canonical_metric'] and not r['canonical_metric'].startswith('source_'))
    facts=[{'statement_type':s,'label':label,'count':n} for (s,label),n in counts.items()]
    core=[r for r in facts if r['statement_type'] in ('balance_sheet','income_statement','cash_flow')]
    examples=[{**r,'new_metric':_canonical_metric(r['statement_type'],r['label'])} for r in labels
        if not old(r['statement_type'],r['label']) and _canonical_metric(r['statement_type'],r['label'])]
    output={'taxonomy_version':TAXONOMY_VERSION,
        'baseline_ref':args.previous_taxonomy or args.baseline_ref,
        'canonical_metrics':len({r['canonical_metric'] for r in csv.DictReader(Path(__file__).with_name('financial_account_taxonomy.csv').open(encoding='utf-8'))}),
        'method':'Exact statement-aware alias matching, no code fallback; static audit, not a Silver/Gold rewrite.',
        'workbooks':{'files':inventory['files'],'core_unique_labels':len(labels),
            'numeric_cells':stats(labels,'numeric_cells')},
        'gold_export_all_statements':stats(facts,'count'),
        'gold_export_core_statements':stats(core,'count'),
        'stored_gold_baseline':{'rows':stored_total,'mapped':stored_mapped},
        'new_mapping_examples':sorted(examples,key=lambda x:-x['numeric_cells'])[:25]}
    target=Path(args.output);target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(json.dumps(output,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps({k:v for k,v in output.items() if k!='new_mapping_examples'},ensure_ascii=False,indent=2))

if __name__=='__main__':main()
