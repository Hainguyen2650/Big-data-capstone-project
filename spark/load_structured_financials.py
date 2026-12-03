"""Load normalized workbook cells into existing Iceberg Silver and Gold contracts.

Silver preserves all source cells. Gold selects one source per issuer/year/metric;
auxiliary notes retain source-specific identities. Raw PDF links are by ticker,
not claims that a workbook value was extracted from the linked PDF.
"""
import json, os, csv, gzip
from collections import defaultdict, Counter
from decimal import Decimal
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F
from bronze_extract import _iceberg_spark, _s3_client
from financial_semantics import ensure_financial_tables

BUCKET='big-data-capstone-lakehouse'
PREFIX='warehouse/structured-input/v1/'
RUN='structured-bctc-v1'
EXTRA={'data_origin':'string','source_sheet':'string','source_cell':'string','reporting_scope':'string',
       'sector':'string','company_name':'string','source_priority':'int','raw_document_uris':'array<string>'}
FEATURE_EXTRA={'sector':'string','company_name':'string','fiscal_year':'int','total_assets':'decimal(38,4)',
    'total_liabilities':'decimal(38,4)','equity':'decimal(38,4)','net_revenue':'decimal(38,4)',
    'profit_after_tax':'decimal(38,4)','operating_cash_flow':'decimal(38,4)',
    'revenue_yoy':'decimal(24,8)','profit_yoy':'decimal(24,8)','assets_yoy':'decimal(24,8)',
    'applicable_feature_count':'int','accounting_status':'string'}

def main():
    os.environ.setdefault('AWS_ACCESS_KEY_ID',os.environ['MINIO_ACCESS_KEY'])
    os.environ.setdefault('AWS_SECRET_ACCESS_KEY',os.environ['MINIO_SECRET_KEY'])
    s3=_s3_client(); spark=_iceberg_spark()
    try:
        ensure_financial_tables(spark)
        s3.download_file(BUCKET,PREFIX+'facts.jsonl','/tmp/structured-facts.jsonl')
        records=[json.loads(x) for x in Path('/tmp/structured-facts.jsonl').read_text(encoding='utf-8').splitlines()]
        links=({r['ticker']:r['uris'] for r in spark.table('nessie.bronze.pdf_pages').groupBy('ticker').agg(F.collect_set('source_uri').alias('uris')).collect() if r['ticker']}
            if spark.catalog.tableExists('nessie.bronze.pdf_pages') else {})
        silver='nessie.silver.financial_statement_facts'; gold='nessie.gold.financial_metrics'; features='nessie.gold.financial_health_features'
        for table in [silver,gold]:
            present=set(spark.table(table).columns)
            for col,kind in EXTRA.items():
                if col not in present: spark.sql(f'ALTER TABLE {table} ADD COLUMNS ({col} {kind})')
        present=set(spark.table(features).columns)
        for col,kind in FEATURE_EXTRA.items():
            if col not in present: spark.sql(f'ALTER TABLE {features} ADD COLUMNS ({col} {kind})')
        validation_table='nessie.gold.financial_validations'
        if 'ticker' not in spark.table(validation_table).columns:
            spark.sql(f'ALTER TABLE {validation_table} ADD COLUMNS (ticker STRING)')
        for r in records: r['raw_document_uris']=links.get(r['ticker'],[])
        with open('/tmp/cells.jsonl','w',encoding='utf-8') as f:
            for r in records: f.write(json.dumps(r,ensure_ascii=False)+'\n')
        # Target schema is authoritative: no float conversion of Decimal values.
        sdf=spark.read.schema(spark.table(silver).schema).json('/tmp/cells.jsonl').cache()
        sdf.createOrReplaceTempView('structured_cells')
        spark.sql(f'''MERGE INTO {silver} t USING structured_cells q ON t.fact_id=q.fact_id
            WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *''')
        chosen={}; duplicate_values=0
        for r in records:
            key=(r['ticker'],r['reporting_scope'],r['reporting_period_end'],r['statement_type'],r['canonical_metric'])
            rank=(-r['source_priority'],r['row_index'],r['value_column_index'],r['source_uri'])
            if key in chosen and Decimal(chosen[key][1]['normalized_value']) != Decimal(r['normalized_value']): duplicate_values+=1
            if key not in chosen or rank<chosen[key][0]: chosen[key]=(rank,r)
        selected=[v[1] for v in chosen.values()]
        with open('/tmp/gold.jsonl','w',encoding='utf-8') as f:
            for r in selected: f.write(json.dumps(r,ensure_ascii=False)+'\n')
        gdf=spark.read.schema(spark.table(gold).schema).json('/tmp/gold.jsonl')
        if gdf.where(F.col('ticker').isNull() | F.col('normalized_value').isNull() | F.col('reporting_period_end').isNull()).limit(1).count():
            raise ValueError('Invalid required fields in structured Gold; publication stopped')
        # Gold financial outputs intentionally contain the structured dataset.
        # OCR facts remain auditable in Silver and original Bronze is untouched.
        gdf.writeTo(gold).overwrite(F.lit(True))
        groups=defaultdict(dict); meta={}; source_uris=defaultdict(set)
        for r in selected:
            if r['statement_type'] not in ('balance_sheet','income_statement','cash_flow'): continue
            k=(r['ticker'],r['reporting_period_end']); groups[k][(r['statement_type'],r['canonical_metric'])]=Decimal(r['normalized_value']); meta[k]=r
            source_uris[k].add(r['source_uri'])
        health=[]; checks=[]; now=datetime.now(timezone.utc).isoformat()
        def div(a,b): return str((a/b).quantize(Decimal('.00000001'))) if a is not None and b not in (None,0) else None
        for (ticker,date),vals in sorted(groups.items()):
            r=meta[(ticker,date)]; year=int(date[:4]); prior=groups.get((ticker,f'{year-1}-12-31'),{})
            def v(m,st='balance_sheet'): return vals.get((st,m))
            def avg(m):
                a,b=v(m),prior.get(('balance_sheet',m)); return (a+b)/2 if a is not None and b is not None else None
            bank=norm(r.get('sector'))=='ngan hang'
            asset,liab,eq,ca,cl,inv,cash=[v(m) for m in ['total_assets','total_liabilities','equity','current_assets','current_liabilities','inventory','cash_and_cash_equivalents']]
            rev=v('net_revenue','income_statement'); profit=v('profit_after_tax','income_statement'); cfo=v('operating_cash_flow','cash_flow')
            ratios=dict(current_ratio=div(ca,cl) if not bank else None,
                quick_ratio_ex_inventory=div(ca-inv,cl) if ca is not None and inv is not None and not bank else None,
                cash_ratio=div(cash,cl) if not bank else None,liabilities_to_assets=div(liab,asset),liabilities_to_equity=div(liab,eq),
                gross_margin=div(v('gross_profit','income_statement'),rev) if not bank else None,
                operating_margin=div(v('operating_profit','income_statement'),rev) if not bank else None,
                net_margin=div(profit,rev) if not bank else None,roa_average_assets=div(profit,avg('total_assets')),
                roe_average_equity=div(profit,avg('equity')),operating_cashflow_to_net_income=div(cfo,profit),
                operating_cashflow_to_current_liabilities=div(cfo,cl) if not bank else None)
            coverage=sum(x is not None for x in ratios.values())
            uris=sorted(source_uris[(ticker,date)])
            from hashlib import sha256
            fid=sha256(f'{RUN}|{ticker}|{date}|consolidated'.encode()).hexdigest()
            def growth(metric,statement):
                old=prior.get((statement,metric)); current=v(metric,statement)
                return div(current-old,abs(old)) if old not in (None,0) and current is not None else None
            health.append(dict(feature_id=fid,processing_run_id=RUN,ticker=ticker,source_uri=';'.join(uris),reporting_scope='consolidated',
                reporting_period_end=date,flow_period_role='annual',currency='VND',**ratios,feature_coverage=coverage,
                reliability_status='structured_candidate',review_reasons='bank_ratios_not_applicable' if bank else ('missing_inputs' if coverage<12 else None),
                data_origin='structured_workbook',processed_at=now,sector=r.get('sector'),company_name=r.get('company_name'),fiscal_year=year,
                total_assets=str(asset) if asset is not None else None,total_liabilities=str(liab) if liab is not None else None,
                equity=str(eq) if eq is not None else None,net_revenue=str(rev) if rev is not None else None,
                profit_after_tax=str(profit) if profit is not None else None,operating_cash_flow=str(cfo) if cfo is not None else None,
                revenue_yoy=growth('net_revenue','income_statement'),profit_yoy=growth('profit_after_tax','income_statement'),
                assets_yoy=growth('total_assets','balance_sheet'),applicable_feature_count=5 if bank else 12))
            for rule,actual,expected in [('assets_equals_liabilities_plus_equity',asset,liab+eq if liab is not None and eq is not None else None),
                 ('assets_equals_sources',asset,v('total_liabilities_and_equity')),
                 ('current_plus_noncurrent_assets',ca+v('noncurrent_assets') if ca is not None and v('noncurrent_assets') is not None else None,asset)]:
                tol=max(Decimal(1),abs(expected)*Decimal('.0001')) if expected is not None else None
                status='not_evaluable' if actual is None or expected is None else ('passed' if abs(actual-expected)<=tol else 'failed')
                checks.append(dict(validation_id=sha256(f'{fid}|{rule}'.encode()).hexdigest(),processing_run_id=RUN,ticker=ticker,source_uri=';'.join(uris),statement_type='balance_sheet',
                    reporting_period_end=date,period_role='closing_balance',validation_rule=rule,validation_status=status,
                    actual_value=str(actual) if actual is not None else None,expected_value=str(expected) if expected is not None else None,
                    difference_value=str(actual-expected) if actual is not None and expected is not None else None,tolerance_value=str(tol) if tol is not None else None,checked_at=now))
        for h in health:
            relevant=[c['validation_status'] for c in checks if c['ticker']==h['ticker'] and c['reporting_period_end']==h['reporting_period_end']]
            h['accounting_status']='failed' if 'failed' in relevant else ('partial_pass' if 'not_evaluable' in relevant else 'passed')
            if h['accounting_status']=='failed': h['reliability_status']='accounting_check_failed'
        for table,data in [(features,health),('nessie.gold.financial_validations',checks)]:
            path='/tmp/'+table.rsplit('.',1)[1]+'.jsonl'
            Path(path).write_text('\n'.join(json.dumps(r,ensure_ascii=False) for r in data),encoding='utf-8')
            spark.read.schema(spark.table(table).schema).json(path).writeTo(table).overwrite(F.lit(True))
        expected={'nessie.gold.financial_metrics':len(selected),features:len(health),'nessie.gold.financial_validations':len(checks)}
        verified={t:spark.table(t).count() for t in expected}
        if verified != expected: raise ValueError(f'Committed row counts differ: {verified} versus {expected}')
        with gzip.open('/tmp/gold_facts.csv.gz','wt',encoding='utf-8',newline='') as f:
            columns=list(selected[0]); writer=csv.DictWriter(f,fieldnames=columns); writer.writeheader()
            for row in selected: writer.writerow({**row,'raw_document_uris':json.dumps(row['raw_document_uris'])})
        s3.upload_file('/tmp/gold_facts.csv.gz',BUCKET,'warehouse/eda/gold_facts.csv.gz')
        summary=dict(run_id=RUN,silver_source_cells=len(records),gold_facts=len(selected),tickers=len({r['ticker'] for r in selected}),
            feature_rows=len(health),validation_status=dict(Counter(x['validation_status'] for x in checks)),
            raw_ticker_matches=len({r['ticker'] for r in selected} & links.keys()),source_value_conflicts=duplicate_values,
            gold_by_statement=dict(Counter(r['statement_type'] for r in selected)),
            core_mapped_facts=sum(not r['canonical_metric'].startswith('source_') for r in selected),verified_table_counts=verified,
            feature_coverage=dict(Counter(x['feature_coverage'] for x in health)))
        for name,data in [('financial_health_features',health),('financial_validations',checks)]:
            s3.put_object(Bucket=BUCKET,Key=f'warehouse/eda/{name}.json',Body=json.dumps(data,ensure_ascii=False).encode(),ContentType='application/json')
        s3.put_object(Bucket=BUCKET,Key='warehouse/eda/structured_summary.json',Body=json.dumps(summary).encode(),ContentType='application/json')
        print('STRUCTURED_LOAD_RESULT '+json.dumps(summary),flush=True)
        sdf.unpersist()
    finally: spark.stop()

def norm(x):
    import unicodedata
    return ''.join(c for c in unicodedata.normalize('NFD',str(x or '').lower()) if unicodedata.category(c)!='Mn').replace('đ','d')
if __name__=='__main__': main()
