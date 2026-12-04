"""Recompute a bounded set of annual health features from existing Silver facts."""
import argparse
import json
import time
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from bronze_extract import _iceberg_spark

BALANCE = ['current_assets','current_liabilities','total_assets','total_liabilities','equity','inventory','cash_and_cash_equivalents','noncurrent_assets']
FLOW = ['net_revenue','gross_profit','operating_profit','profit_after_tax','operating_cash_flow']
RATIOS = ['current_ratio','quick_ratio_ex_inventory','cash_ratio','liabilities_to_assets','liabilities_to_equity','gross_margin','operating_margin','net_margin','roa_average_assets','roe_average_equity','operating_cashflow_to_net_income','operating_cashflow_to_current_liabilities']
GOLD = 'nessie.gold.financial_health_features'

def emit(event, **values):
    print('TRANSFORM_DEMO ' + json.dumps({'event':event,**values},ensure_ascii=False,default=str),flush=True)

def snapshot(spark):
    return spark.sql(f'SELECT snapshot_id, committed_at FROM {GOLD}.snapshots ORDER BY committed_at DESC LIMIT 1').first().asDict()

def main():
    started = time.perf_counter()
    parser=argparse.ArgumentParser()
    parser.add_argument('--tickers',default='FPT,HPG,VNM,ACB')
    parser.add_argument('--year',type=int,default=2025)
    parser.add_argument('--run-id',required=True)
    args=parser.parse_args()
    tickers=[t.strip().upper() for t in args.tickers.split(',') if t.strip()]
    if not tickers or len(tickers)>10 or any(not t.isalnum() for t in tickers):
        raise ValueError('Use 1–10 alphanumeric tickers')
    spark=_iceberg_spark(); spark.sparkContext.setLogLevel('WARN')
    emit('runtime', master=spark.sparkContext.master, application_id=spark.sparkContext.applicationId,
         startup_seconds=round(time.perf_counter()-started,3))
    selected=None
    try:
        before=snapshot(spark); total_before=spark.table(GOLD).count()
        existing=(spark.table(GOLD).where(F.col('ticker').isin(tickers) & (F.col('fiscal_year')==args.year)
                    & (F.col('reporting_scope')=='consolidated') & (F.col('currency')=='VND')).cache())
        if existing.count()!=len(tickers): raise ValueError('Expected exactly one existing annual consolidated VND Gold row per ticker')
        facts=(spark.table('nessie.silver.financial_statement_facts')
            .where(F.col('ticker').isin(tickers) & F.col('fiscal_year').between(args.year-1,args.year)
                & (F.col('reporting_scope')=='consolidated') & (F.col('currency')=='VND')
                & F.col('canonical_metric').isin(BALANCE+FLOW) & F.col('normalized_value').isNotNull()
                & F.col('reliability_status').isin('normalized_structured_candidate','normalized_candidate','normalized_inferred_candidate'))
            .where(((F.col('statement_type')=='balance_sheet') & (F.col('period_role')=='closing_balance'))
                | (F.col('statement_type').isin('income_statement','cash_flow') & F.col('period_role').isin('year_to_date','annual'))))
        rank=Window.partitionBy('ticker','reporting_scope','currency','fiscal_year','statement_type','canonical_metric','period_role').orderBy(
            F.col('source_priority').desc_nulls_last(),'row_index','value_column_index','source_uri')
        selected=facts.withColumn('_rank',F.row_number().over(rank)).where('_rank=1').cache()
        emit('silver_inputs',source_rows=facts.count(),selected_rows=selected.count(),tickers=tickers,years=[args.year-1,args.year])
        expressions=[]
        for name in BALANCE+FLOW:
            statement='balance_sheet' if name in BALANCE else ('cash_flow' if name=='operating_cash_flow' else 'income_statement')
            expressions.append(F.max(F.when((F.col('canonical_metric')==name)&(F.col('statement_type')==statement),F.col('normalized_value'))).alias(name))
        annual=selected.groupBy('ticker','reporting_scope','currency','fiscal_year').agg(*expressions)
        history=Window.partitionBy('ticker','reporting_scope','currency').orderBy('fiscal_year')
        annual=(annual.withColumn('_previous_year',F.lag('fiscal_year').over(history))
            .withColumn('_previous_assets',F.lag('total_assets').over(history))
            .withColumn('_previous_equity',F.lag('equity').over(history)).where(F.col('fiscal_year')==args.year))
        def ratio(a,b):
            return F.when(b.isNotNull() & (b!=0),a.cast('decimal(28,8)')/b.cast('decimal(28,8)')).cast('decimal(24,8)')
        c=F.col
        bank=existing.select('ticker','sector').withColumn('_bank',F.col('sector')=='Ngân hàng')
        annual=annual.join(bank,'ticker')
        both_years=c('_previous_year')==args.year-1
        avg_assets=F.when(both_years,(c('total_assets')+c('_previous_assets'))/2)
        avg_equity=F.when(both_years,(c('equity')+c('_previous_equity'))/2)
        definitions={
            'current_ratio':ratio(c('current_assets'),c('current_liabilities')),
            'quick_ratio_ex_inventory':ratio(c('current_assets')-c('inventory'),c('current_liabilities')),
            'cash_ratio':ratio(c('cash_and_cash_equivalents'),c('current_liabilities')),
            'liabilities_to_assets':ratio(c('total_liabilities'),c('total_assets')),
            'liabilities_to_equity':ratio(c('total_liabilities'),c('equity')),
            'gross_margin':ratio(c('gross_profit'),c('net_revenue')),
            'operating_margin':ratio(c('operating_profit'),c('net_revenue')),
            'net_margin':ratio(c('profit_after_tax'),c('net_revenue')),
            'roa_average_assets':ratio(c('profit_after_tax'),avg_assets),
            'roe_average_equity':ratio(c('profit_after_tax'),avg_equity),
            'operating_cashflow_to_net_income':ratio(c('operating_cash_flow'),c('profit_after_tax')),
            'operating_cashflow_to_current_liabilities':ratio(c('operating_cash_flow'),c('current_liabilities'))}
        bank_valid={'liabilities_to_assets','liabilities_to_equity','roa_average_assets','roe_average_equity','operating_cashflow_to_net_income'}
        for name,expression in definitions.items():
            if name not in bank_valid: expression=F.when(~c('_bank'),expression)
            annual=annual.withColumn(name,expression)
        annual=annual.withColumn('feature_coverage',sum(F.when(c(name).isNotNull(),1).otherwise(0) for name in RATIOS))
        # Accounting checks operate on the same deduplicated Silver inputs.
        accounting=(annual.select('ticker','total_assets','total_liabilities','equity')
            .withColumn('difference',c('total_assets')-c('total_liabilities')-c('equity'))
            .withColumn('passed',F.abs(c('difference'))<=F.greatest(F.lit(1),F.abs(c('total_assets'))*F.lit('0.0001').cast('decimal(8,4)'))))
        accounting_rows=[r.asDict() for r in accounting.collect()]
        if any(r['passed'] is not True for r in accounting_rows): raise ValueError('Accounting inputs missing or assets/liabilities/equity check failed')
        emit('accounting_checks',rows=accounting_rows)
        # Preserve existing identities and source provenance; update only derived fields.
        columns=['total_assets','total_liabilities','equity','net_revenue','profit_after_tax','operating_cash_flow',*RATIOS,'feature_coverage']
        recomputed=annual.select('ticker',*[c(name).alias('_new_'+name) for name in columns])
        joined=existing.join(recomputed,'ticker')
        mismatches=[]
        for r in joined.select('ticker',*[c(n) for n in RATIOS],*[c('_new_'+n) for n in RATIOS]).collect():
            for name in RATIOS:
                a,b=r[name],r['_new_'+name]
                if (a is None)!=(b is None) or (a is not None and abs(a-b)>__import__('decimal').Decimal('0.00000001')):
                    mismatches.append({'ticker':r['ticker'],'metric':name,'before':a,'after':b})
        if mismatches: raise ValueError('Recomputed ratios differ from baseline: '+json.dumps(mismatches,default=str))
        target_schema=spark.table(GOLD).schema
        updated=joined.select(*[
            (c('_new_'+field.name).cast(field.dataType) if field.name in columns else
             F.lit(args.run_id) if field.name=='processing_run_id' else
             F.current_timestamp() if field.name=='processed_at' else c(field.name)).alias(field.name)
            for field in target_schema.fields]).cache()
        emit('gold_values',rows=[r.asDict() for r in updated.select('ticker','fiscal_year',*RATIOS,'feature_coverage').collect()])
        updated.createOrReplaceTempView('demo_health_update')
        spark.sql(f'''MERGE INTO {GOLD} t USING demo_health_update q ON t.feature_id=q.feature_id
            WHEN MATCHED THEN UPDATE SET *''')
        after=snapshot(spark); total_after=spark.table(GOLD).count()
        committed=spark.table(GOLD).where(F.col('processing_run_id')==args.run_id).count()
        if total_after!=total_before or committed!=len(tickers) or after['snapshot_id']==before['snapshot_id']:
            raise ValueError('Gold commit verification failed')
        emit('completed',run_id=args.run_id,updated_rows=committed,total_gold_rows_before=total_before,
            total_gold_rows_after=total_after,before_snapshot=before,after_snapshot=after,duplicate_rows_added=0,
            process_seconds=round(time.perf_counter()-started,3))
        updated.unpersist();existing.unpersist()
    finally:
        if selected is not None: selected.unpersist()
        spark.stop()

if __name__=='__main__': main()
