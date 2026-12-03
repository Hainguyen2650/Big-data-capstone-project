"""Build company/year EDA and Power BI CSV exports from the Gold snapshot."""
import json
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ROOT=Path(__file__).resolve().parent
def build():
    source=ROOT/'data'; output=ROOT/'output'; output.mkdir(exist_ok=True)
    df=(pd.DataFrame(json.loads((source/'financial_health_features.json').read_text(encoding='utf-8')))
        if (source/'financial_health_features.json').exists() else pd.read_csv(source/'gold_health_features.csv'))
    checks=(pd.DataFrame(json.loads((source/'financial_validations.json').read_text(encoding='utf-8')))
        if (source/'financial_validations.json').exists() else pd.read_csv(source/'gold_validations.csv'))
    ratios=['current_ratio','quick_ratio_ex_inventory','cash_ratio','liabilities_to_assets','liabilities_to_equity','gross_margin','operating_margin','net_margin','roa_average_assets','roe_average_equity','operating_cashflow_to_net_income','operating_cashflow_to_current_liabilities']
    for c in ratios: df[c]=pd.to_numeric(df[c],errors='coerce')
    for c in ['total_assets','total_liabilities','equity','net_revenue','profit_after_tax','operating_cash_flow','revenue_yoy','profit_yoy','assets_yoy']:
        if c in df: df[c]=pd.to_numeric(df[c],errors='coerce')
    df['year']=pd.to_datetime(df.reporting_period_end).dt.year
    df.to_csv(source/'gold_health_features.csv',index=False,encoding='utf-8-sig')
    checks.to_csv(source/'gold_validations.csv',index=False,encoding='utf-8-sig')
    extra=[c for c in ['company_name','sector'] if c in df]
    companies=df[['ticker',*extra]].drop_duplicates('ticker').sort_values('ticker')
    companies.to_csv(source/'dim_company.csv',index=False,encoding='utf-8-sig')
    coverage=df.groupby('year').agg(companies=('ticker','nunique'),rows=('ticker','size'),mean_coverage=('feature_coverage','mean'))
    coverage.to_csv(source/'gold_coverage_by_year.csv',encoding='utf-8-sig')
    df.groupby('ticker').agg(years=('year','nunique'),first_year=('year','min'),last_year=('year','max'),mean_coverage=('feature_coverage','mean')).to_csv(source/'gold_company_coverage.csv',encoding='utf-8-sig')
    if 'sector' in df:
        sector=df.groupby('sector')[ratios].median()
        sector.to_csv(source/'gold_sector_medians.csv',encoding='utf-8-sig')
        sector[['liabilities_to_assets','roa_average_assets','roe_average_equity']].plot.barh(subplots=True,figsize=(12,9),legend=False)
        plt.tight_layout(); plt.savefig(output/'structured_03_sector_medians.png',dpi=160); plt.close('all')
    df.groupby('year')[['net_margin','roa_average_assets','roe_average_equity']].median().plot(figsize=(10,4),title='Yearly median profitability (available inputs)')
    plt.tight_layout(); plt.savefig(output/'structured_04_profitability_trend.png',dpi=160); plt.close('all')
    if 'applicable_feature_count' in df:
        df['coverage_share']=df.feature_coverage/df.applicable_feature_count
        df[['ticker','year','feature_coverage','applicable_feature_count','coverage_share','review_reasons']].to_csv(source/'gold_missing_inputs.csv',index=False,encoding='utf-8-sig')
    axes=coverage[['companies','mean_coverage']].plot(subplots=True,figsize=(10,6),legend=False,title=['Companies by reporting year','Mean available ratios / 12'])
    plt.tight_layout(); plt.savefig(output/'structured_01_year_coverage.png',dpi=160); plt.close('all')
    df[ratios].notna().mean().sort_values().plot.barh(figsize=(10,6),title='Ratio coverage across issuer-years')
    plt.xlabel('Share with calculable input'); plt.tight_layout(); plt.savefig(output/'structured_02_ratio_coverage.png',dpi=160); plt.close('all')
    for col in ['current_ratio','liabilities_to_assets','net_margin','roa_average_assets','roe_average_equity','operating_cashflow_to_net_income']:
        fig,ax=plt.subplots(figsize=(9,4)); series=df[col].dropna(); lo,hi=series.quantile([.01,.99]) if len(series) else (0,1)
        series.clip(lo,hi).hist(bins=35,ax=ax); ax.set_title(col+' (display clipped at p1/p99; export unchanged)')
        fig.tight_layout(); fig.savefig(output/('structured_distribution_'+col+'.png'),dpi=160); plt.close(fig)
    fact_summary={}
    if (source/'gold_facts.csv.gz').exists():
        by_statement={}; by_ticker={}; blanks=0; total=0; mapped=0; sample=[]
        for chunk in pd.read_csv(source/'gold_facts.csv.gz',chunksize=20000,low_memory=False):
            total+=len(chunk); blanks+=int(chunk.normalized_value.isna().sum()); mapped+=int((~chunk.canonical_metric.str.startswith('source_')).sum())
            for k,n in chunk.statement_type.value_counts().items(): by_statement[k]=by_statement.get(k,0)+int(n)
            for k,n in chunk.ticker.value_counts().items(): by_ticker[k]=by_ticker.get(k,0)+int(n)
            sample.extend(chunk.groupby('ticker',sort=False).head(1).to_dict('records'))
        pd.DataFrame(sample).drop_duplicates('ticker').to_csv(source/'gold_company_fact_samples.csv',index=False,encoding='utf-8-sig')
        pd.Series(by_statement).sort_values().plot.barh(title='Gold fact rows by statement',figsize=(9,4))
        plt.tight_layout(); plt.savefig(output/'structured_05_fact_rows.png',dpi=160); plt.close('all')
        pd.Series(by_ticker,name='fact_rows').rename_axis('ticker').to_csv(source/'gold_facts_by_company.csv',encoding='utf-8-sig')
        fact_summary={'rows':total,'blank_amounts':blanks,'mapped_core_rows':mapped,'by_statement':by_statement,'tickers':len(by_ticker)}
    report={'feature_rows':len(df),'tickers':int(df.ticker.nunique()),'years':sorted(df.year.unique().tolist()),'facts':fact_summary,
        'ratio_non_null':df[ratios].count().to_dict(),'checks':checks.validation_status.value_counts().to_dict(),
        'extreme_values':{c:int(((df[c]<df[c].quantile(.01))|(df[c]>df[c].quantile(.99))).sum()) for c in ratios}}
    (source/'structured_eda_summary.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps(report,indent=2))
    return df,checks,coverage
if __name__=='__main__': build()
