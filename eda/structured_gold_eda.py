"""Plot financial Gold data without generating duplicate feature exports."""
import json
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ROOT=Path(__file__).resolve().parent
def build():
    source=ROOT/'data'; output=ROOT/'output'; output.mkdir(exist_ok=True)
    df=pd.read_csv(source/'gold_health_features.csv')
    checks=pd.read_csv(source/'gold_validations.csv')
    ratios=['current_ratio','quick_ratio_ex_inventory','cash_ratio','liabilities_to_assets','liabilities_to_equity','gross_margin','operating_margin','net_margin','roa_average_assets','roe_average_equity','operating_cashflow_to_net_income','operating_cashflow_to_current_liabilities']
    for c in ratios: df[c]=pd.to_numeric(df[c],errors='coerce')
    for c in ['total_assets','total_liabilities','equity','net_revenue','profit_after_tax','operating_cash_flow','revenue_yoy','profit_yoy','assets_yoy']:
        if c in df: df[c]=pd.to_numeric(df[c],errors='coerce')
    df['year']=pd.to_datetime(df.reporting_period_end).dt.year
    coverage=df.groupby('year').agg(companies=('ticker','nunique'),rows=('ticker','size'),mean_coverage=('feature_coverage','mean'))
    if 'sector' in df:
        sector=df.groupby('sector')[ratios].median()
        sector[['liabilities_to_assets','roa_average_assets','roe_average_equity']].plot.barh(subplots=True,figsize=(12,9),legend=False)
        plt.tight_layout(); plt.savefig(output/'structured_03_sector_medians.png',dpi=160); plt.close('all')
    df.groupby('year')[['net_margin','roa_average_assets','roe_average_equity']].median().plot(figsize=(10,4),title='Yearly median profitability (available inputs)')
    plt.tight_layout(); plt.savefig(output/'structured_04_profitability_trend.png',dpi=160); plt.close('all')
    axes=coverage[['companies','mean_coverage']].plot(subplots=True,figsize=(10,6),legend=False,title=['Companies by reporting year','Mean available ratios / 12'])
    plt.tight_layout(); plt.savefig(output/'structured_01_year_coverage.png',dpi=160); plt.close('all')
    df[ratios].notna().mean().sort_values().plot.barh(figsize=(10,6),title='Ratio coverage across issuer-years')
    plt.xlabel('Share with calculable input'); plt.tight_layout(); plt.savefig(output/'structured_02_ratio_coverage.png',dpi=160); plt.close('all')
    for col in ['current_ratio','liabilities_to_assets','net_margin','roa_average_assets','roe_average_equity','operating_cashflow_to_net_income']:
        fig,ax=plt.subplots(figsize=(9,4)); series=df[col].dropna(); lo,hi=series.quantile([.01,.99]) if len(series) else (0,1)
        series.clip(lo,hi).hist(bins=35,ax=ax); ax.set_title(col+' (display clipped at p1/p99; export unchanged)')
        fig.tight_layout(); fig.savefig(output/('structured_distribution_'+col+'.png'),dpi=160); plt.close(fig)
    metadata=json.loads((source/'structured_summary.json').read_text(encoding='utf-8'))
    by_statement=metadata.get('gold_by_statement',{})
    if by_statement:
        pd.Series(by_statement).sort_values().plot.barh(title='Gold fact rows by statement',figsize=(9,4))
        plt.tight_layout(); plt.savefig(output/'structured_05_fact_rows.png',dpi=160); plt.close('all')
    fact_summary={'rows':metadata.get('gold_facts'),'by_statement':by_statement,'mapped_core_rows':metadata.get('core_mapped_facts')}
    report={'feature_rows':len(df),'tickers':int(df.ticker.nunique()),'years':sorted(df.year.unique().tolist()),'facts':fact_summary,
        'ratio_non_null':df[ratios].count().to_dict(),'checks':checks.validation_status.value_counts().to_dict(),
        'extreme_values':{c:int(((df[c]<df[c].quantile(.01))|(df[c]>df[c].quantile(.99))).sum()) for c in ratios}}
    (source/'structured_eda_summary.json').write_text(json.dumps(report,indent=2),encoding='utf-8')
    print(json.dumps(report,indent=2))
    return df,checks,coverage
if __name__=='__main__': build()
