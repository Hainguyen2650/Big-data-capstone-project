"""Build a native Power BI project using DataViz.pbix styling and Gold CSVs."""
from __future__ import annotations
import copy
import csv
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import statistics
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'output/powerbi'
DATA = ROOT / 'eda/data'
REPORT = OUT / 'FinancialHealth.Report'
MODEL = OUT / 'FinancialHealth.SemanticModel'
for folder in (REPORT, MODEL):
    folder.mkdir(parents=True, exist_ok=True)
def dump(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')
def uid():
    return uuid.uuid4().hex[:20]
def read_csv(name):
    with (DATA / name).open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))
health = read_csv('gold_health_features.csv')
assert len(health) == 990
grain = [(r['ticker'],r['reporting_period_start'],r['reporting_period_end'],r['reporting_scope'],r['currency']) for r in health]
assert len(set(grain)) == len(grain), 'Duplicate company/period business grain'
assert {r['currency'] for r in health} == {'VND'}
assert {r['reporting_scope'] for r in health} == {'consolidated'}
ratios = ['current_ratio','quick_ratio_ex_inventory','cash_ratio','liabilities_to_assets','liabilities_to_equity',
          'gross_margin','operating_margin','net_margin','roa_average_assets','roe_average_equity',
          'operating_cashflow_to_net_income','operating_cashflow_to_current_liabilities']
amounts = ['total_assets','total_liabilities','equity','net_revenue','profit_after_tax','operating_cash_flow']
numbers = ratios + amounts + ['revenue_yoy','profit_yoy','assets_yoy']
def number(row, key):
    return Decimal(row[key]) if row.get(key) else None
checks = []
for r in health:
    a,l,e = (number(r,k) for k in ['total_assets','total_liabilities','equity'])
    if None not in (a,l,e) and abs(a-l-e) > max(Decimal(1),abs(a)*Decimal('0.0001')):
        checks.append({'ticker':r['ticker'],'year':r['year'],'rule':'A=L+E','difference':str(a-l-e)})
    for metric,num,den,positive in [('liabilities_to_assets','total_liabilities','total_assets',True),
                                  ('liabilities_to_equity','total_liabilities','equity',True),
                                  ('net_margin','profit_after_tax','net_revenue',True),
                                  ('operating_cashflow_to_net_income','operating_cash_flow','profit_after_tax',True)]:
        n,d,v = number(r,num),number(r,den),number(r,metric)
        if n is not None and d is not None and d > 0 and v is not None:
            if abs(v-n/d) > Decimal('0.000001'):
                checks.append({'ticker':r['ticker'],'year':r['year'],'rule':metric,'difference':str(v-n/d)})

z = zipfile.ZipFile('D:/DataViz.pbix')
layout = json.loads(z.read('Report/Layout').decode('utf-16-le'))
for name in z.namelist():
    if name.startswith('Report/StaticResources/'):
        p=REPORT/name[len('Report/'):];p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(z.read(name))
template = copy.deepcopy(layout['sections'][0]['visualContainers'])
dump(OUT/'FinancialHealth.pbip',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json',
    'version':'1.0','artifacts':[{'report':{'path':REPORT.name}}],'settings':{'enableAutoRecovery':True}})
dump(REPORT/'definition.pbir',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json',
    'version':'4.0','datasetReference':{'byPath':{'path':'../'+MODEL.name}}})
dump(MODEL/'definition.pbism',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json','version':'1.0','settings':{'qnaEnabled':False}})

def column(name, typ='string', hidden=False):
    c={'name':name,'dataType':typ,'sourceColumn':name,'summarizeBy':'none','isHidden':hidden}
    if typ=='double':c['formatString']='0.00'
    if name in ratios or name.endswith('_yoy') or name=='coverage_pct':c['formatString']='0.0%' if 'ratio' not in name and 'equity' not in name and 'assets' not in name and 'income' not in name and 'liabilities' not in name else '0.00x'
    return c

tables=[]
def table(name, columns, expression):
    tables.append({'name':name,'columns':columns,'partitions':[{'name':name,'mode':'import','source':{'type':'m','expression':expression.splitlines()}}]})

def csv_m(filename, types, keep=None, suffix='T'):
    type_pairs=','.join('{"'+k+'", '+v+'}' for k,v in types.items())
    select = 'Table.SelectColumns(H, {'+','.join('"'+c+'"' for c in keep)+'})' if keep else 'H'
    return f'''let
 S=Csv.Document(File.Contents(DataDir & "{filename}"),[Delimiter=",",Encoding=65001,QuoteStyle=QuoteStyle.Csv]),
 H=Table.PromoteHeaders(S,[PromoteAllScalars=true]),
 K={select},
 N=Table.ReplaceValue(K,"",null,Replacer.ReplaceValue,Table.ColumnNames(K)),
 T=Table.TransformColumnTypes(N,{{{type_pairs}}},"en-US")
in {suffix}'''

health_types = {k:'type number' for k in numbers}
health_types.update({k:'Int64.Type' for k in ['year','fiscal_year','feature_coverage','applicable_feature_count']})
health_types.update({'reporting_period_end':'type date','reporting_period_start':'type date'})
base=csv_m('gold_health_features.csv',health_types)
base=base.rsplit('in T',1)[0]+''',
 IsBank=Table.AddColumn(T,"is_bank",each [sector]="Ngân hàng",type logical),
 Audit=Table.AddColumn(IsBank,"audit_blocked",each
   (if [total_assets]=null or [total_liabilities]=null or [equity]=null then false else
    Number.Abs([total_assets]-[total_liabilities]-[equity])>List.Max({1,Number.Abs([total_assets])*0.0001}))
   or List.Contains({"failed","blocked","conflict"},[accounting_status]),type logical),
 Tier=Table.AddColumn(Audit,"rule_cohort",each if [transform_rule_version]="financial-transform-2026-12-v12" then "Current v12" else "Legacy rules",type text),
 C=Table.AddColumn(Tier,"coverage_pct",each if [applicable_feature_count]=null or [applicable_feature_count]=0 then null else [feature_coverage]/[applicable_feature_count],type number)
in C'''
hc=[column(k,'double' if k in numbers else 'int64' if k in ['year','fiscal_year','feature_coverage','applicable_feature_count'] else 'dateTime' if k in ['reporting_period_end','reporting_period_start'] else 'string', k in ['input_fact_ids','source_uri','data_origin']) for k in health[0]]
hc += [column('is_bank','boolean'),column('audit_blocked','boolean'),column('rule_cohort'),column('coverage_pct','double')]
table('Health',hc,base)
table('Company',[column(k) for k in ['ticker','company_name','sector']],csv_m('dim_company.csv',{}))
fact_cols=['fact_id','ticker','company_name','sector','fiscal_year','statement_type','canonical_metric','canonical_label',
           'account_label','normalized_value','currency','normalized_currency','normalized_unit','unit','reporting_scope','reporting_period_end',
           'period_role','mapping_status','source_uri','page_number','row_index','value_column_index','data_origin']
with (DATA/'gold_facts.csv').open(encoding='utf-8-sig',newline='') as f:fact_header=next(csv.reader(f))
fact_cols=[c for c in fact_cols if c in fact_header]
ft={k:'Int64.Type' for k in ['fiscal_year','page_number','row_index','value_column_index'] if k in fact_cols}
ft.update({'normalized_value':'type number','reporting_period_end':'type date'})
table('Facts',[column(k,'double' if k=='normalized_value' else 'int64' if k in ft and ft[k]=='Int64.Type' else 'dateTime' if k=='reporting_period_end' else 'string') for k in fact_cols],csv_m('gold_facts.csv',ft,fact_cols))
vals=read_csv('gold_validations.csv')
vt={k:'type number' for k in ['actual_value','expected_value','difference_value','tolerance_value']}
vt.update({'reporting_period_end':'type date','checked_at':'type datetime'})
vm=csv_m('gold_validations.csv',vt).rsplit('in T',1)[0]+''',
 R=Table.TransformColumns(T,{{"validation_rule",each if _="assets_equals_sources" then "assets_equals_total_funding" else if _="current_plus_noncurrent_assets" then "assets_equals_current_plus_noncurrent" else _,type text}}),
 Y=Table.AddColumn(R,"year",each Date.Year([reporting_period_end]),Int64.Type),
 Sorted=Table.Buffer(Table.Sort(Y,{{"checked_at",Order.Descending},{"validation_id",Order.Ascending}})),
 Current=Table.Distinct(Sorted,{"ticker","reporting_period_end","validation_rule"})
in Current'''
table('Validations',[column(k,'double' if k in vt and vt[k]=='type number' else 'dateTime' if k in ['reporting_period_end','checked_at'] else 'string') for k in vals[0]]+[column('year','int64')],vm)
for name,file in [('DocumentQuality','gold_document_quality.csv'),('ExtractionProfile','gold_extraction_profile_by_period.csv')]:
    rows=read_csv(file)
    # Retain all source fields; these corpus tables are not filtered by fiscal year.
    table(name,[column(k) for k in rows[0]],csv_m(file,{}))
table('Year',[column('Year','int64')],'''let Y=List.Sort(List.Distinct(List.RemoveNulls(List.Combine({Health[year],Facts[fiscal_year]})))) in Table.TransformColumnTypes(Table.FromList(Y,Splitter.SplitByNothing(),{"Year"}),{{"Year",Int64.Type}})''')
table('TrendYear',[column('Year','int64')],'''let Y=List.Sort(List.Distinct(Health[year])) in Table.TransformColumnTypes(Table.FromList(Y,Splitter.SplitByNothing(),{"Year"}),{{"Year",Int64.Type}})''')

measures=[]
formats={}
def measure(name,expr,fmt='0.00',folder='Overview'):
    if name in ['Companies','Company Periods','Negative CFO','Loss Companies','Low Quick','Blocked Rows','Current Rules Rows','Latest Check Count','Checks Passed','Checks Missing','Checks Failed','Checks Not Applicable','Fact Rows']:
        expr='COALESCE('+expr+',0)'
    measures.append({'name':name,'expression':expr,'formatString':fmt,'displayFolder':folder})
    formats[name]=fmt
measure('As of Year','COALESCE(SELECTEDVALUE(\'Year\'[Year]),CALCULATE(MAX(Health[year]),REMOVEFILTERS(\'Year\')))','0')
def asof(expr):
    return 'VAR y=[As of Year] RETURN CALCULATE('+expr+',KEEPFILTERS(\'Year\'[Year]=y))'
measure('Companies',asof('DISTINCTCOUNT(Health[ticker])'),'0')
measure('Company Periods','COUNTROWS(Health)','#,0','Quality')
measure('Assets Tn',asof('DIVIDE(SUM(Health[total_assets]),1000000000000)'),'#,0.0')
measure('Profit Bn',asof('DIVIDE(SUM(Health[profit_after_tax]),1000000000)'),'#,0')
measure('CFO Bn',asof('DIVIDE(SUM(Health[operating_cash_flow]),1000000000)'),'#,0')
measure('Revenue Bn',asof('DIVIDE(SUM(Health[net_revenue]),1000000000)'),'#,0')
measure('Equity Bn',asof('DIVIDE(SUM(Health[equity]),1000000000)'),'#,0')
valid='Health[audit_blocked]=FALSE()'
for name,col,fmt,bank in [('Median ROA','roa_average_assets','0.0%',False),('Median ROE','roe_average_equity','0.0%',False),
    ('Median Liabilities Assets','liabilities_to_assets','0.0%',False),('Median Liabilities Equity','liabilities_to_equity','0.00x',False),
    ('Median Current','current_ratio','0.00x',True),('Median Quick','quick_ratio_ex_inventory','0.00x',True),
    ('Median Cash','cash_ratio','0.00x',True),('Median Net Margin','net_margin','0.0%',True),
    ('Median CFO Profit','operating_cashflow_to_net_income','0.00x',False)]:
    filt=valid+(' && Health[is_bank]=FALSE()' if bank else '')+(' && Health[profit_after_tax]>0' if name=='Median CFO Profit' else '')
    measure(name,asof(f'MEDIANX(FILTER(Health,{filt}),Health[{col}])'),fmt,'Ratios')
measure('Coverage',asof('DIVIDE(SUM(Health[feature_coverage]),SUM(Health[applicable_feature_count]))'),'0.0%','Quality')
measure('Negative CFO',asof('COUNTROWS(FILTER(Health,NOT ISBLANK(Health[operating_cash_flow]) && Health[operating_cash_flow]<0))'),'0','Cash Flow')
measure('Loss Companies',asof('COUNTROWS(FILTER(Health,NOT ISBLANK(Health[profit_after_tax]) && Health[profit_after_tax]<0))'),'0','Cash Flow')
measure('Low Quick',asof('COUNTROWS(FILTER(Health,Health[is_bank]=FALSE() && NOT ISBLANK(Health[quick_ratio_ex_inventory]) && Health[quick_ratio_ex_inventory]<1))'),'0','Cash Flow')
measure('Blocked Rows',asof('COUNTROWS(FILTER(Health,Health[audit_blocked]=TRUE()))'),'0','Quality')
measure('Current Rules Rows',asof('COUNTROWS(FILTER(Health,Health[rule_cohort]="Current v12"))'),'0','Quality')
measure('Latest Check Count',asof('COUNTROWS(Validations)'),'#,0','Quality')
for name,status in [('Checks Passed','passed'),('Checks Missing','not_evaluable'),('Checks Failed','failed'),('Checks Not Applicable','not_applicable')]:
    measure(name,asof(f'COUNTROWS(FILTER(Validations,Validations[validation_status]="{status}"))'),'#,0','Quality')
measure('Fact Rows',asof('COUNTROWS(Facts)'),'#,0','Facts')
measure('Corpus Documents','COUNTROWS(DocumentQuality) more','#,0','Quality')
measures[-1]['expression']='COUNTROWS(DocumentQuality)'
measure('Fact Value Bn','IF(HASONEVALUE(Facts[fact_id]) && SELECTEDVALUE(Facts[currency])="VND" && SELECTEDVALUE(Facts[unit])="vnd",DIVIDE(SELECTEDVALUE(Facts[normalized_value]),1000000000))','#,0.000','Facts')
for name,col,fmt,bank in [('Current Ratio','current_ratio','0.00x',True),('Quick Ratio','quick_ratio_ex_inventory','0.00x',True),
    ('Cash Ratio','cash_ratio','0.00x',True),('ROA','roa_average_assets','0.0%',False),('ROE','roe_average_equity','0.0%',False),
    ('Liabilities Assets','liabilities_to_assets','0.0%',False),('CFO Profit','operating_cashflow_to_net_income','0.00x',False),
    ('Revenue Growth','revenue_yoy','0.0%',False),('Profit Growth','profit_yoy','0.0%',False)]:
    body=f'IF(COUNTROWS(Health)=1 && NOT SELECTEDVALUE(Health[audit_blocked],TRUE())'+(' && NOT SELECTEDVALUE(Health[is_bank],TRUE())' if bank else '')+(' && SELECTEDVALUE(Health[profit_after_tax])>0' if name=='CFO Profit' else '')+f',SELECTEDVALUE(Health[{col}]))'
    measure(name,asof(body),fmt,'Company')
for label,base_name in [('ROA','Median ROA'),('ROE','Median ROE'),('Profit','Profit Bn'),('CFO','CFO Bn'),('Revenue','Revenue Bn'),('Assets','Assets Tn')]:
    measure('Trend '+label,'VAR y=SELECTEDVALUE(TrendYear[Year]) RETURN CALCULATE(['+base_name+'],REMOVEFILTERS(\'Year\'),TREATAS({y},\'Year\'[Year]))',formats[base_name],'Trends')
measure('Context','"FY " & FORMAT([As of Year],"0") & " | Consolidated | VND | " & FORMAT([Companies],"0") & " companies"','General')
measure('Cash Conversion Axis Min','MIN(0,MINX(VALUES(Company[sector]),[Median CFO Profit]))','0.00','Display')
measure('Overview Insight','"FY " & FORMAT([As of Year],"0") & ": " & FORMAT([Negative CFO],"0") & " companies report negative operating cash flow; " & FORMAT([Loss Companies],"0") & " report a loss. Ratios are peer medians, not sums; use the sector filter before comparing."','General')
measure('Company Insight','VAR y=[As of Year] RETURN IF(HASONEVALUE(Company[ticker]),SELECTEDVALUE(Company[ticker]) & " | " & IF(ISBLANK([Quick Ratio]),"Liquidity: not applicable or unavailable", "Quick ratio " & FORMAT([Quick Ratio],"0.00x")) & " | CFO/profit " & FORMAT([CFO Profit],"0.00x") & " | Accounting: " & CALCULATE(SELECTEDVALUE(Health[accounting_status]),\'Year\'[Year]=y),"Select one company to inspect individual ratios. Use Overview for cohort medians.")','General')
measure('Quality Note','"Only " & FORMAT([Current Rules Rows],"0") & " rows in the selected year use v12; remaining rows retain legacy rules. Missing checks are not passes. The PDF extraction corpus is independent of financial fact coverage."','General')
table('Financial_Measures',[column('_dummy','int64',True)],'#table(type table [_dummy=Int64.Type],{{1}})')
tables[-1]['measures']=measures
relationships=[]
for tab,year_col in [('Health','year'),('Facts','fiscal_year'),('Validations','year')]:
    relationships += [{'name':uid(),'fromTable':tab,'fromColumn':'ticker','toTable':'Company','toColumn':'ticker','fromCardinality':'many','toCardinality':'one','crossFilteringBehavior':'oneDirection'},
                      {'name':uid(),'fromTable':tab,'fromColumn':year_col,'toTable':'Year','toColumn':'Year','fromCardinality':'many','toCardinality':'one','crossFilteringBehavior':'oneDirection'}]
dump(MODEL/'model.bim',{'name':'FinancialHealth','compatibilityLevel':1600,'model':{'culture':'en-US','defaultPowerBIDataSourceVersion':'powerBI_V3',
    'sourceQueryCulture':'en-US','expressions':[{'name':'DataDir','kind':'m','expression':'"'+str(DATA).replace('\\','/')+'/" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'}],
    'tables':tables,'relationships':relationships,'annotations':[{'name':'PBI_ProTooling','value':'["DevMode"]'},{'name':'__PBI_TimeIntelligenceEnabled','value':'0'}]}})

def lit(value):
    if isinstance(value,bool):v='true' if value else 'false'
    elif isinstance(value,str):v="'"+value.replace("'","''")+"'"
    else:v=str(value)+'D'
    return {'expr':{'Literal':{'Value':v}}}
def color(value):return {'solid':{'color':lit(value)}}
def props(**values):return [{'properties':values}]
def bind(table,name,role,measure=False):return (table,name,role,measure)
def m(name,role='Y'):return bind('Financial_Measures',name,role,True)
def c(table,name,role='Category'):return bind(table,name,role)
def visual(kind,fields,x,y,w,h,title='',base=None):
    v=copy.deepcopy(base) if base else {}
    name=uid();zindex=1000+len(fields)*10
    pos={'x':x,'y':y,'z':zindex,'width':w,'height':h,'tabOrder':zindex}
    cfg={'name':name,'layouts':[{'id':0,'position':pos}], 'singleVisual':{'visualType':kind,'drillFilterOtherVisuals':True}}
    sv=cfg['singleVisual']
    if base:
        old=json.loads(base['config'])['singleVisual']
        sv['objects']=copy.deepcopy(old.get('objects',{}));sv['vcObjects']=copy.deepcopy(old.get('vcObjects',{}))
    else:
        sv['objects']={};sv['vcObjects']={}
    sv['vcObjects'].update({'background':props(show=lit(True),color=color('#FFFFFF'),transparency=lit(0)),
        'border':props(show=lit(True),color=color('#272264'),radius=lit(10),width=lit(1)),
        'title':props(show=lit(bool(title)),text=lit(title),fontSize=lit(11),fontColor=color('#272264'))})
    if fields:
        aliases={t:'t'+str(i) for i,t in enumerate(dict.fromkeys(f[0] for f in fields))}
        selects=[];projections={};order={};meta=[];transforms=[];roles=[]
        for i,(tab,col,role,is_measure) in enumerate(fields):
            typ='Measure' if is_measure else 'Column'
            expr={typ:{'Expression':{'SourceRef':{'Source':aliases[tab]}},'Property':col}}
            ref=tab+'.'+col
            selects.append({**expr,'Name':ref,'NativeReferenceName':col})
            active=(role=='Category' or (role=='Values' and kind=='slicer')) and not is_measure
            projections.setdefault(role,[]).append({'queryRef':ref,**({'active':True} if active else {})})
            order.setdefault(role,[]).append(i)
            fmt=formats.get(col,'') if is_measure else ''
            meta.append({'Restatement':col,'Name':ref,'Type':1 if is_measure else 2048,**({'Format':fmt} if fmt else {})})
            source_expr={typ:{'Expression':{'SourceRef':{'Entity':tab}},'Property':col}}
            transforms.append({'displayName':col,'queryName':ref,'roles':{role:True},'type':{'category':None,'underlyingType':259 if is_measure else 1},'expr':source_expr,**({'format':fmt} if fmt else {})})
            roles.append({'Name':role,'Projection':i,'isActive':active})
        query={'Version':2,'From':[{'Name':a,'Entity':t,'Type':0} for t,a in aliases.items()],'Select':selects}
        categories=[i for i,f in enumerate(fields) if f[2]=='Category']
        if categories:
            sort_index=categories[0] if kind in ('lineChart','clusteredColumnChart') else next((i for i,f in enumerate(fields) if f[3]),categories[0])
            expr={k:v for k,v in selects[sort_index].items() if k not in ('Name','NativeReferenceName')}
            query['OrderBy']=[{'Direction':1 if kind in ('lineChart','clusteredColumnChart') else 2,'Expression':expr}]
        sv['projections']=projections;sv['prototypeQuery']=copy.deepcopy(query)
        binding={'Primary':{'Groupings':[{'Projections':list(range(len(fields)))}]},'Version':1}
        if kind not in ('cardVisual','card'):
            binding['DataReduction']={'DataVolume':4,'Primary':{'Window':{'Count':1000}}}
        if kind=='slicer':binding['IncludeEmptyGroups']=True
        v['query']=json.dumps({'Commands':[{'SemanticQueryDataShapeCommand':{'Query':query,'Binding':binding,'ExecutionMetricsKind':1}}]})
        v['dataTransforms']=json.dumps({'objects':sv['objects'],'projectionOrdering':order,'queryMetadata':{'Select':meta},'visualElements':[{'DataRoles':roles}],'selects':transforms})
    v.update({k:pos[k] for k in ['x','y','z','width','height','tabOrder']});v['config']=json.dumps(cfg);v['filters']='[]'
    return v
def textbox(text,x,y,w,h,size=12,white=False):
    v=visual('textbox',[],x,y,w,h)
    cfg=json.loads(v['config']);sv=cfg['singleVisual']
    sv['vcObjects']={'background':props(show=lit(False)), 'border':props(show=lit(False))}
    sv['objects']={'general':[{'properties':{'paragraphs':[{'textRuns':[{'value':line,'textStyle':{'fontSize':str(size)+'pt','fontFamily':'Segoe UI','color':'#FFFFFF' if white else '#272264'}}]} for line in text.split('\n')]}}]}
    v['config']=json.dumps(cfg);return v
def slicer(tab,col,y,selected=None):
    v=visual('slicer',[c(tab,col,'Values')],6,y,138,78,col,template[14]);cfg=json.loads(v['config']);sv=cfg['singleVisual']
    sv['objects']={'data':props(mode=lit('Dropdown')),'selection':props(singleSelect=lit(col in ('Year','ticker')))}
    if selected is not None:
        value=str(selected)+'L' if isinstance(selected,int) else "'"+selected+"'"
        sv['objects']['general']=[{'properties':{'filter':{'filter':{'Version':2,'From':[{'Name':'s','Entity':tab,'Type':0}],
            'Where':[{'Condition':{'In':{'Expressions':[{'Column':{'Expression':{'SourceRef':{'Source':'s'}},'Property':col}}], 'Values':[[{'Literal':{'Value':value}}]]}}}]}}}}]
    sv['vcObjects']['background']=props(show=lit(True),color=color('#272264'))
    sv['vcObjects']['title']=props(show=lit(False))
    sv['objects']['header']=props(fontColor=color('#FFFFFF'))
    sv['objects']['items']=props(fontColor=color('#FFFFFF'),background=color('#272264'))
    v['config']=json.dumps(cfg);return v
pages=[]
def page(title,company=False):
    p={'name':uid(),'displayName':title,'ordinal':len(pages),'width':1280,'height':720,'displayOption':1,'filters':'[]','config':'{}','visualContainers':[]}
    p['visualContainers'].append(copy.deepcopy(template[1]))
    nav=visual('pageNavigator',[],6,57,138,210,base=template[0]);cfg=json.loads(nav['config']);cfg['singleVisual']['vcObjects'].pop('title',None);nav['config']=json.dumps(cfg);p['visualContainers'].append(nav)
    p['visualContainers'] += [textbox('FINANCIAL HEALTH',12,10,130,44,10,True),textbox(title.upper(),165,8,1098,35,17,True),
        slicer('Year','Year',280,2025),slicer('Company','sector',368),slicer('Company','ticker',456,'FPT' if company else None),
        textbox('Annual · 2016–2025\nVND bn / tn\nNull ≠ zero',12,560,125,125,9,True)]
    pages.append(p);return p['visualContainers']
def cards(v,names):
    for i,name in enumerate(names):
        item=visual('cardVisual',[m(name,'Data')],165+i*184,48,176,116,base=template[2])
        cfg=json.loads(item['config']);o=cfg['singleVisual']['objects']
        o['value']=[{'selector':{'id':'default'},'properties':{'fontSize':lit(22),'labelDisplayUnits':lit(1),'textWrap':lit(False)}}]
        o['label']=[{'selector':{'id':'default'},'properties':{'fontSize':lit(10),'textWrap':lit(True),'show':lit(True)}}]
        o['padding']=[{'selector':{'id':'default'},'properties':{'paddingUniform':lit(5)}}]
        o['layout']=[{'selector':{'id':'default'},'properties':{'paddingUniform':lit(4)}}]
        item['config']=json.dumps(cfg);v.append(item)
def chart(v,kind,title,fields,x,y,w,h):
    if y==154:y,h=174,h-20
    b=template[8] if kind=='lineChart' else template[11] if kind=='clusteredBarChart' else None
    item=visual(kind,fields,x,y,w,h,title,b)
    if kind=='clusteredBarChart' and any(f[1]=='Median CFO Profit' for f in fields):
        cfg=json.loads(item['config'])
        cfg['singleVisual']['objects']['valueAxis']=props(start={'expr':{'Measure':{'Expression':{'SourceRef':{'Entity':'Financial_Measures'}},'Property':'Cash Conversion Axis Min'}}})
        item['config']=json.dumps(cfg)
    v.append(item)
def table_visual(v,title,fields,x=705,y=383,w=558,h=242):
    chart(v,'tableEx',title,[tuple([a,b,'Values',d]) for a,b,_,d in fields],x,y,w,h)
def note(v,name='Overview Insight'):
    item=visual('cardVisual',[m(name,'Data')],165,635,1098,72,base=template[2])
    cfg=json.loads(item['config']);o=cfg['singleVisual']['objects']
    o['value']=[{'selector':{'id':'default'},'properties':{'fontSize':lit(11),'textWrap':lit(True)}}]
    o['label']=[{'selector':{'id':'default'},'properties':{'show':lit(False)}}]
    o['layout']=[{'selector':{'id':'default'},'properties':{'paddingUniform':lit(3)}}]
    o['padding']=[{'selector':{'id':'default'},'properties':{'paddingUniform':lit(3)}}]
    item['config']=json.dumps(cfg);v.append(item)

v=page('Executive Overview');cards(v,['Companies','Assets Tn','Profit Bn','Median ROA','Median Liabilities Assets','Coverage'])
chart(v,'lineChart','Profitability trend · annual peer medians',[c('TrendYear','Year'),m('Trend ROA'),m('Trend ROE')],165,154,530,218)
chart(v,'clusteredBarChart','Median ROA by sector · compare like-for-like',[c('Company','sector'),m('Median ROA')],705,154,558,218)
chart(v,'clusteredBarChart','Operating cash flow and profit by sector · VND bn',[c('Company','sector'),m('CFO Bn'),m('Profit Bn')],165,383,530,242)
table_visual(v,'Company comparison · selected fiscal year',[c('Company','ticker'),m('Profit Bn'),m('CFO Bn'),m('ROA'),m('Liabilities Assets')]);note(v)

v=page('Sector Comparison');cards(v,['Companies','Median ROA','Median ROE','Median Liabilities Assets','Median Current','Median CFO Profit'])
chart(v,'clusteredBarChart','Return on assets and equity · sector medians',[c('Company','sector'),m('Median ROA'),m('Median ROE')],165,154,530,218)
chart(v,'clusteredBarChart','Liabilities / assets · banks have a different structure',[c('Company','sector'),m('Median Liabilities Assets')],705,154,558,218)
chart(v,'clusteredBarChart','Liquidity · non-bank issuers only',[c('Company','sector'),m('Median Current'),m('Median Quick')],165,383,530,242)
table_visual(v,'Peer table · select a sector before ranking',[c('Company','ticker'),m('ROA'),m('ROE'),m('Liabilities Assets'),m('CFO Profit')]);note(v)

v=page('Company Detail',True);cards(v,['Assets Tn','Equity Bn','Profit Bn','CFO Bn','ROA','ROE'])
chart(v,'lineChart','Revenue, net profit and cash flow · VND bn',[c('TrendYear','Year'),m('Trend Revenue'),m('Trend Profit'),m('Trend CFO')],165,154,530,218)
chart(v,'lineChart','Return on average assets / equity · annual',[c('TrendYear','Year'),m('Trend ROA'),m('Trend ROE')],705,154,558,218)
chart(v,'clusteredColumnChart','Liquidity measures · banks intentionally blank',[c('Company','ticker'),m('Current Ratio'),m('Quick Ratio'),m('Cash Ratio')],165,383,530,242)
table_visual(v,'Financial position and movement',[c('Company','ticker'),m('Liabilities Assets'),m('CFO Profit'),m('Revenue Growth'),m('Profit Growth')]);note(v,'Company Insight')

v=page('Cash Flow',True);cards(v,['Profit Bn','CFO Bn','CFO Profit','Median Quick','Negative CFO','Loss Companies'])
chart(v,'clusteredColumnChart','Profit versus operating cash flow · VND bn',[c('TrendYear','Year'),m('Trend Profit'),m('Trend CFO')],165,154,530,218)
chart(v,'lineChart','Revenue and net profit · VND bn',[c('TrendYear','Year'),m('Trend Revenue'),m('Trend Profit')],705,154,558,218)
chart(v,'clusteredBarChart','Cash conversion by sector · positive profit only',[c('Company','sector'),m('Median CFO Profit')],165,383,530,242)
table_visual(v,'Cash conversion and liquidity',[c('Company','ticker'),m('Profit Bn'),m('CFO Bn'),m('CFO Profit'),m('Quick Ratio')]);note(v,'Company Insight')

v=page('Data Quality');cards(v,['Companies','Coverage','Checks Passed','Checks Missing','Checks Failed','Current Rules Rows'])
chart(v,'clusteredBarChart','Feature coverage by sector · applicable ratios',[c('Company','sector'),m('Coverage')],165,154,530,218)
chart(v,'clusteredColumnChart','Accounting outcomes · latest rule per company-period',[c('Company','sector'),m('Checks Passed'),m('Checks Missing'),m('Checks Failed')],705,154,558,218)
table_visual(v,'Accounting audit trail · null is not a pass',[c('Validations','ticker'),c('Validations','validation_rule'),c('Validations','validation_status'),c('Validations','difference_value'),c('Validations','tolerance_value')],165,383,1098,242)
note(v,'Quality Note')

v=page('Facts and Lineage',True);cards(v,['Fact Rows','Companies','Corpus Documents','Coverage','Blocked Rows','Latest Check Count'])
table_visual(v,'Financial fact explorer · source cells, not additive totals',[c('Facts','ticker'),c('Facts','fiscal_year'),c('Facts','statement_type'),c('Facts','account_label'),c('Facts','normalized_value'),c('Facts','unit')],165,154,1098,218)
table_visual(v,'Provenance · scroll horizontally for source URI',[c('Facts','ticker'),c('Facts','fact_id'),c('Facts','canonical_metric'),c('Facts','source_uri'),c('Facts','page_number'),c('Facts','row_index')],165,383,1098,242)
note(v,'Quality Note')
layout['sections']=pages
config=json.loads(layout['config']);config['activeSectionIndex']=0
config.pop('linguisticSchemaSyncVersion',None);layout['config']=json.dumps(config)
layout.pop('pods',None);layout.pop('id',None)
dump(REPORT/'report.json',layout)

latest=[r for r in health if r['year']=='2025']
medians={col:float(statistics.median(number(r,col) for r in latest if number(r,col) is not None)) for col in ['roa_average_assets','roe_average_equity','liabilities_to_assets']}
dump(OUT/'dashboard_checks.json',{'template':'D:/DataViz.pbix','template_sha256':hashlib.sha256(Path('D:/DataViz.pbix').read_bytes()).hexdigest(),
    'gold_manifest':json.loads((DATA/'gold_csv_manifest.json').read_text(encoding='utf-8')),
    'health_rows':len(health),'unique_business_grain':len(set(grain)),'latest_year':2025,'latest_companies':len(latest),
    'arithmetic_findings':checks,'latest_medians':medians,'pages':[p['displayName'] for p in pages],
    'validation_rule_aliases':{'assets_equals_sources':'assets_equals_total_funding','current_plus_noncurrent_assets':'assets_equals_current_plus_noncurrent'},
    'boundary':'Legacy rows remain identifiable. No synthetic financial values. Corpus publication dates do not filter financial periods.'})
print(json.dumps({'project':str(OUT/'FinancialHealth.pbip'),'pages':len(pages),'tables':len(tables),'measures':len(measures),'arithmetic_findings':len(checks)}))
