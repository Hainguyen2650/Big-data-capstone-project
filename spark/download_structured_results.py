"""Download Gold data for EDA and Power BI without duplicate local JSON exports."""
import csv, json, os
from pathlib import Path
import boto3

root=Path('/workspace/eda/data'); root.mkdir(parents=True,exist_ok=True)
s3=boto3.client('s3',endpoint_url=os.environ['MINIO_ENDPOINT'],aws_access_key_id=os.environ['MINIO_ACCESS_KEY'],aws_secret_access_key=os.environ['MINIO_SECRET_KEY'])
bucket='big-data-capstone-lakehouse'
for object_name, filename in [('financial_health_features.json','gold_health_features.csv'),('financial_validations.json','gold_validations.csv')]:
    rows=json.loads(s3.get_object(Bucket=bucket,Key='warehouse/eda/'+object_name)['Body'].read())
    if not rows: raise ValueError('Empty Gold export: '+object_name)
    if object_name=='financial_health_features.json':
        for row in rows: row['year']=int(row['reporting_period_end'][:4])
    with (root/filename).open('w',encoding='utf-8-sig',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0])); writer.writeheader(); writer.writerows(rows)
    if object_name=='financial_health_features.json':
        companies={r['ticker']:{k:r.get(k) for k in ['ticker','company_name','sector']} for r in rows}
        with (root/'dim_company.csv').open('w',encoding='utf-8-sig',newline='') as stream:
            writer=csv.DictWriter(stream,fieldnames=['ticker','company_name','sector']); writer.writeheader(); writer.writerows(companies.values())
    print('Downloaded '+filename)
for name in ['structured_summary.json','gold_facts.csv.gz']:
    s3.download_file(bucket,'warehouse/eda/'+name,str(root/name))
    print('Downloaded '+name)
