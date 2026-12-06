import csv, hashlib, json, os
from pathlib import Path
import boto3
from botocore.exceptions import ClientError

root=Path('/workspace/eda/data'); root.mkdir(parents=True,exist_ok=True)
s3=boto3.client('s3',endpoint_url=os.environ['MINIO_ENDPOINT'],aws_access_key_id=os.environ['MINIO_ACCESS_KEY'],aws_secret_access_key=os.environ['MINIO_SECRET_KEY'])
bucket='big-data-capstone-lakehouse'
try:
    manifest=json.loads(s3.get_object(Bucket=bucket,Key='warehouse/eda/gold_csv_manifest.json')['Body'].read())
except ClientError as error:
    if error.response['Error']['Code'] not in ('NoSuchKey','404'): raise
    manifest=None
if manifest:
    for filename, info in manifest['files'].items():
        temporary=root/(filename+'.download')
        s3.download_file(bucket,'warehouse/eda/'+filename,str(temporary))
        checksum=hashlib.sha256()
        with temporary.open('rb') as stream:
            for chunk in iter(lambda:stream.read(1024*1024),b''): checksum.update(chunk)
        if checksum.hexdigest()!=info['sha256']: raise ValueError('Checksum mismatch: '+filename)
        temporary.replace(root/filename)
        print('Downloaded '+filename+' ('+str(info['rows'])+' rows)')
    (root/'gold_csv_manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
    raise SystemExit(0)

# Compatibility with exports created before the snapshot-pinned CSV exporter.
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
