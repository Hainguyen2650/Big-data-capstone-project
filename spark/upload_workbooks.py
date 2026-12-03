"""Archive source workbooks and normalized cells in the shared warehouse."""
import json, os
from pathlib import Path
import boto3

root=Path('/workspace')
s3=boto3.client('s3',endpoint_url=os.environ['MINIO_ENDPOINT'],aws_access_key_id=os.environ['MINIO_ACCESS_KEY'],aws_secret_access_key=os.environ['MINIO_SECRET_KEY'])
bucket='big-data-capstone-lakehouse'
summary=json.loads((root/'data/structured/summary.json').read_text(encoding='utf-8'))
for item in summary['manifest']:
    p=root/item['path']
    s3.upload_file(str(p),bucket,'warehouse/sources/xlsx/'+item['sha256']+'/'+p.name)
for name in ['facts.jsonl','summary.json','companies.json','mapping.csv']:
    s3.upload_file(str(root/'data/structured'/name),bucket,'warehouse/structured-input/v1/'+name)
print(json.dumps({'uploaded_workbooks':len(summary['manifest']),'source_cells':summary['total_facts']}))
