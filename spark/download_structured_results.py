"""Fetch committed analysis snapshots for the local EDA and Power BI exports."""
import os
from pathlib import Path
import boto3

root=Path('/workspace/eda/data'); root.mkdir(parents=True,exist_ok=True)
s3=boto3.client('s3',endpoint_url=os.environ['MINIO_ENDPOINT'],aws_access_key_id=os.environ['MINIO_ACCESS_KEY'],aws_secret_access_key=os.environ['MINIO_SECRET_KEY'])
for name in ['structured_summary.json','financial_health_features.json','financial_validations.json']:
    s3.download_file('big-data-capstone-lakehouse','warehouse/eda/'+name,str(root/name))
    print('Downloaded '+name)
s3.download_file('big-data-capstone-lakehouse','warehouse/eda/gold_facts.csv.gz',str(root/'gold_facts.csv.gz'))
print('Downloaded Gold fact export')
