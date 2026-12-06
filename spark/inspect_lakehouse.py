"""Inspect current catalog rows, provenance and corpus coverage without OCR."""
from __future__ import annotations
import argparse
import base64
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time

TABLES=['bronze.pdf_pages','silver.pdf_pages','silver.text_blocks','silver.table_rows',
        'silver.financial_statement_facts','gold.financial_metrics','gold.financial_health_features',
        'gold.financial_validations','gold.document_quality','gold.extraction_profile_by_period']

def inspect_catalog():
    sys.path.insert(0,'/opt/spark/work-dir')
    from bronze_extract import _iceberg_spark
    from pyspark.sql import functions as F
    import boto3
    spark=_iceberg_spark();spark.sparkContext.setLogLevel('WARN')
    result={'measured_at_utc':datetime.now(timezone.utc).isoformat(),'tables':{},
        'package_plan':{'parts':4,'documents_per_part':615,'expected_document_json_results':2460,
            'basis':'User-declared split; checked against raw PDF object count'}}
    try:
        for short in TABLES:
            table='nessie.'+short
            if not spark.catalog.tableExists(table):continue
            df=spark.table(table)
            snapshots=spark.sql(f'SELECT snapshot_id,committed_at FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1').take(1)
            entry={'rows':df.count(),'columns':df.columns,'snapshot':snapshots[0].asDict() if snapshots else None}
            if 'source_uri' in df.columns:
                uris=df.select(F.explode(F.split('source_uri',';')).alias('uri'))
                entry['source_documents']=uris.where(F.length('uri')>0).distinct().count()
            if 'ticker' in df.columns:entry['known_tickers']=df.select('ticker').where('ticker IS NOT NULL').distinct().count()
            if 'data_origin' in df.columns:entry['data_origins']=[r.asDict() for r in df.groupBy('data_origin').count().collect()]
            if 'reliability_status' in df.columns:entry['reliability']=[r.asDict() for r in df.groupBy('reliability_status').count().collect()]
            if short=='bronze.pdf_pages':
                entry['documents_by_run']=[r.asDict() for r in df.groupBy('processing_run_id').agg(
                    F.count('*').alias('page_rows'),F.countDistinct('source_uri').alias('documents')).collect()]
            result['tables'][short]=entry
        bronze=spark.table('nessie.bronze.pdf_pages')
        sample=bronze.where(F.size('tables')>0).orderBy('source_uri','page_number').first()
        if sample:
            page_id=sample.page_extract_id
            result['bronze_page_example']={k:sample[k] for k in ['page_extract_id','source_uri','ticker','page_number','extraction_method']}
            result['bronze_page_example']['raw_text_excerpt']=(sample.raw_text or '')[:450]
            result['bronze_page_example']['nested_tables']=len(sample.tables or [])
            result['page_children']={}
            for short in ['silver.pdf_pages','silver.text_blocks','silver.table_rows']:
                child=spark.table('nessie.'+short).where(F.col('page_extract_id')==page_id)
                result['page_children'][short]={'rows':child.count(),'examples':[r.asDict(recursive=True) for r in child.limit(2).collect()]}
        features=spark.table('nessie.gold.financial_health_features')
        cohort=features.where((F.col('fiscal_year')==2025)&F.col('ticker').isin('FPT','HPG','VNM','ACB'))
        result['gold_examples']=[r.asDict(recursive=True) for r in cohort.orderBy('ticker').collect()]
        example=cohort.where(F.col('ticker')=='FPT').first()
        if example and 'input_fact_ids' in features.columns and example.input_fact_ids:
            ids=example.input_fact_ids
            selected=(spark.table('nessie.silver.financial_statement_facts').where(F.col('fact_id').isin(ids)
                & (F.col('fiscal_year')==2025)).orderBy('statement_type','canonical_metric'))
            result['feature_input_examples']=[r.asDict(recursive=True) for r in selected.limit(24).collect()]
            result['gold_fact_matches_for_feature_inputs']=spark.table('nessie.gold.financial_metrics').where(F.col('fact_id').isin(ids)).count()
        endpoint=os.environ['MINIO_ENDPOINT'];endpoint=endpoint if '://' in endpoint else 'http://'+endpoint
        s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id=os.environ['MINIO_ACCESS_KEY'],aws_secret_access_key=os.environ['MINIO_SECRET_KEY'])
        raw_count=raw_bytes=0;jsons=metadata=0
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket='big-data-capstone-disclosures'):
            for obj in page.get('Contents',[]):
                if obj['Key'].lower().endswith('.pdf'):raw_count+=1;raw_bytes+=obj['Size']
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=os.environ['LAKEHOUSE_BUCKET'],Prefix='warehouse/bronze/'):
            for obj in page.get('Contents',[]):
                if obj['Key'].endswith('.json'):
                    if '/metadata/' in obj['Key']:metadata+=1
                    else:jsons+=1
        result['storage']={'raw_pdf_objects':raw_count,'raw_pdf_bytes':raw_bytes,
            'bronze_document_json_objects':jsons,'bronze_iceberg_metadata_json_objects':metadata,
            'note':'Iceberg data lives in Parquet. Metadata JSON and object-file counts are not document counts.'}
        key='warehouse/eda/runtime_inventory.json'
        s3.put_object(Bucket=os.environ['LAKEHOUSE_BUCKET'],Key=key,
            Body=json.dumps(result,ensure_ascii=False,default=str).encode(),ContentType='application/json')
        print('LAKEHOUSE_INSPECT '+json.dumps(result,ensure_ascii=False,default=str),flush=True)
    finally:spark.stop()

def submit(output):
    name='lakehouse-inspect-'+datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
    code=base64.b64encode(Path(__file__).read_bytes()).decode()
    launcher="import base64,os;open('/tmp/inspect_lakehouse.py','wb').write(base64.b64decode('"+code+"'));os.execv('/opt/spark/bin/spark-submit',['spark-submit','--master','local[1]','--driver-memory','1g','--driver-class-path','/opt/spark/extra-jars/*','--conf','spark.sql.shuffle.partitions=4','--conf','spark.ui.enabled=false','/tmp/inspect_lakehouse.py'])"
    env=[{'name':k,'value':v} for k,v in {'LAKEHOUSE_BUCKET':'big-data-capstone-lakehouse','HOME':'/tmp/spark-home',
        'SPARK_LOCAL_MODE':'true','SPARK_APP_NAME':'lakehouse-readonly-inventory','AWS_REGION':'us-east-1'}.items()]
    for name_env,key in [('MINIO_ENDPOINT','MINIO_ENDPOINT'),('MINIO_ACCESS_KEY','MINIO_ACCESS_KEY'),
        ('MINIO_SECRET_KEY','MINIO_SECRET_KEY'),('NESSIE_URI','NESSIE_URI'),
        ('AWS_ACCESS_KEY_ID','MINIO_ACCESS_KEY'),('AWS_SECRET_ACCESS_KEY','MINIO_SECRET_KEY')]:
        env.append({'name':name_env,'valueFrom':{'secretKeyRef':{'name':'bronze-runtime','key':key}}})
    pod={'apiVersion':'v1','kind':'Pod','metadata':{'name':name,'namespace':'big-data-capstone','labels':{'app':'lakehouse-inspection'}},
        'spec':{'restartPolicy':'Never','serviceAccountName':'spark-pi','containers':[{'name':'inspection','image':'big-data-capstone/spark-bronze:0.4.1',
            'imagePullPolicy':'Never','command':['python3','-c',launcher],'env':env,
            'resources':{'requests':{'cpu':'500m','memory':'1Gi'},'limits':{'cpu':'2','memory':'3Gi'}}}]}}
    kube=['kubectl','--context','k3d-big-data-capstone','-n','big-data-capstone']
    subprocess.run(kube+['apply','-f','-'],input=json.dumps(pod).encode(),check=True)
    deadline=time.monotonic()+600
    while time.monotonic()<deadline:
        data=json.loads(subprocess.check_output(kube+['get','pod',name,'-o','json']))
        phase=data['status']['phase']
        if phase in ('Succeeded','Failed'):break
        time.sleep(5)
    logs=subprocess.check_output(kube+['logs',name]).decode('utf-8',errors='replace')
    marker=next((line for line in logs.splitlines() if line.startswith('LAKEHOUSE_INSPECT ')),None)
    if phase!='Succeeded' or not marker:
        print(logs[-8000:]);raise RuntimeError('Inspection failed: '+name)
    result=json.loads(marker[len('LAKEHOUSE_INSPECT '):])
    target=Path(output);target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps({'pod':name,'inventory_file':str(target),'table_rows':{k:v['rows'] for k,v in result['tables'].items()},
        'bronze_documents':result['tables']['bronze.pdf_pages']['source_documents'],'storage':result['storage']},indent=2),flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--submit',action='store_true');p.add_argument('--output',default='docs/data_inventory.json');a=p.parse_args()
    if a.submit:submit(a.output)
    else:inspect_catalog()
