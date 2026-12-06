"""Export pinned Gold snapshots to CSV and download them into eda/data."""
from __future__ import annotations

import argparse
import base64
import csv
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

EXPORTS = {
    'financial_metrics': 'gold_facts.csv',
    'financial_health_features': 'gold_health_features.csv',
    'financial_validations': 'gold_validations.csv',
    'document_quality': 'gold_document_quality.csv',
    'extraction_profile_by_period': 'gold_extraction_profile_by_period.csv',
}
MARKER = 'GOLD_CSV_EXPORT '


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def export_snapshots():
    sys.path.insert(0, '/opt/spark/work-dir')
    from bronze_extract import _iceberg_spark, _s3_client
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, MapType, StructType
    spark = _iceberg_spark()
    spark.sparkContext.setLogLevel('WARN')
    s3 = _s3_client()
    bucket = os.environ['LAKEHOUSE_BUCKET']
    manifest = {'exported_at_utc': datetime.now(timezone.utc).isoformat(),
                'format': 'UTF-8 BOM CSV; null = empty field; nested values = JSON; exact Decimal text',
                'consistency': 'Each table is pinned to its main snapshot captured before export; tables are not a cross-table transaction.',
                'tables': {}, 'files': {}}
    try:
        snapshots = {table: spark.sql(f"SELECT snapshot_id FROM nessie.gold.{table}.refs WHERE name='main'").first()[0]
                     for table in EXPORTS}
        with tempfile.TemporaryDirectory(prefix='gold-csv-') as temp:
            folder = Path(temp)
            companies = {}
            for table, filename in EXPORTS.items():
                sid = snapshots[table]
                frame = spark.read.option('snapshot-id', str(sid)).table('nessie.gold.' + table)
                columns = frame.columns
                # Keep the year convenience column used by the existing EDA exports.
                add_year = table == 'financial_health_features' and 'year' not in columns
                target = folder / filename
                count = frame.count()
                csv_frame = frame.select(*[
                    (F.to_json(F.col(field.name)) if isinstance(field.dataType, (ArrayType, MapType, StructType))
                     else F.col(field.name).cast('string')).alias(field.name)
                    for field in frame.schema.fields])
                if add_year:
                    csv_frame = csv_frame.withColumn('year', F.year(F.col('reporting_period_end')).cast('string'))
                parts = folder / (table + '-parts')
                # Native CSV writing streams rows; toLocalIterator can buffer an entire
                # large partition during JVM-to-Python serialization.
                (csv_frame.coalesce(1).write.mode('error').option('header', False)
                 .option('quote', '"').option('escape', '"').option('nullValue', '')
                 .csv('file://' + str(parts)))
                with target.open('w', encoding='utf-8-sig', newline='') as stream:
                    writer = csv.writer(stream)
                    writer.writerow(columns + (['year'] if add_year else []))
                with target.open('ab') as dst:
                    for part in sorted(parts.glob('part-*.csv')):
                        with part.open('rb') as src:
                            shutil.copyfileobj(src, dst)
                shutil.rmtree(parts)
                if table == 'financial_health_features':
                    for row in frame.select('ticker', 'company_name', 'sector').distinct().collect():
                        if row.ticker:
                            companies[row.ticker] = list(row)
                manifest['tables']['gold.' + table] = {'rows': count, 'snapshot_id': sid, 'csv': filename,
                    'schema': frame.schema.jsonValue(), 'derived_columns': ['year'] if add_year else []}
                manifest['files'][filename] = {'rows': count, 'bytes': target.stat().st_size, 'sha256': digest(target)}
                print(MARKER + json.dumps({'event': 'table_exported', 'table': table, 'rows': count, 'bytes': target.stat().st_size}), flush=True)
            dim = folder / 'dim_company.csv'
            with dim.open('w', encoding='utf-8-sig', newline='') as stream:
                writer = csv.writer(stream)
                writer.writerow(['ticker', 'company_name', 'sector'])
                writer.writerows(companies[t] for t in sorted(companies))
            manifest['files'][dim.name] = {'rows': len(companies), 'bytes': dim.stat().st_size, 'sha256': digest(dim)}
            compressed = folder / 'gold_facts.csv.gz'
            with (folder / 'gold_facts.csv').open('rb') as src, gzip.open(compressed, 'wb', compresslevel=6) as dst:
                shutil.copyfileobj(src, dst)
            manifest['files'][compressed.name] = {'rows': manifest['files']['gold_facts.csv']['rows'],
                'bytes': compressed.stat().st_size, 'sha256': digest(compressed)}
            for filename in manifest['files']:
                s3.upload_file(str(folder / filename), bucket, 'warehouse/eda/' + filename)
            s3.put_object(Bucket=bucket, Key='warehouse/eda/gold_csv_manifest.json',
                          Body=json.dumps(manifest, ensure_ascii=False, indent=2).encode('utf-8'), ContentType='application/json')
            print(MARKER + json.dumps({'event': 'completed', 'manifest': manifest}), flush=True)
    finally:
        spark.stop()


def submit(output):
    root = Path(__file__).resolve().parents[1]
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    name = 'gold-csv-export-' + datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
    encoded = base64.b64encode(Path(__file__).read_bytes()).decode()
    launcher = "import base64,os;open('/tmp/export_gold.py','wb').write(base64.b64decode('" + encoded + "'));os.execv('/opt/spark/bin/spark-submit',['spark-submit','--master','local[1]','--driver-memory','1g','--driver-class-path','/opt/spark/extra-jars/*','--conf','spark.sql.shuffle.partitions=4','--conf','spark.ui.enabled=false','/tmp/export_gold.py'])"
    env = [{'name': k, 'value': v} for k, v in {'LAKEHOUSE_BUCKET': 'big-data-capstone-lakehouse',
        'HOME': '/tmp/spark-home', 'SPARK_LOCAL_MODE': 'true', 'SPARK_APP_NAME': 'gold-csv-export', 'AWS_REGION': 'us-east-1'}.items()]
    for key in ['MINIO_ENDPOINT', 'MINIO_ACCESS_KEY', 'MINIO_SECRET_KEY', 'NESSIE_URI']:
        env.append({'name': key, 'valueFrom': {'secretKeyRef': {'name': 'bronze-runtime', 'key': key}}})
    for name_env, key in [('AWS_ACCESS_KEY_ID', 'MINIO_ACCESS_KEY'), ('AWS_SECRET_ACCESS_KEY', 'MINIO_SECRET_KEY')]:
        env.append({'name': name_env, 'valueFrom': {'secretKeyRef': {'name': 'bronze-runtime', 'key': key}}})
    pod = {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name, 'namespace': 'big-data-capstone', 'labels': {'app': 'gold-csv-export'}},
           'spec': {'restartPolicy': 'Never', 'serviceAccountName': 'spark-pi', 'containers': [{'name': 'export',
               'image': 'big-data-capstone/spark-bronze:0.4.1', 'imagePullPolicy': 'Never', 'command': ['python3', '-c', launcher], 'env': env,
               'resources': {'requests': {'cpu': '500m', 'memory': '1Gi'}, 'limits': {'cpu': '2', 'memory': '3Gi'}}}]}}
    kube = ['kubectl', '--context', 'k3d-big-data-capstone', '-n', 'big-data-capstone']
    subprocess.run(kube + ['apply', '-f', '-'], input=json.dumps(pod).encode(), check=True, cwd=root)
    deadline = time.monotonic() + 1200
    seen = set()
    while time.monotonic() < deadline:
        status = json.loads(subprocess.check_output(kube + ['get', 'pod', name, '-o', 'json']))
        phase = status['status']['phase']
        if phase != 'Pending':
            logs = subprocess.run(kube + ['logs', name], capture_output=True, text=True, encoding='utf-8', errors='replace').stdout
            for line in logs.splitlines():
                if line.startswith(MARKER) and line not in seen:
                    event = json.loads(line[len(MARKER):])
                    if event['event'] != 'completed':
                        print(json.dumps(event), flush=True)
                    seen.add(line)
        if phase in ('Succeeded', 'Failed'):
            break
        time.sleep(5)
    completed = [json.loads(line[len(MARKER):]) for line in seen if json.loads(line[len(MARKER):])['event'] == 'completed']
    if phase != 'Succeeded' or not completed:
        print(subprocess.check_output(kube + ['logs', name]).decode('utf-8', errors='replace')[-6000:])
        raise RuntimeError('Gold export failed or timed out: ' + name)
    # Download using the existing image and local env file; credentials stay inside Docker.
    downloader = """import boto3,hashlib,json,os
from pathlib import Path
p=Path('/exports')
s=boto3.client('s3',endpoint_url=os.environ['MINIO_ENDPOINT'],aws_access_key_id=os.environ['MINIO_ACCESS_KEY'],aws_secret_access_key=os.environ['MINIO_SECRET_KEY'])
b='big-data-capstone-lakehouse';k='warehouse/eda/'
m=json.loads(s.get_object(Bucket=b,Key=k+'gold_csv_manifest.json')['Body'].read())
for n,v in m['files'].items():
    tmp=p/(n+'.download');s.download_file(b,k+n,str(tmp))
    h=hashlib.sha256()
    with tmp.open('rb') as f:
        for chunk in iter(lambda:f.read(1048576),b''):h.update(chunk)
    assert h.hexdigest()==v['sha256'],n
    tmp.replace(p/n)
    print(json.dumps({'downloaded':n,'rows':v['rows'],'bytes':v['bytes']}),flush=True)
(p/'gold_csv_manifest.json').write_text(json.dumps(m,ensure_ascii=False,indent=2),encoding='utf-8')
"""
    subprocess.run(['docker', 'run', '--rm', '--env-file', str(root / 'airflow/.env'),
                    '-v', str(output) + ':/exports', '--entrypoint', 'python3',
                    'big-data-capstone/spark-bronze:0.4.1', '-c', downloader], cwd=root, check=True)
    csv.field_size_limit(16 * 1024 * 1024)
    manifest = json.loads((output / 'gold_csv_manifest.json').read_text(encoding='utf-8'))
    for filename, info in manifest['files'].items():
        if filename.endswith('.csv'):
            with (output / filename).open(encoding='utf-8-sig', newline='') as stream:
                reader = csv.reader(stream)
                header = next(reader)
                count = 0
                for row in reader:
                    if len(row) != len(header):
                        raise ValueError('CSV column count mismatch: ' + filename)
                    count += 1
            if count != info['rows']:
                raise ValueError('CSV row count mismatch: ' + filename)
    print(json.dumps({'output': str(output), 'tables': {k: v['rows'] for k, v in manifest['tables'].items()}, 'csv_validation': 'passed'}, ensure_ascii=False), flush=True)
    subprocess.run(kube + ['delete', 'pod', name, '--wait=false'], check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--submit', action='store_true')
    parser.add_argument('--output', default='eda/data')
    args = parser.parse_args()
    if args.submit:
        submit(args.output)
    else:
        export_snapshots()
