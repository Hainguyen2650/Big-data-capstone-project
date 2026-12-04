"""Run sequential, bounded Airflow A/B trials; retain raw events and sampled pod memory.

Uses only Python stdlib plus Docker/kubectl CLIs on the host. No OCR or synthetic rows.
"""
import argparse
from datetime import datetime, timezone
import json
import os
import platform
from pathlib import Path
import statistics
import subprocess
import time

KUBE=['kubectl','--context','k3d-big-data-capstone','-n','big-data-capstone']
AIRFLOW=['docker','compose','exec','-T','airflow','airflow']

def call(args, check=True):
    p=subprocess.run(args,capture_output=True,text=True,encoding='utf-8',errors='replace',timeout=45)
    if check and p.returncode:
        raise RuntimeError(f'{args[:3]} failed: {p.stderr[-1500:]} {p.stdout[-500:]}')
    return p.stdout.strip()

def json_output(args):
    # Airflow can emit warnings before its JSON result.
    out=call(args)
    for i,c in enumerate(out):
        if c in '[{':
            try:return json.loads(out[i:])
            except json.JSONDecodeError:pass
    raise ValueError('No JSON response: '+out[-500:])

def memory_mib(value):
    for unit,factor in [('Ki',1/1024),('Mi',1),('Gi',1024)]:
        if value.endswith(unit):return float(value[:-2])*factor
    return float(value)/(1024**2)

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--repeats',type=int,default=3)
    p.add_argument('--output',default='docs/benchmarks/transform_benchmark.json')
    args=p.parse_args()
    if not 1<=args.repeats<=5:raise ValueError('repeats must be 1–5')
    result={'measured_at_utc':datetime.now(timezone.utc).isoformat(),
        'environment':{'host':platform.platform(),'logical_cpus_visible_to_host':os.cpu_count(),
            'kubernetes_context':'k3d-big-data-capstone','spark_version':'3.5.7'},
        'workload':{'tickers':['FPT','HPG','VNM','ACB'],'year':2025,'ocr':False},
        'method':'Sequential alternating modes, first pair startup/warmup included; no cache flush; no dataset replication.',
        'memory_method':'kubectl top every ~5 s; maximum observed concurrent sum, not true peak or WSL RAM.',
        'trials':[]}
    target=Path(args.output);target.parent.mkdir(parents=True,exist_ok=True)
    for repeat in range(args.repeats):
        # Alternate first mode to reduce ordering bias.
        modes=['local','distributed'] if repeat%2==0 else ['distributed','local']
        for mode in modes:
            run_id=f'benchmark-{mode}-{time.time_ns()}'
            conf=json.dumps({'mode':mode,'tickers':'FPT,HPG,VNM,ACB','year':2025})
            call(AIRFLOW+['dags','trigger','financial_transform_demo','--run-id',run_id,'--conf',conf])
            deadline=time.monotonic()+240; pods={};samples=[];run=None
            while time.monotonic()<deadline:
                runs=json_output(AIRFLOW+['dags','list-runs','-d','financial_transform_demo','-o','json'])
                run=next((r for r in runs if r['run_id']==run_id),None)
                all_pods=json_output(KUBE+['get','pods','-l','app=financial-transform-demo','-o','json'])['items']
                # Match logical date rather than pod creation wall time.
                if run:
                    logical=datetime.fromisoformat(run['execution_date']).strftime('%Y%m%dt%H%M%S')
                    for pod in all_pods:
                        if pod['metadata']['labels'].get('demo_run')==logical:
                            pods[pod['metadata']['name']]=pod
                    top=call(KUBE+['top','pod','-l',f'app=financial-transform-demo,demo_run={logical}','--no-headers'],False)
                    readings={}
                    for line in top.splitlines():
                        fields=line.split()
                        if len(fields)>=3 and fields[0] in pods:
                            readings[fields[0]]=memory_mib(fields[2])
                    if readings:samples.append({'at_utc':datetime.now(timezone.utc).isoformat(),'pod_mib':readings,'total_mib':sum(readings.values())})
                if run and run['state'] in ('success','failed'):break
                time.sleep(5)
            events=[]
            for name,pod in pods.items():
                if pod['metadata']['labels'].get('spark-role')=='executor':continue
                for line in call(KUBE+['logs',name],False).splitlines():
                    if line.startswith('TRANSFORM_DEMO '):events.append(json.loads(line[len('TRANSFORM_DEMO '):]))
            trial={'mode':mode,'repeat':repeat+1,'run_id':run_id,'airflow':run,'events':events,
                'pods':[{'name':n,'node':v['spec'].get('nodeName'),'role':v['metadata']['labels'].get('spark-role','driver'),
                    'phase':v['status']['phase'],'image':v['spec']['containers'][0]['image'],
                    'image_id':(v['status'].get('containerStatuses') or [{}])[0].get('imageID'),
                    'resources':v['spec']['containers'][0].get('resources')} for n,v in pods.items()],
                'memory_samples':samples,'max_observed_total_mib':max((s['total_mib'] for s in samples),default=None)}
            if run and run.get('start_date') and run.get('end_date'):
                trial['dag_seconds']=(datetime.fromisoformat(run['end_date'])-datetime.fromisoformat(run['start_date'])).total_seconds()
            result['trials'].append(trial)
            target.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
            if not run or run['state']!='success' or not any(e['event']=='completed' for e in events):
                raise RuntimeError('Trial failed or timed out; partial evidence saved. Inspect Airflow and pod logs before retrying.')
            print(json.dumps({'mode':mode,'repeat':repeat+1,'dag_seconds':trial['dag_seconds'],
                'max_observed_total_mib':trial['max_observed_total_mib']},ensure_ascii=False),flush=True)
    result['summary']={mode:{'n':len(rows),'median_dag_seconds':statistics.median(r['dag_seconds'] for r in rows),
        'min_dag_seconds':min(r['dag_seconds'] for r in rows),'max_dag_seconds':max(r['dag_seconds'] for r in rows)}
        for mode in ('local','distributed') if (rows:=[r for r in result['trials'] if r['mode']==mode])}
    target.write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(result['summary']),flush=True)

if __name__=='__main__':main()
