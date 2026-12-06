"""A bounded, observable Silver-to-Gold run for live demonstrations."""
import json
import os
import pendulum
from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes import client, config
from kubernetes.client import models as k8s

NAMESPACE=os.getenv('SPARK_K8S_NAMESPACE','big-data-capstone')
KUBECONFIG=os.getenv('KUBECONFIG_FILE','/opt/airflow/.kube/config')
IMAGE=os.getenv('SPARK_IMAGE','big-data-capstone/spark-bronze:0.4.1')

class TransformPodOperator(KubernetesPodOperator):
    """Use one local pod, or a client driver plus one or two Kubernetes executors."""
    def execute(self, context):
        conf_input=context['dag_run'].conf or {}
        mode=conf_input.get('mode','local')
        executors=int(conf_input.get('executors',1))
        partitions=int(conf_input.get('shuffle_partitions',4))
        if not 1 <= executors <= 2 or not 1 <= partitions <= 128:
            raise ValueError('executors must be 1 or 2; shuffle_partitions must be 1–128')
        if mode not in ('local','distributed'):
            raise ValueError('mode must be local or distributed')
        self.arguments=list(self.arguments)
        self.arguments=[a.replace('spark.sql.shuffle.partitions=4',f'spark.sql.shuffle.partitions={partitions}') for a in self.arguments]
        self.arguments=['--conf', 'spark.dynamicAllocation.enabled=false',
            '--conf', 'spark.task.maxFailures=4',
            '--conf', 'spark.sql.adaptive.coalescePartitions.enabled='+str(conf_input.get('adaptive_coalesce',True)).lower()]+self.arguments
        self.labels['execution_mode']=mode
        self.labels['executor_count']=str(executors if mode=='distributed' else 0)
        if mode=='distributed':
            args=list(self.arguments)
            index=args.index('--master')
            args[index+1]='k8s://https://kubernetes.default.svc:443'
            args=[a.replace('spark.driver.host=127.0.0.1','spark.driver.host=$(POD_IP)')
                    .replace('spark.driver.bindAddress=127.0.0.1','spark.driver.bindAddress=0.0.0.0') for a in args]
            extra=['--deploy-mode','client']
            conf={
                'spark.kubernetes.namespace':NAMESPACE,
                'spark.kubernetes.driver.pod.name':'$(POD_NAME)',
                'spark.kubernetes.container.image':IMAGE,
                'spark.kubernetes.container.image.pullPolicy':'Never',
                'spark.executor.instances':str(executors),'spark.executor.cores':'1',
                'spark.executor.memory':'1g','spark.executor.memoryOverhead':'512m',
                'spark.kubernetes.executor.request.cores':'500m',
                'spark.kubernetes.executor.limit.cores':'2',
                'spark.kubernetes.executor.deleteOnTermination':'false',
                'spark.kubernetes.executor.label.app':'financial-transform-demo',
                'spark.kubernetes.executor.label.demo_run':self.labels['demo_run'],
                'spark.kubernetes.executor.label.execution_mode':mode,
                'spark.kubernetes.executor.label.executor_count':str(executors),
                'spark.executorEnv.HOME':'/tmp/spark-home',
                'spark.executorEnv.AWS_REGION':'us-east-1',
                'spark.executorEnv.MINIO_REGION':'us-east-1',
                'spark.executorEnv.LAKEHOUSE_BUCKET':os.getenv('LAKEHOUSE_BUCKET','big-data-capstone-lakehouse'),
            }
            for name,key in [('MINIO_ENDPOINT','MINIO_ENDPOINT'),('MINIO_ACCESS_KEY','MINIO_ACCESS_KEY'),
                ('MINIO_SECRET_KEY','MINIO_SECRET_KEY'),('NESSIE_URI','NESSIE_URI'),
                ('AWS_ACCESS_KEY_ID','MINIO_ACCESS_KEY'),('AWS_SECRET_ACCESS_KEY','MINIO_SECRET_KEY')]:
                conf[f'spark.kubernetes.executor.secretKeyRef.{name}']=f'bronze-runtime:{key}'
            for name,value in conf.items(): extra.extend(['--conf',f'{name}={value}'])
            self.arguments=extra+args
            self.env_vars += [k8s.V1EnvVar(name=name,value_from=k8s.V1EnvVarSource(
                field_ref=k8s.V1ObjectFieldSelector(field_path=field)))
                for name,field in [('POD_IP','status.podIP'),('POD_NAME','metadata.name')]]
        return super().execute(context)

def api():
    config.load_kube_config(config_file=KUBECONFIG,context='k3d-big-data-capstone')
    return client.CoreV1Api()

def check_runtime():
    pods=api().list_namespaced_pod(NAMESPACE,label_selector='app.kubernetes.io/name=nessie').items
    ready=[p.metadata.name for p in pods if any(c.type=='Ready' and c.status=='True' for c in p.status.conditions or [])]
    if not ready: raise RuntimeError('Nessie is not Ready')
    print(json.dumps({'catalog_pods_ready':ready,'spark_image':IMAGE,'input':'existing Silver facts','ocr_required':False}))

def pod_summary(demo_run):
    pods=api().list_namespaced_pod(NAMESPACE,label_selector=f'app=financial-transform-demo,demo_run={demo_run}').items
    if not pods: raise RuntimeError('Demo pod was not found')
    for pod in pods:
        print(json.dumps({'pod':pod.metadata.name,'phase':pod.status.phase,'node':pod.spec.node_name,
            'started_at':str(pod.status.start_time),'containers':[{'name':c.name,'image':c.image,
            'requests':c.resources.requests,'limits':c.resources.limits} for c in pod.spec.containers]},default=str))
        # Executor termination can trail the driver by a few seconds.
        if pod.metadata.labels.get('spark-role')!='executor' and pod.status.phase!='Succeeded':
            raise RuntimeError('Demo driver pod did not succeed')

@dag(dag_id='financial_transform_demo',schedule=None,
    start_date=pendulum.datetime(2026,1,1,tz='Asia/Ho_Chi_Minh'),catchup=False,max_active_runs=1,
    default_args={'owner':'data-platform','retries':0},tags=['demo','spark','silver','gold'])
def financial_transform_demo():
    ready=PythonOperator(task_id='check_runtime',python_callable=check_runtime)
    env=[k8s.V1EnvVar(name=k,value=v) for k,v in {
        'LAKEHOUSE_BUCKET':os.getenv('LAKEHOUSE_BUCKET','big-data-capstone-lakehouse'),
        'SPARK_LOCAL_MODE':'true','AWS_REGION':'us-east-1','MINIO_REGION':'us-east-1',
        'MINIO_USE_SSL':'false','HOME':'/tmp/spark-home',
        'SPARK_APP_NAME':'financial-silver-gold-transform'}.items()]
    for name,key in [('MINIO_ENDPOINT','MINIO_ENDPOINT'),('MINIO_ACCESS_KEY','MINIO_ACCESS_KEY'),
        ('MINIO_SECRET_KEY','MINIO_SECRET_KEY'),('NESSIE_URI','NESSIE_URI'),
        ('AWS_ACCESS_KEY_ID','MINIO_ACCESS_KEY'),('AWS_SECRET_ACCESS_KEY','MINIO_SECRET_KEY')]:
        env.append(k8s.V1EnvVar(name=name,value_from=k8s.V1EnvVarSource(
            secret_key_ref=k8s.V1SecretKeySelector(name='bronze-runtime',key=key))))
    transform=TransformPodOperator(task_id='spark_silver_to_gold',name='silver-gold-demo',namespace=NAMESPACE,
        image=IMAGE,image_pull_policy='Never',cmds=['/opt/spark/bin/spark-submit'],
        arguments=['--master','local[1]','--driver-class-path','/opt/spark/extra-jars/*',
            '--conf','spark.driver.memory=2g','--conf','spark.driver.host=127.0.0.1',
            '--conf','spark.driver.bindAddress=127.0.0.1','--conf','spark.sql.shuffle.partitions=4',
            '--conf','spark.default.parallelism=2','--conf','spark.ui.enabled=false',
            'local:///opt/spark/work-dir/silver_to_gold.py',
            '--tickers',"{{ (dag_run.conf or {}).get('tickers','FPT,HPG,VNM,ACB') }}",
            '--year',"{{ (dag_run.conf or {}).get('year',2025) }}",'--run-id','demo-{{ ts_nodash | lower }}'],
        env_vars=env,service_account_name='spark-pi',config_file=KUBECONFIG,
        cluster_context='k3d-big-data-capstone',in_cluster=False,get_logs=True,
        labels={'app':'financial-transform-demo','demo_run':'{{ ts_nodash | lower }}'},
        pool='lakehouse_spark',pool_slots=1,
        on_finish_action='keep_pod',log_events_on_failure=True,do_xcom_push=False,startup_timeout_seconds=300,
        container_resources=k8s.V1ResourceRequirements(requests={'cpu':'500m','memory':'1Gi'},limits={'cpu':'2','memory':'4Gi'}))
    info=PythonOperator(task_id='show_pod_summary',python_callable=pod_summary,op_kwargs={'demo_run':'{{ ts_nodash | lower }}'})
    ready >> transform >> info

financial_transform_demo()
