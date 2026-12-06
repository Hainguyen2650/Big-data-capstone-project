from __future__ import annotations

import os
import json
from datetime import timedelta

import pendulum
from airflow.decorators import dag
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sensors.python import PythonSensor
from kubernetes import client, config
from kubernetes.client import models as k8s
from kubernetes.client.rest import ApiException


NAMESPACE = os.getenv("SPARK_K8S_NAMESPACE", "big-data-capstone")
SPARK_IMAGE = os.getenv("SPARK_IMAGE", "big-data-capstone/spark-bronze:0.4.1")
LAKEHOUSE_BUCKET = os.getenv("LAKEHOUSE_BUCKET", "big-data-capstone-lakehouse")
KUBECONFIG_FILE = os.getenv("KUBECONFIG_FILE", "/opt/airflow/.kube/config")
BRONZE_LIMIT = int(os.getenv("SPARK_BRONZE_BATCH_SIZE", "4"))
BRONZE_MAX_BYTES = int(os.getenv("SPARK_BRONZE_MAX_BYTES", str(10 * 1024**3)))
POSTGRES_CONN_ID = os.getenv("COLLECTOR_POSTGRES_CONN_ID", "financial_postgres")
if BRONZE_MAX_BYTES <= 0:
    raise ValueError("SPARK_BRONZE_MAX_BYTES must be positive")
JARS = ",".join((
    "local:///opt/spark/extra-jars/iceberg-aws-bundle-1.11.0.jar",
    "local:///opt/spark/extra-jars/iceberg-spark-runtime-3.5_2.12-1.11.0.jar",
    "local:///opt/spark/extra-jars/nessie-spark-extensions-3.5_2.12-0.107.9.jar",
))


def _spark_arguments(application: str, entrypoint: str, extra_args: list[str]) -> list[str]:
    args = [
        "--master", "k8s://https://kubernetes.default.svc:443",
        "--deploy-mode", "cluster",
        "--conf", "spark.kubernetes.submission.waitAppCompletion=true",
        "--name", application,
        "--jars", JARS,
        "--conf", f"spark.kubernetes.namespace={NAMESPACE}",
        "--conf", f"spark.kubernetes.driver.pod.name={application}",
        "--conf", f"spark.kubernetes.container.image={SPARK_IMAGE}",
        "--conf", "spark.kubernetes.container.image.pullPolicy=Never",
        "--conf", "spark.kubernetes.authenticate.driver.serviceAccountName=spark-pi",
        "--conf", "spark.kubernetes.driver.label.app=financial-lakehouse",
        "--conf", "spark.kubernetes.executor.label.app=financial-lakehouse",
        "--conf", "spark.kubernetes.driver.request.cores=500m",
        "--conf", "spark.kubernetes.driver.limit.cores=2",
        "--conf", "spark.driver.memory=2g",
        "--conf", "spark.driver.memoryOverhead=1g",
        "--conf", "spark.sql.shuffle.partitions=4",
        "--conf", "spark.default.parallelism=2",
        "--conf", "spark.sql.adaptive.enabled=true",
        "--conf", "spark.task.maxFailures=4",
        "--conf", "spark.executor.instances=1",
        "--conf", "spark.python.worker.reuse=false",
        "--conf", "spark.executor.cores=1",
        "--conf", "spark.executor.memory=2g",
        "--conf", "spark.kubernetes.executor.request.cores=500m",
        "--conf", "spark.kubernetes.executor.limit.cores=2",
        "--conf", "spark.executor.memoryOverhead=1g",
        "--conf", f"spark.kubernetes.driverEnv.LAKEHOUSE_BUCKET={LAKEHOUSE_BUCKET}",
        "--conf", f"spark.kubernetes.driverEnv.SPARK_APP_NAME={application}",
        "--conf", f"spark.executorEnv.LAKEHOUSE_BUCKET={LAKEHOUSE_BUCKET}",
        "--conf", "spark.kubernetes.driverEnv.MINIO_REGION=us-east-1",
        "--conf", "spark.executorEnv.MINIO_REGION=us-east-1",
        "--conf", "spark.kubernetes.driverEnv.AWS_REGION=us-east-1",
        "--conf", "spark.executorEnv.AWS_REGION=us-east-1",
        "--conf", "spark.kubernetes.driverEnv.HOME=/tmp/spark-home",
        "--conf", "spark.executorEnv.HOME=/tmp/spark-home",
        "--conf", f"spark.sql.catalog.nessie.warehouse=s3a://{LAKEHOUSE_BUCKET}/warehouse",
        "--conf", "spark.sql.catalog.nessie.s3.path-style-access=true",
        "--conf", "spark.sql.catalog.nessie.s3.region=us-east-1",
        "--conf", "spark.sql.session.timeZone=UTC",
        "--conf", "spark.kubernetes.driver.secretKeyRef.PG_HOST=bronze-runtime:PG_HOST",
        "--conf", "spark.kubernetes.driver.secretKeyRef.PG_PORT=bronze-runtime:PG_PORT",
        "--conf", "spark.kubernetes.driver.secretKeyRef.PG_DATABASE=bronze-runtime:PG_DATABASE",
        "--conf", "spark.kubernetes.driver.secretKeyRef.PG_USER=bronze-runtime:PG_USER",
        "--conf", "spark.kubernetes.driver.secretKeyRef.PG_PASSWORD=bronze-runtime:PG_PASSWORD",
    ]
    for role in ("driver", "executor"):
        for env_name, secret_key in (
            ("MINIO_ENDPOINT", "MINIO_ENDPOINT"),
            ("MINIO_ACCESS_KEY", "MINIO_ACCESS_KEY"),
            ("MINIO_SECRET_KEY", "MINIO_SECRET_KEY"),
            ("NESSIE_URI", "NESSIE_URI"),
        ):
            args.extend(("--conf", f"spark.kubernetes.{role}.secretKeyRef.{env_name}=bronze-runtime:{secret_key}"))
        for env_name, secret_key in (
            ("AWS_ACCESS_KEY_ID", "MINIO_ACCESS_KEY"),
            ("AWS_SECRET_ACCESS_KEY", "MINIO_SECRET_KEY"),
        ):
            args.extend(("--conf", f"spark.kubernetes.{role}.secretKeyRef.{env_name}=bronze-runtime:{secret_key}"))
    args.extend((f"local:///opt/spark/work-dir/{entrypoint}", *extra_args))
    return args


class SparkApplicationPodOperator(KubernetesPodOperator):
    """Give each submission attempt its own driver while retaining the data run ID."""
    def execute(self, context):
        run_conf = context['dag_run'].conf or {}
        if self.task_id == 'spark_bronze_extract' and run_conf.get('replay_bronze') is True:
            if not run_conf.get('processing_run_id'):
                raise AirflowException('replay_bronze requires the processing_run_id of retained Bronze pages')
            context['ti'].xcom_push(key='driver_pod_name', value=None)
            print(json.dumps({'stage':'bronze_reused','processing_run_id':run_conf['processing_run_id'],
                'note':'Extraction skipped explicitly; downstream reads the retained Bronze run'}))
            return
        prefix = "spark.kubernetes.driver.pod.name="
        args = list(self.arguments)
        for index, value in enumerate(args):
            if value.startswith(prefix):
                driver = value[len(prefix):] + f"-a{context['ti'].try_number}"
                args[index] = prefix + driver
                context['ti'].xcom_push(key="driver_pod_name", value=driver)
                break
        self.arguments = args
        result = super().execute(context)
        # spark-submit can exit zero while the remote Python driver failed.
        # Raise in the submission task so its retry creates a fresh application.
        pod = _read_spark_driver(driver)
        if pod is None or pod.status.phase != 'Succeeded':
            reasons = [s.state.terminated.reason for s in (pod.status.container_statuses or [])
                       if s.state and s.state.terminated] if pod else []
            raise AirflowException(f'Spark driver {driver} did not succeed: {reasons or (pod.status.phase if pod else "not found")}')
        return result


def _resolve_driver_name(pod_name, submit_task_id, context):
    if submit_task_id:
        return context['ti'].xcom_pull(task_ids=submit_task_id, key='driver_pod_name') or pod_name
    return pod_name


def _read_spark_driver(pod_name: str):
    config.load_kube_config(config_file=KUBECONFIG_FILE, context="k3d-big-data-capstone")
    api = client.CoreV1Api()
    try:
        return api.read_namespaced_pod(name=pod_name, namespace=NAMESPACE)
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise


def _spark_driver_succeeded(pod_name: str, submit_task_id=None, **context) -> bool:
    if submit_task_id == 'spark_bronze_extract' and (context['dag_run'].conf or {}).get('replay_bronze') is True:
        return True
    pod_name = _resolve_driver_name(pod_name, submit_task_id, context)
    pod = _read_spark_driver(pod_name)
    if pod is None or pod.status is None:
        return False
    if pod.status.phase == "Succeeded":
        return True
    if pod.status.phase == "Failed":
        reason = pod.status.reason or "unknown failure"
        message = pod.status.message or ""
        raise AirflowException(f"Spark driver pod {pod_name} failed: {reason}. {message}")
    return False


def _delete_successful_spark_driver(pod_name: str, submit_task_id=None, **context) -> None:
    if submit_task_id == 'spark_bronze_extract' and (context['dag_run'].conf or {}).get('replay_bronze') is True:
        return
    pod_name = _resolve_driver_name(pod_name, submit_task_id, context)
    pod = _read_spark_driver(pod_name)
    if pod is None or pod.status is None or pod.status.phase != "Succeeded":
        return
    client.CoreV1Api().delete_namespaced_pod(name=pod_name, namespace=NAMESPACE)


def _release_failed_bronze_reservations(context) -> None:
    """Release PDF byte reservations when a Spark driver task is retried or fails."""
    ts_nodash = context.get("ts_nodash")
    if not ts_nodash:
        raise AirflowException("Airflow task context did not contain ts_nodash")
    dag_run = context.get("dag_run")
    run_id = ((dag_run.conf or {}).get("processing_run_id") if dag_run else None) or f"{ts_nodash}_lakehouse"
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    connection = hook.get_conn()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT to_regclass('public.pdf_page_extraction_status')")
                if cursor.fetchone()[0] is None:
                    print("Bronze status table does not exist yet; no reservations to release")
                    return
                cursor.execute(
                    """UPDATE pdf_page_extraction_status
                       SET status='failed', last_error=COALESCE(last_error, %s), updated_at=now()
                       WHERE run_id=%s AND status='running'""",
                    ("Spark Bronze task ended before it could finalize the PDF status", run_id),
                )
                released = cursor.rowcount
        print(f"Released {released} Bronze PDF reservations for run {run_id}")
    finally:
        connection.close()


COMMON = {
    "pool": "lakehouse_spark",
    "pool_slots": 1,
    "namespace": NAMESPACE,
    "image": SPARK_IMAGE,
    "image_pull_policy": "Never",
    "cmds": ["/opt/spark/bin/spark-submit"],
    "service_account_name": "spark-pi",
    "config_file": KUBECONFIG_FILE,
    "cluster_context": "k3d-big-data-capstone",
    "in_cluster": False,
    "get_logs": True,
    "log_events_on_failure": True,
    "startup_timeout_seconds": 300,
    "on_finish_action": "delete_pod",
    "do_xcom_push": False,
    "container_resources": k8s.V1ResourceRequirements(
        requests={"cpu": "100m", "memory": "256Mi"},
        limits={"cpu": "1", "memory": "1Gi"},
    ),
}


@dag(
    dag_id="financial_lakehouse_pipeline",
    description="Incrementally process manifest PDFs through Bronze, Silver and Gold Iceberg layers",
    schedule=os.getenv("LAKEHOUSE_SCHEDULE") or None,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    params={"bronze_limit": BRONZE_LIMIT},
    default_args={"owner": "data-platform", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["spark", "iceberg", "bronze", "silver", "gold", "incremental"],
)
def financial_lakehouse_pipeline():
    run_id = "{{ (dag_run.conf or {}).get('processing_run_id') or (ts_nodash + '_lakehouse') }}"
    bronze_app = "lakehouse-bronze-{{ ts_nodash | lower }}"
    transform_app = "lakehouse-transform-{{ ts_nodash | lower }}"
    bronze = SparkApplicationPodOperator(
        task_id="spark_bronze_extract",
        name="lakehouse-bronze",
        arguments=_spark_arguments(
            bronze_app, "bronze_extract.py",
            ["--limit", "{{ (dag_run.conf or {}).get('bronze_limit', params.bronze_limit) }}",
             "--disclosure-id", "{{ (dag_run.conf or {}).get('bronze_disclosure_id', '') }}",
             "--max-bytes", str(BRONZE_MAX_BYTES),
             "--run-id", run_id],
        ),
        on_retry_callback=_release_failed_bronze_reservations,
        on_failure_callback=_release_failed_bronze_reservations,
        **COMMON,
    )
    wait_bronze = PythonSensor(
        task_id="wait_for_spark_bronze",
        python_callable=_spark_driver_succeeded,
        op_args=[bronze_app],
        op_kwargs={"submit_task_id": "spark_bronze_extract"},
        on_retry_callback=_release_failed_bronze_reservations,
        on_failure_callback=_release_failed_bronze_reservations,
        mode="reschedule",
        poke_interval=15,
        timeout=259200,
    )
    clean_bronze = PythonOperator(
        task_id="clean_spark_bronze_driver",
        python_callable=_delete_successful_spark_driver,
        op_args=[bronze_app],
        op_kwargs={"submit_task_id": "spark_bronze_extract"},
    )
    transform = SparkApplicationPodOperator(
        task_id="spark_silver_gold_transform",
        name="lakehouse-transform",
        arguments=_spark_arguments(
            transform_app, "transform_lakehouse.py",
            ["--run-id", run_id, "--layer", "all"],
        ),
        **COMMON,
    )
    wait_transform = PythonSensor(
        task_id="wait_for_spark_transform",
        python_callable=_spark_driver_succeeded,
        op_args=[transform_app],
        op_kwargs={"submit_task_id": "spark_silver_gold_transform"},
        mode="reschedule",
        poke_interval=15,
        timeout=259200,
    )
    clean_transform = PythonOperator(
        task_id="clean_spark_transform_driver",
        python_callable=_delete_successful_spark_driver,
        op_args=[transform_app],
        op_kwargs={"submit_task_id": "spark_silver_gold_transform"},
    )
    bronze >> wait_bronze >> clean_bronze >> transform >> wait_transform >> clean_transform


financial_lakehouse_pipeline()
