import os
import datetime as dt
import yaml
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from bronze.extract_openbrewery_bronze import extract as extract_bronze
from silver.bronze_to_silver import main as bronze_to_silver_job
from gold.silver_to_gold import main as silver_to_gold_job
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


CONF_PATH = "/opt/airflow/dags/config.yaml"
with open(CONF_PATH) as f:
    CONF = yaml.safe_load(f)

LAKE_ROOT = CONF["lake_root"]
BRONZE_DIR = os.path.join(LAKE_ROOT, CONF["task"]["bronze_output_dir"])
SILVER_DIR = os.path.join(LAKE_ROOT, CONF["task"]["silver_output_dir"])
GOLD_DIR = os.path.join(LAKE_ROOT, CONF["task"]["gold_output_dir"])

default_args = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": dt.timedelta(minutes=5),
    "email_on_retry": False,
    "email_on_failure": False,
}

# Função de alerta
def _notify(context):
    hook = os.getenv("SLACK_WEBHOOK_URL")
    emails = os.getenv("ALERT_EMAILS", "")
    dag_run = context.get("dag_run")
    msg = f"[Brewery Pipeline] Task {context['task_instance'].task_id} failed in DAG {context['dag']}. Run: {dag_run}"
    if hook:
        try:
            requests.post(hook, json={"text": msg}, timeout=5)
        except Exception:
            pass
    if emails:
        send_email(to=emails.split(","), subject="Airflow Alert", html_content=msg)

# Tasks com import dinâmico
def extract_to_bronze(**kwargs):
    exec_date = kwargs["ds"]
    extract_bronze(exec_date)

def bronze_to_silver(**kwargs):
    exec_date = kwargs["ds"]
    bronze_to_silver_job(exec_date)

def silver_to_gold(**kwargs):
    exec_date = kwargs["ds"]
    silver_to_gold_job(exec_date)

def dq_checks(**kwargs):
    exec_date = kwargs["ds"]
    gold_dir = os.path.join(GOLD_DIR, f"dt={exec_date}")
    if not os.path.isdir(gold_dir) or not any(p.endswith(".parquet") for p in os.listdir(gold_dir)):
        raise ValueError(f"Gold output missing for dt={exec_date}")

# DAG
with DAG(
    dag_id="brewery_medallion_pipeline",
    start_date=dt.datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    on_failure_callback=_notify,
    sla_miss_callback=lambda **ctx: _notify(ctx),
    max_active_runs=1,
    tags=["medallion", "openbrewery"],
) as dag:

    t_bronze = PythonOperator(
        task_id="extract_to_bronze",
        python_callable=extract_to_bronze,
    )

    t_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="/opt/airflow/jobs/silver/bronze_to_silver.py",
        conn_id="spark_default",  # você pode criar a conexão no Airflow UI
        conf={"spark.master": "spark://spark-master:7077"},
        application_args=["{{ ds }}"]
    )

    t_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application="/opt/airflow/jobs/gold/silver_to_gold.py",
        conn_id="spark_default",
        conf={"spark.master": "spark://spark-master:7077"},
        application_args=["{{ ds }}"]
    )


    t_dq = PythonOperator(
        task_id="dq_checks",
        python_callable=dq_checks,
        sla=dt.timedelta(minutes=60),
    )

    t_bronze >> t_silver >> t_gold >> t_dq
