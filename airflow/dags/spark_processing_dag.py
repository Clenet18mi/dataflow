# airflow/dags/spark_processing_dag.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    'owner': 'data-engineering',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'spark_processing',
    default_args=default_args,
    description='Daily Spark processing for deduplication and enrichment',
    schedule_interval='0 5 * * *',
    start_date=days_ago(1),
    catchup=False,
    tags=['spark', 'silver', 'processing'],
) as dag:

    deduplicate_orders = BashOperator(
        task_id='spark_deduplicate_orders',
        bash_command='python /opt/airflow/spark/jobs/deduplicate_orders.py --date {{ ds }}',
    )

    enrich_sessions = BashOperator(
        task_id='spark_enrich_sessions',
        bash_command='python /opt/airflow/spark/jobs/enrich_sessions.py --date {{ ds }}',
    )

    compute_customer_stats = BashOperator(
        task_id='spark_compute_customer_stats',
        bash_command='python /opt/airflow/spark/jobs/compute_customer_stats.py',
    )

    [deduplicate_orders, enrich_sessions] >> compute_customer_stats
