# airflow/dags/ingestion_orders_dag.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
from ingestion.pipelines.orders_pipeline import run_orders_pipeline

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'ingestion_orders',
    default_args=default_args,
    description='Hourly ingestion of orders from PostgreSQL',
    schedule_interval='@hourly',
    start_date=days_ago(1),
    catchup=False,
    tags=['ingestion', 'bronze', 'orders'],
) as dag:

    ingest_task = PythonOperator(
        task_id='run_orders_pipeline',
        python_callable=run_orders_pipeline,
    )
