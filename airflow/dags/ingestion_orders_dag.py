from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
from ingestion.pipelines.orders_pipeline import run_orders_pipeline

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ingestion_orders_dag",
    default_args=default_args,
    schedule_interval="0 * * * *",
    start_date=days_ago(1),
    catchup=False,
) as dag:

    run_pipeline = PythonOperator(
        task_id="run_orders_pipeline",
        python_callable=run_orders_pipeline,
    )
