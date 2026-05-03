# airflow/dags/dbt_transform_dag.py

from airflow import DAG
from airflow.utils.dates import days_ago
from datetime import timedelta
from plugins.operators.dbt_operator import DbtRunOperator, DbtTestOperator

default_args = {
    'owner': 'data-engineering',
    'retries': 1,
    'retry_delay': timedelta(minutes=10),
}

with DAG(
    'dbt_transform',
    default_args=default_args,
    description='Daily dbt transformations Staging -> Marts',
    schedule_interval='0 6 * * *',
    start_date=days_ago(1),
    catchup=False,
    tags=['dbt', 'transform', 'gold'],
) as dag:

    run_staging = DbtRunOperator(
        task_id='dbt_run_staging',
        select='staging',
    )

    test_staging = DbtTestOperator(
        task_id='dbt_test_staging',
        select='staging',
    )

    run_marts = DbtRunOperator(
        task_id='dbt_run_marts',
        select='marts',
    )

    test_marts = DbtTestOperator(
        task_id='dbt_test_marts',
        select='marts',
    )

    run_staging >> test_staging >> run_marts >> test_marts
