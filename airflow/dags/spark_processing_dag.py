from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="spark_processing_dag",
    default_args=default_args,
    schedule_interval="0 5 * * *",
    start_date=days_ago(1),
    catchup=False,
) as dag:

    dedup_orders = BashOperator(
        task_id="deduplicate_orders",
        bash_command="spark-submit /opt/spark/jobs/deduplicate_orders.py --date {{ ds }}",
    )

    enrich_sessions = BashOperator(
        task_id="enrich_sessions",
        bash_command="spark-submit /opt/spark/jobs/enrich_sessions.py --date {{ ds }}",
    )

    compute_stats = BashOperator(
        task_id="compute_customer_stats",
        bash_command="spark-submit /opt/spark/jobs/compute_customer_stats.py --date {{ ds }}",
    )

    dedup_orders >> enrich_sessions >> compute_stats
