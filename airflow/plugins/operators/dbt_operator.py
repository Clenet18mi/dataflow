from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
import subprocess

class DbtRunOperator(BaseOperator):
    @apply_defaults
    def __init__(self, select, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.select = select

    def execute(self, context):
        cmd = ["dbt", "run", "--select", self.select]
        self.log.info(f"Running command: {' '.join(cmd)}")
        subprocess.run(cmd, check=True, cwd="/opt/airflow/dbt")

class DbtTestOperator(BaseOperator):
    @apply_defaults
    def __init__(self, select, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.select = select

    def execute(self, context):
        cmd = ["dbt", "test", "--select", self.select]
        self.log.info(f"Running command: {' '.join(cmd)}")
        subprocess.run(cmd, check=True, cwd="/opt/airflow/dbt")
