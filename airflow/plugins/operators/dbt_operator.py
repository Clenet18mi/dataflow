# airflow/plugins/operators/dbt_operator.py

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
import subprocess

class DbtRunOperator(BaseOperator):
    @apply_defaults
    def __init__(self, select=None, **kwargs):
        super().__init__(**kwargs)
        self.select = select

    def execute(self, context):
        cmd = ["dbt", "run"]
        if self.select:
            cmd.extend(["--select", self.select])
        
        self.log.info(f"Running dbt: {' '.join(cmd)}")
        result = subprocess.run(cmd, cwd="/opt/airflow/dbt", capture_output=True, text=True)
        
        if result.returncode != 0:
            self.log.error(result.stdout)
            self.log.error(result.stderr)
            raise Exception("dbt run failed")
        
        self.log.info(result.stdout)

class DbtTestOperator(BaseOperator):
    @apply_defaults
    def __init__(self, select=None, **kwargs):
        super().__init__(**kwargs)
        self.select = select

    def execute(self, context):
        cmd = ["dbt", "test"]
        if self.select:
            cmd.extend(["--select", self.select])
            
        self.log.info(f"Running dbt tests: {' '.join(cmd)}")
        result = subprocess.run(cmd, cwd="/opt/airflow/dbt", capture_output=True, text=True)
        
        if result.returncode != 0:
            self.log.error(result.stdout)
            raise Exception("dbt test failed")
            
        self.log.info(result.stdout)
