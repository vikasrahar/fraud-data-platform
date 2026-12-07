"""Builds the Airflow DAG from pipeline.yml, so the steps are written down only once."""
from datetime import datetime
from pathlib import Path

import yaml
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

ROOT = Path(__file__).resolve().parent.parent
pipeline = yaml.safe_load((ROOT / "pipeline.yml").read_text())

with DAG(dag_id=pipeline["name"], schedule=pipeline["schedule"], start_date=datetime(2026, 1, 1),
         catchup=False, max_active_runs=1, max_active_tasks=1, tags=["fraud"]) as dag:
    tasks = {}
    for item in pipeline["steps"]:
        tasks[item["id"]] = BashOperator(
            task_id=item["id"],
            bash_command=f"cd {ROOT} && /usr/local/bin/python -m {item['job']} ",
            retries=pipeline["retries"])
    for item in pipeline["steps"]:
        for needed in item["needs"]:
            tasks[needed] >> tasks[item["id"]]
