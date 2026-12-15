import os
from datetime import datetime, timedelta, timezone
import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator


def run(step, **context):
    response = requests.post("http://pipeline:8000/steps/" + step, timeout=180,
                             headers={"Authorization": "Bearer " + os.environ["PIPELINE_TOKEN"]},
                             json={"airflow_run_id": context["run_id"]})
    if response.status_code == 422:
        raise AirflowFailException("Vi phạm hợp đồng: " + response.text[:800])
    response.raise_for_status()
    return response.json()["changed"]


def graph(name, cron, steps):
    with DAG(name, schedule=cron, start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
             catchup=False, max_active_runs=1,
             default_args={"retries": 2, "retry_delay": timedelta(seconds=20)}) as dag:
        previous = None
        for task, step in steps.items():
            cls = PythonOperator if previous else ShortCircuitOperator
            current = cls(task_id=task, python_callable=run, op_kwargs={"step": step})
            if previous:
                previous >> current
            previous = current
    return dag


cdc = graph("day28_cdc", "* * * * *", dict(cdc_to_bronze="bronze", bronze_to_silver="silver",
            contract_check="contract", silver_to_gold="gold", publish="publish"))
docs = graph("day28_documents", "*/10 * * * *",
             {f"docs_{s}": f"docs_{s}" for s in ("bronze", "silver", "contract", "embed")})
