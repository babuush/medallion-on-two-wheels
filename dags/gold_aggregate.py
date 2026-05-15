"""
DAG 5: gold_aggregate
---------------------
Builds 7 gold business tables via dbt SQL models instead of a monolithic
PySpark submit. dbt's session method creates a SparkSession inside the dbt
process (connecting to spark://spark-master:7077), runs each model as a
separate SQL statement, and replaces the table atomically per run.

Task graph:
  setup_gold_tables -> dbt_run_gold (bronze_writers pool) -> dbt_docs_generate -> upload_dbt_catalog
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)

_DBT_DIR = "/opt/dbt"
_DBT_FLAGS = f"--profiles-dir {_DBT_DIR} --project-dir {_DBT_DIR} --no-use-colors"


def _setup_gold_tables() -> None:
    from gold.setup_tables import ensure_gold_tables

    ensure_gold_tables()


def _upload_dbt_catalog() -> None:
    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        region_name="us-east-1",
    )
    bucket = "ge-docs"
    prefix = "dbt-catalog"

    for fname in ("catalog.json", "manifest.json", "run_results.json"):
        local = os.path.join(_DBT_DIR, "target", fname)
        if not os.path.exists(local):
            log.info("dbt artifact %s not found, skipping upload.", fname)
            continue
        key = f"{prefix}/{fname}"
        s3.upload_file(local, bucket, key)
        log.info("Uploaded %s -> s3://%s/%s", fname, bucket, key)


@dag(
    dag_id="gold_aggregate",
    description="Build 7 gold business tables via dbt SQL models with dbt docs catalog generation",
    schedule_interval=None,
    start_date=datetime(2020, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["gold", "dbt", "step-10"],
    default_args={
        "retries": 0,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=3),
    },
)
def gold_aggregate():
    @task
    def setup_gold_tables():
        _setup_gold_tables()

    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=f"cd {_DBT_DIR} && dbt run --select tag:gold {_DBT_FLAGS}",
        execution_timeout=timedelta(hours=3),
        pool="bronze_writers",
    )

    dbt_docs_generate = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=f"cd {_DBT_DIR} && dbt docs generate {_DBT_FLAGS}",
        execution_timeout=timedelta(minutes=30),
    )

    @task
    def upload_dbt_catalog():
        _upload_dbt_catalog()

    setup = setup_gold_tables()
    setup >> dbt_run_gold >> dbt_docs_generate >> upload_dbt_catalog()


dag_instance = gold_aggregate()
