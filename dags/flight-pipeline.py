
import sys
from pathlib import Path
from datetime import datetime, timedelta

from airflow import DAG  # pyright: ignore[reportMissingImports]
from airflow.operators.python import PythonOperator  # pyright: ignore[reportMissingImports]

AIRFLOW_HOME = Path("/opt/airflow")

if str(AIRFLOW_HOME) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))

from scripts.bronze_ingest import run_bronze_ingestion
from scripts.silver_transform import run_silver_transform
from scripts.gold_aggregate import run_gold_aggregate
from scripts.create_clickhouse_table import create_clickhouse_table
from scripts.load_gold_to_clickhouse import load_gold_to_clickhouse

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="flight_ops_medallion_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 11, 28),
    schedule="*/30 * * * *",
    catchup=False,
    tags=["flight_ops", "bronze_ingestion", "clickhouse"]
) as dag:

    bronze = PythonOperator(
        task_id="bronze_ingest",
        python_callable=run_bronze_ingestion
    )

    silver = PythonOperator(
        task_id="silver_transform",
        python_callable=run_silver_transform
    )

    gold = PythonOperator(
        task_id="gold_aggregate",
        python_callable=run_gold_aggregate
    )

    create_gold_table = PythonOperator(
        task_id="create_gold_table",
        python_callable=create_clickhouse_table
    )

    load_gold_task = PythonOperator(
        task_id="load_gold_to_clickhouse",
        python_callable=load_gold_to_clickhouse
    )

    bronze >> silver >> gold >> create_gold_table >> load_gold_task
