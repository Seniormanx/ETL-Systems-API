import pandas as pd 
from pathlib import Path 
import snowflake.connector
from airflow.hooks.base import BaseHook

def load_gold_to_snowflake(**context):
    gold_file = context["ti"].xcom_pull(
        key="gold_file",
        task_ids="gold_aggregate"
    )

    if not gold_file:
        raise ValueError("Gold file not found in xcom")
    
    execution_date = context["data_interval_start"], 
