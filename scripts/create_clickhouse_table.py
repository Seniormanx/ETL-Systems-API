
import os
from pathlib import Path
import clickhouse_connect


def create_clickhouse_table(**context):

    sql_file_path = Path("/opt/airflow/sql/create_gold_table.sql")

    if not sql_file_path.exists():
        raise FileNotFoundError(
            f"SQL file not found: {sql_file_path}"
        )

    sql = sql_file_path.read_text(encoding="utf-8")

    client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER"),
        password=os.getenv("CLICKHOUSE_PASSWORD"),
        database="default",
        secure=False
    )

    try:
        statements = [
            statement.strip()
            for statement in sql.split(";")
            if statement.strip()
        ]

        for statement in statements:
            client.command(statement)

        print("ClickHouse Gold table created successfully.")

    finally:
        client.close()
