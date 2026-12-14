
import os
import pandas as pd  # pyright: ignore[reportMissingModuleSource]
import clickhouse_connect


def load_gold_to_clickhouse(**context):

    gold_file = context["ti"].xcom_pull(
        key="gold_file",
        task_ids="gold_aggregate"
    )

    if not gold_file:
        raise ValueError("Gold file not found in XCom")

    df = pd.read_csv(gold_file)

    if df.empty:
        raise ValueError("Gold CSV contains no records")

    execution_date = context["data_interval_start"].strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    # Add ETL execution timestamp
    df["etl_execution_date"] = pd.to_datetime(execution_date)

    # Connect to ClickHouse
    client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER"),
        password=os.getenv("CLICKHOUSE_PASSWORD"),
        database=os.getenv("CLICKHOUSE_DB", "flight_db"),
        secure=False
    )

    try:
        client.insert_df(
            table="flights_db.flight_gold",
            df=df
        )

        print(
            f"Successfully loaded {len(df)} records "
            "into ClickHouse flight_gold"
        )

    finally:
        client.close()
