import json
import pandas as pd # pyright: ignore[reportMissingModuleSource]
from pathlib import Path


def run_silver_transform(**context):
    execution_date = context["ds_nodash"]

    bronze_file = context["ti"].xcom_pull(
        key = "bronze_file",
        task_ids = "bronze_ingest"
    )

    if not bronze_file:
        raise ValueError("Bronze file path not found in XCom")
    
    silver_path = Path("/opt/airflow/data/silver")

    silver_path.mkdir(parents=True, exist_ok=True)

    with open(bronze_file) as f:
        raw = json.load(f)

    columns = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
    "category"
]

    df_raw = pd.DataFrame(raw["states"])

    if df_raw.shape[1] == 17:
        df_raw.columns = columns[:17]
        df_raw["category"] = None

    elif df_raw.shape[1] == 18:
        df_raw.columns = columns

    else:
        raise ValueError(
            f"Unexpected OpenSky data structure: "
            f"{df_raw.shape[1]} columns received"
        )

    print("DataFrame shape:", df_raw.shape)
    print("First state record:", raw["states"][0] if raw["states"] else None)

    df = df_raw[
        [
        "icao24",  
        "origin_country", 
        "velocity", 
        "on_ground"
        ]
    ]

    output_file = silver_path /f"flghts_silver_{execution_date}.csv"
    df.to_csv(output_file, index=False)

    context["ti"].xcom_push(
        key = "silver_file",
        value=str(output_file)
    )