# Flight Operations Medallion Pipeline

A Dockerized Apache Airflow pipeline that ingests live flight state data from the OpenSky Network, processes it through bronze, silver, and gold layers, and loads aggregated results into ClickHouse.

![alt text](image.png)

## Architecture

```text
OpenSky Network API
        |
        v
Bronze (raw JSON)
        |
        v
Silver (cleaned CSV)
        |
        v
Gold (aggregated CSV)
        |
        v
ClickHouse (flight_gold table)
```

The Airflow DAG runs every 30 minutes and processes the data in this order:

1. `bronze_ingest` - Downloads live flight states and stores a timestamped JSON file.
2. `silver_transform` - Converts the JSON data to a selected-column CSV.
3. `gold_aggregate` - Calculates flight count, average velocity, and on-ground count by country.
4. `create_gold_table` - Creates the ClickHouse database and table.
5. `load_gold_to_clickhouse` - Inserts the gold CSV into ClickHouse.

## Tech Stack

- Apache Airflow 2.11.2
- PostgreSQL 15
- ClickHouse 25.8
- Python 3.10
- Pandas
- ClickHouse Connect
- Docker Compose

## Project Structure

```text
.
├── dags/
│   └── flight-pipeline.py
├── scripts/
│   ├── bronze_ingest.py
│   ├── silver_transform.py
│   ├── gold_aggregate.py
│   ├── create_clickhouse_table.py
│   └── load_gold_to_clickhouse.py
├── sql/
│   └── create_gold_table.sql
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── docker-compose.yml
├── docker-airflow.dockerfile
└── requirements.txt
```

## Prerequisites

- Docker Desktop
- Docker Compose
- Internet access for the OpenSky Network API

## Configuration

Create a `.env` file in the project root:

```dotenv
POSTGRES_USER=airflow
POSTGRES_PASSWORD=change-me
POSTGRES_NAME=airflow

AIRFLOW_USERNAME=admin
AIRFLOW_PASSWORD=change-me
AIRFLOW_EMAIL=admin@example.com
AIRFLOW_FIRSTNAME=Admin
AIRFLOW_LASTNAME=User

CLICKHOUSE_HOST=clickhouse
CLICKHOUSE_PORT=8123
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=change-me
CLICKHOUSE_DB=flights_db
```

The variables are used by Docker Compose and passed to the Airflow webserver and scheduler containers.

## Start the Project

From the project root:

```bash
docker compose up -d --build
```

Airflow initializes the metadata database and administrator account, then starts the webserver and scheduler.

Open:

- Airflow UI: http://localhost:8080
- ClickHouse HTTP interface: http://localhost:8123
- PostgreSQL: `localhost:5432`
- ClickHouse native port: `localhost:9002`

Log in with `AIRFLOW_USERNAME` and `AIRFLOW_PASSWORD` from `.env`.

## Run the Pipeline

1. Open the Airflow UI.
2. Enable `flight_ops_medallion_pipeline`.
3. Trigger the DAG manually or wait for the 30-minute schedule.
4. Verify that all five tasks complete successfully.

The DAG may take time to become visible after startup. Confirm services and initialization with:

```bash
docker compose ps
docker compose logs airflow-init
docker compose logs airflow-scheduler
```

## Data Outputs

- Bronze: `data/bronze/flights_YYYYMMDDHHMMSS.json`
- Silver: `data/silver/flghts_silver_<execution-date>.csv`
- Gold: `data/gold/flghts_silver_<execution-date>.csv`

The gold file name is based on the silver file path and is retained in the same timestamp naming convention.

## Gold Table

The table is created as `flights_db.flight_gold` with these fields:

| Column | Type | Description |
|---|---|---|
| `origin_country` | String | Country reported by OpenSky |
| `total_flights` | UInt64 | Number of flight records |
| `avg_velocity` | Float64 | Average recorded velocity |
| `on_ground` | UInt64 | Count of aircraft reported on the ground |
| `etl_execution_date` | DateTime | Pipeline execution timestamp |

## Validate the Load

Using ClickHouse client:

```bash
docker compose exec clickhouse clickhouse-client --user <username> --password <password>
```

Then run:

```sql
SELECT *
FROM flights_db.flight_gold
ORDER BY etl_execution_date DESC, origin_country
LIMIT 50;
```

Or query through HTTP:

```bash
curl "http://localhost:8123/?user=<username>&password=<password>&query=SELECT%20count()%20FROM%20flights_db.flight_gold"
```

## Stop the Project

```bash
docker compose down
```

To remove persistent PostgreSQL and ClickHouse data too:

```bash
docker compose down -v
```

## Notes

- The OpenSky API is external and may rate-limit or reject unauthenticated requests.
- `catchup=False` prevents historical runs for the initial DAG start date.
- Bronze ingestion uses UTC timestamps.
- Airflow retries failed tasks once after a five-minute delay.
