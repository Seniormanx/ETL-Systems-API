
CREATE DATABASE IF NOT EXISTS flight_ops;

CREATE TABLE IF NOT EXISTS flights_db.flight_gold
(
    origin_country String,
    total_flights UInt64,
    avg_velocity Float64,
    on_ground UInt64,
    etl_execution_date DateTime
)
ENGINE = MergeTree
ORDER BY (etl_execution_date, origin_country);
