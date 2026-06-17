CREATE KEYSPACE IF NOT EXISTS acme_ev
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE acme_ev;

CREATE TABLE IF NOT EXISTS vehicle_states (
    vin text,
    event_time timestamp,
    battery_pct int,
    is_on boolean,
    error_code int,
    mileage double,
    PRIMARY KEY (vin, event_time)
) WITH CLUSTERING ORDER BY (event_time DESC)
  AND default_time_to_live = 31536000;

