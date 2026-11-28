CREATE TABLE events (
    event_id uuid PRIMARY KEY,
    device_id text NOT NULL,
    event_time timestamptz NOT NULL,
    temperature numeric(5, 2) NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX events_by_time ON events (event_time);

CREATE TABLE rejected (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    offset_id bigint NOT NULL,
    payload bytea,
    reason text NOT NULL,
    PRIMARY KEY (topic, partition_id, offset_id)
);

CREATE TABLE minute_metrics (
    minute_utc timestamptz NOT NULL,
    device_id text NOT NULL,
    readings bigint NOT NULL,
    temperature_sum numeric NOT NULL,
    PRIMARY KEY (minute_utc, device_id)
);

CREATE TABLE pending_days (
    day date PRIMARY KEY
);

CREATE TABLE daily_report (
    day date NOT NULL,
    device_id text NOT NULL,
    readings bigint NOT NULL,
    temperature_sum numeric NOT NULL,
    calculated_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
    PRIMARY KEY (day, device_id)
);
