CREATE TABLE IF NOT EXISTS events
(
    event_id UUID,
    user_id String,
    movie_id String,
    event_type Enum8('VIEW_STARTED'=1, 'VIEW_FINISHED'=2, 'VIEW_PAUSED'=3, 'VIEW_RESUMED'=4, 'LIKED'=5, 'SEARCHED'=6),
    timestamp DateTime64(3, 'UTC'),
    device_type Enum8('MOBILE'=1, 'DESKTOP'=2, 'TV'=3, 'TABLET'=4),
    session_id String,
    progress_seconds Int32
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (toDate(timestamp), event_id);

CREATE TABLE IF NOT EXISTS kafka_events AS events
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka1:9092,kafka2:9092',
    kafka_topic_list = 'movie-events', kafka_group_name = 'clickhouse',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = 'http://schema-registry:8081';

CREATE MATERIALIZED VIEW IF NOT EXISTS ingest TO events AS SELECT * FROM kafka_events;

CREATE TABLE IF NOT EXISTS daily_metrics
(
    date Date,
    metric String,
    dimension String,
    value Float64,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY date
ORDER BY (date, metric, dimension);

