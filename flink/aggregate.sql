-- ============================================================================
-- Apache Flink SQL: Real-time 1-hour tumbling window aggregation
-- Pipeline: Redpanda (submissions) -> Flink (1h TUMBLE + early fire) -> MySQL
-- ============================================================================

-- Ensure all window boundaries match UTC timestamps emitted by the API.
SET 'table.local-time-zone' = 'UTC';

-- Readable job name in the Flink Web UI (http://localhost:8081).
SET 'pipeline.name' = 'submissions-hourly-aggregation';

-- Checkpointing: persists Kafka offsets + RocksDB window state every 10s so a
-- TaskManager crash or restart resumes without lost or double-counted events.
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';

-- Prevent idle Kafka partitions from stalling watermark advancement.
SET 'table.exec.source.idle-timeout' = '5s';

-- Early-fire emits intermediate counts every 2s before the 1-hour window
-- closes, so dashboards and GET /forms/:form_id/stats update live during a
-- demo instead of waiting until the end of the hour.
-- Combined with the JDBC sink PRIMARY KEY (UPSERT), MySQL overwrites the row
-- in place (never double-counting).
-- Note: Early-fire requires legacy Group Window syntax (GROUP BY TUMBLE(...))
-- in Flink 1.19 rather than Window TVF syntax.
SET 'table.exec.emit.early-fire.enabled' = 'true';
SET 'table.exec.emit.early-fire.delay' = '2s';

-- ----------------------------------------------------------------------------
-- 1. Source table: Redpanda / Kafka topic `submissions`
-- ----------------------------------------------------------------------------
CREATE TABLE submissions_kafka (
  form_id         STRING,
  idempotency_key STRING,
  email           STRING,
  -- API emits ISO-8601 UTC strings (e.g. "2026-12-24T07:00:00.123Z").
  -- Truncate to millisecond precision without trailing 'Z' for strict
  -- TIMESTAMP(3) parsing in UTC.
  created_at      STRING,
  event_time      AS TO_TIMESTAMP(SUBSTRING(created_at, 1, 23), 'yyyy-MM-dd''T''HH:mm:ss.SSS'),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'submissions',
  'properties.bootstrap.servers' = 'redpanda:29092',
  'properties.group.id' = 'flink-submissions-hourly-agg',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.fail-on-missing-field' = 'false',
  'json.ignore-parse-errors' = 'true'
);

-- ----------------------------------------------------------------------------
-- 2. Sink table: MySQL `form_hourly_counts` (idempotent UPSERT mode)
--    Declaring PRIMARY KEY (...) NOT ENFORCED instructs the JDBC connector to
--    emit MySQL `INSERT ... ON DUPLICATE KEY UPDATE` instead of plain INSERTs.
-- ----------------------------------------------------------------------------
CREATE TABLE form_hourly_counts_mysql (
  form_id          STRING,
  window_start     TIMESTAMP(3),
  window_end       TIMESTAMP(3),
  submission_count BIGINT,
  PRIMARY KEY (form_id, window_start) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql:3306/submissions_db?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&rewriteBatchedStatements=true',
  'table-name' = 'form_hourly_counts',
  'username' = 'appuser',
  'password' = 'apppassword',
  'driver' = 'com.mysql.cj.jdbc.Driver',
  'sink.buffer-flush.max-rows' = '100',
  'sink.buffer-flush.interval' = '1s',
  'sink.max-retries' = '3'
);

-- ----------------------------------------------------------------------------
-- 3. Continuous 1-hour tumbling window aggregation
-- ----------------------------------------------------------------------------
INSERT INTO form_hourly_counts_mysql
SELECT
  form_id,
  TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start,
  TUMBLE_END(event_time, INTERVAL '1' HOUR)   AS window_end,
  COUNT(*)                                    AS submission_count
FROM submissions_kafka
WHERE form_id IS NOT NULL
  AND event_time IS NOT NULL
GROUP BY
  form_id,
  TUMBLE(event_time, INTERVAL '1' HOUR);
