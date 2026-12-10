-- Step 1: features and detection. One row per component per 5-second window (5 minutes on the cluster).
--
-- Flink does the detecting here; the agent only judges what Flink flags.
--   is_spike              ML_DETECT_ANOMALIES (ARIMA) on the component's headline metric: consumer lag
--                         for a consumer group, request latency for a producer or a broker. A jump
--                         above what this component's own recent history predicts. Upward only.
--   is_lag_high           the window averages more than 2,000 records of lag
--   is_throttled          the broker throttled the client more than 100 ms per request
--   is_latency_high       p99 request latency above 500 ms
--   is_rebalancing        two or more group rebalances in the window
--   is_under_replicated   the broker has under-replicated partitions
--   has_offline_partitions  the broker sees partitions with no leader
--
-- The detector says nothing for a component's first 12 windows (one minute), which is why the
-- simulator's first incident is 80 seconds in.
CREATE TABLE `metric_features` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH windowed AS (
  SELECT
    window_start, window_end, window_time, component_id,
    MAX(component_type) AS component_type,
    MAX(cluster_clock) AS cluster_clock,
    AVG(consumer_lag) AS avg_consumer_lag,
    MAX(consumer_lag) AS max_consumer_lag,
    AVG(records_per_sec) AS avg_records_per_sec,
    AVG(request_latency_ms) AS avg_request_latency_ms,
    AVG(throttle_time_ms) AS avg_throttle_time_ms,
    SUM(rebalance_count) AS rebalances,
    MAX(under_replicated_partitions) AS under_replicated_partitions,
    MAX(offline_partitions) AS offline_partitions,
    CASE WHEN MAX(component_type) = 'CONSUMER' THEN AVG(consumer_lag) ELSE AVG(request_latency_ms) END AS headline_value
  FROM TABLE(TUMBLE(TABLE `kafka_metrics`, DESCRIPTOR(event_time), INTERVAL '5' SECOND))
  GROUP BY window_start, window_end, window_time, component_id
),
scored AS (
  SELECT *,
    ML_DETECT_ANOMALIES(headline_value, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 60, 'confidencePercentage' VALUE 99.9, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY component_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS spike
  FROM windowed
)
SELECT
  component_id,
  component_type,
  cluster_clock,
  window_start,
  ROUND(avg_consumer_lag, 0) AS avg_consumer_lag,
  max_consumer_lag,
  ROUND(avg_records_per_sec, 0) AS avg_records_per_sec,
  ROUND(avg_request_latency_ms, 1) AS avg_request_latency_ms,
  ROUND(avg_throttle_time_ms, 1) AS avg_throttle_time_ms,
  rebalances,
  under_replicated_partitions,
  offline_partitions,
  ROUND(spike.upper_bound, 1) AS expected_max_headline,
  CASE WHEN spike.is_anomaly AND spike.actual_value > spike.upper_bound THEN true ELSE false END AS is_spike,
  avg_consumer_lag > 2000 AS is_lag_high,
  avg_throttle_time_ms > 100 AS is_throttled,
  avg_request_latency_ms > 500 AS is_latency_high,
  rebalances >= 2 AS is_rebalancing,
  under_replicated_partitions > 0 AS is_under_replicated,
  offline_partitions > 0 AS has_offline_partitions
FROM scored;
