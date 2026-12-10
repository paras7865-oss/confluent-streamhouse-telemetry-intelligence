-- Step 2: signals. The windows worth an agent's attention, each with the component's profile attached.
--
-- A spike is a signal at once. The standing conditions (high lag, SLO breach, throttling, slow
-- requests, rebalancing, under-replication, offline partitions) are checked every 15 seconds
-- (15 minutes on the cluster), so a long incident produces a handful of signals, not one per window.
--
-- The profile comes from a LATERAL SNAPSHOT join: Flink loads component_profile, treats it as
-- loaded once it has been quiet for 10 seconds, then joins each window once. Expect the first
-- signals about 10 seconds after this statement starts.
CREATE TABLE `metric_signals` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  f.component_id,
  f.component_type,
  f.cluster_clock,
  f.window_start,
  CONCAT_WS(', ',
    CASE WHEN f.is_spike THEN 'SPIKE' END,
    CASE WHEN f.is_lag_high THEN 'LAG_HIGH' END,
    CASE WHEN p.lag_slo > 0 AND f.avg_consumer_lag >= p.lag_slo THEN 'LAG_SLO_BREACH' END,
    CASE WHEN f.is_throttled THEN 'THROTTLED' END,
    CASE WHEN f.is_latency_high THEN 'LATENCY_HIGH' END,
    CASE WHEN f.is_rebalancing THEN 'REBALANCING' END,
    CASE WHEN f.is_under_replicated THEN 'UNDER_REPLICATED' END,
    CASE WHEN f.has_offline_partitions THEN 'OFFLINE_PARTITIONS' END
  ) AS signals,
  f.avg_consumer_lag,
  f.max_consumer_lag,
  f.avg_records_per_sec,
  f.avg_request_latency_ms,
  f.avg_throttle_time_ms,
  f.rebalances,
  f.under_replicated_partitions,
  f.offline_partitions,
  f.expected_max_headline,
  p.owner_team,
  p.slack_channel,
  p.criticality,
  p.lag_slo,
  p.expected_behaviour
FROM `metric_features` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ AS f
JOIN LATERAL SNAPSHOT(
  input => TABLE `component_profile`,
  on_time => DESCRIPTOR($rowtime),
  load_completed_idle_timeout => INTERVAL '10' SECOND
) AS p ON f.component_id = p.component_id
WHERE f.is_spike
   OR (
     (f.is_lag_high OR f.is_throttled OR f.is_latency_high OR f.is_rebalancing
      OR f.is_under_replicated OR f.has_offline_partitions)
     AND MOD(EXTRACT(SECOND FROM f.window_start), 15) = 0
   );
