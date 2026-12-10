-- Step 5: run the agent on every signal and split its answer into columns.
-- raw_response keeps the full answer, for when a column comes back NULL.
CREATE TABLE `incident_actions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  s.component_id,
  s.component_type,
  s.cluster_clock,
  s.signals,
  s.owner_team,
  s.slack_channel,
  s.criticality,
  s.avg_consumer_lag,
  s.avg_request_latency_ms,
  TRIM(REGEXP_EXTRACT(r.response, '\*{0,2}Decision:\*{0,2}\s*([A-Z_]+)', 1)) AS decision,
  TRIM(REGEXP_EXTRACT(r.response, '\*{0,2}Diagnosis:\*{0,2}\s*([^\n]+)', 1)) AS diagnosis,
  NULLIF(TRIM(REGEXP_EXTRACT(r.response, '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS recommended_action,
  NULLIF(TRIM(REGEXP_EXTRACT(r.response, '\*{0,2}Team Message:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS team_message,
  r.agent_status,
  r.response AS raw_response
FROM `metric_signals` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ AS s,
LATERAL TABLE(AI_RUN_AGENT(
  'telemetry_agent',
  CONCAT(
    'SIGNAL about ', s.component_type, ' ', s.component_id, ' at ', s.cluster_clock, ' (cluster time)\n',
    'Signals raised: ', s.signals, '\n',
    '\nMETRICS (5-minute window):\n',
    '  Consumer lag: ', CAST(s.avg_consumer_lag AS STRING), ' records average, ', CAST(s.max_consumer_lag AS STRING), ' peak\n',
    '  Throughput: ', CAST(s.avg_records_per_sec AS STRING), ' records/s\n',
    '  p99 request latency: ', CAST(s.avg_request_latency_ms AS STRING), ' ms\n',
    '  Throttle time: ', CAST(s.avg_throttle_time_ms AS STRING), ' ms per request\n',
    '  Group rebalances in the window: ', CAST(s.rebalances AS STRING), '\n',
    '  Under-replicated partitions: ', CAST(s.under_replicated_partitions AS STRING), '\n',
    '  Offline partitions: ', CAST(s.offline_partitions AS STRING), '\n',
    '  Highest headline value the component history predicted: ', COALESCE(CAST(s.expected_max_headline AS STRING), 'not available yet'),
    ' (consumer lag for a consumer, request latency in ms otherwise)\n',
    '\nCOMPONENT PROFILE:\n',
    '  Owner: ', s.owner_team, ' (', s.slack_channel, ')\n',
    '  Criticality: ', s.criticality, '\n',
    '  Consumer lag SLO: ', CASE WHEN s.lag_slo > 0 THEN CONCAT(CAST(s.lag_slo AS STRING), ' records') ELSE 'not applicable' END, '\n',
    '  Expected behaviour: ', s.expected_behaviour
  ),
  CONCAT(s.component_id, '-', DATE_FORMAT(s.window_start, 'yyyyMMddHHmmss'))
)) AS r(agent_status, response);
