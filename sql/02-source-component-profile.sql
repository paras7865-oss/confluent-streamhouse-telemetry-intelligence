-- One row per Kafka component: who owns it, how critical it is, and what is normal for it.
-- Upsert, keyed by component_id, so the latest row per component is its profile.
-- This is the table to enable a Lightning Table on.
CREATE TABLE IF NOT EXISTS `component_profile` (
  `component_id` STRING COMMENT 'Consumer group id, producer client id or broker id',
  `component_type` STRING COMMENT 'CONSUMER, PRODUCER or BROKER',
  `owner_team` STRING COMMENT 'Team that owns the component',
  `slack_channel` STRING COMMENT 'Where that team takes alerts',
  `criticality` STRING COMMENT 'tier-1 (customer-facing, page at once), tier-2 or tier-3 (best effort)',
  `lag_slo` INT COMMENT 'Most records a consumer group may fall behind before its SLO is breached; 0 when not a consumer',
  `expected_behaviour` STRING COMMENT 'What is normal for this component: batch windows, maintenance windows, quotas',
  PRIMARY KEY (`component_id`) NOT ENFORCED
) DISTRIBUTED BY (`component_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
