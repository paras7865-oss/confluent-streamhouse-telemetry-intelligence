-- The live metrics feed `uv run metrics-sim` produces: one row per Kafka component per reading.
-- A component is a consumer group, a producer client or a broker. Every row has every metric;
-- the ones that do not apply to a component type are 0.
-- Flink creates the topic and registers the Avro schema, so the simulator needs no schema of its own.
CREATE TABLE IF NOT EXISTS `kafka_metrics` (
  `component_id` STRING COMMENT 'Consumer group id, producer client id or broker id',
  `component_type` STRING COMMENT 'CONSUMER, PRODUCER or BROKER',
  `cluster_clock` STRING COMMENT 'Time of day on the cluster when the reading was taken, HH:mm',
  `consumer_lag` DOUBLE COMMENT 'Records the consumer group is behind, summed over its partitions (consumers only)',
  `records_per_sec` DOUBLE COMMENT 'Records consumed, produced or handled per second',
  `request_latency_ms` DOUBLE COMMENT 'p99 request latency in milliseconds: fetch for consumers, produce for producers, total for brokers',
  `throttle_time_ms` DOUBLE COMMENT 'Average time the broker throttled this client for exceeding its quota, in milliseconds (clients only)',
  `rebalance_count` DOUBLE COMMENT 'Consumer group rebalances since the previous reading (consumers only)',
  `under_replicated_partitions` DOUBLE COMMENT 'Partitions led by this broker with fewer in-sync replicas than configured (brokers only)',
  `offline_partitions` DOUBLE COMMENT 'Partitions with no active leader, as seen by this broker (brokers only)',
  `event_time` TIMESTAMP(3) COMMENT 'Wall-clock time the reading was produced',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
