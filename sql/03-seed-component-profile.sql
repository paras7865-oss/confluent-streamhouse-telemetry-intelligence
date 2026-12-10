-- The component profiles. Rendered from telemetry_intelligence/components.py: edit the profiles
-- there, then run `uv run setup-tables --write-seed`. Running this again is harmless (upsert by component_id).
INSERT INTO `component_profile` VALUES
  ('payments-settlement', 'CONSUMER', 'payments-eng', '#payments-oncall', 'tier-1', 5000, 'Steady consumer, lag normally under 500. No batch windows.'),
  ('nightly-reporting-batch', 'CONSUMER', 'analytics-eng', '#analytics-data', 'tier-3', 2000000, 'Nightly batch load 01:30-02:30: lag up to 1,500,000 during it is normal and drains by 02:45.'),
  ('fraud-scoring', 'CONSUMER', 'risk-eng', '#risk-oncall', 'tier-1', 10000, 'Steady consumer with 6 members, lag normally under 500. Rebalances only on deploys, which happen 10:00-16:00.'),
  ('inventory-sync', 'CONSUMER', 'supply-chain-eng', '#supply-chain-alerts', 'tier-2', 20000, 'Steady consumer, lag normally under 500.'),
  ('clickstream-ingest', 'PRODUCER', 'web-analytics', '#web-analytics', 'tier-2', 0, 'Produce quota 5 MB/s. Normally well under quota with no throttling.'),
  ('orders-api', 'PRODUCER', 'checkout-eng', '#checkout-oncall', 'tier-1', 0, 'Produce quota 20 MB/s, never throttled. p99 produce latency normally under 20 ms.'),
  ('broker-1', 'BROKER', 'kafka-platform', '#kafka-platform-oncall', 'tier-1', 0, 'No maintenance planned. Under-replicated and offline partitions should be 0.'),
  ('broker-2', 'BROKER', 'kafka-platform', '#kafka-platform-oncall', 'tier-1', 0, 'No maintenance planned. Under-replicated and offline partitions should be 0.'),
  ('broker-3', 'BROKER', 'kafka-platform', '#kafka-platform-oncall', 'tier-1', 0, 'Planned rolling restart in the maintenance window 01:15-01:45: brief under-replication during it is expected.');
