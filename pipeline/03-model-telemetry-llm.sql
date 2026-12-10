-- Step 3: the model. Claude hosted in Confluent (Flink Native Inference): no connection, no key.
CREATE MODEL IF NOT EXISTS `telemetry_llm`
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.params.max_tokens' = '2000'
);
