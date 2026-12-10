# Telemetry Intelligence

A real-time agent that watches Kafka client and broker metrics and decides what each anomaly means:
expected behaviour, a problem for the application team, or a platform incident.

Built on Confluent Cloud with **Flink SQL**, a **Streaming Agent** and **Lightning Tables**.

## The idea

Most unusual Kafka metrics are normal for the component that produced them. A nightly batch consumer
a million records behind at 02:00 is fine; a payments consumer 10,000 behind is not. A broker with
under-replicated partitions during its maintenance window is fine; at any other time it is an
incident. A fixed threshold alerts on all of them. Telemetry Intelligence checks each anomaly
against what that component is expected to do and only escalates the real problems, to the right team.

| Decision | When |
|---|---|
| `IGNORE` | Expected for this component: a batch window, a maintenance window, a harmless spike |
| `NOTIFY_APP_TEAM` | The client is the problem: a consumer falling behind its SLO, a rebalance storm, a producer over its quota |
| `PAGE_PLATFORM` | The platform is the problem: offline or under-replicated partitions, slow requests that are not throttling |

Every decision comes with a diagnosis, a first action, and a message for the owning team's channel.

## How it works

```
metrics-sim ──► kafka_metrics ──► metric_features ──► metric_signals ──► telemetry_agent ──► incident_actions
                (9 readings/s)    5 s windows,        windows worth      streaming agent     IGNORE /
                                  ML spike +          judging, joined    (AI_RUN_AGENT)      NOTIFY_APP_TEAM /
                                  6 rules             with the profile                       PAGE_PLATFORM
                                                           ▲
                                           component_profile (upsert, Lightning Table)
```

**Flink detects, the agent judges.**

1. **`metric_features`**: Flink groups each component's readings into 5-second windows and flags a
   *spike* with `ML_DETECT_ANOMALIES` (on consumer lag for consumers, request latency for producers
   and brokers), plus six rules: high lag, throttling, slow requests, rebalancing, under-replicated
   partitions and offline partitions.
2. **`metric_signals`**: only the flagged windows go on, each joined to its component profile
   (owner, criticality, lag SLO, expected behaviour such as batch and maintenance windows).
3. **`telemetry_agent`**: a Streaming Agent on Claude hosted in Confluent reads each signal and
   decides. `incident_actions` holds its decision, diagnosis, recommended action and team message.
4. **Lightning Tables** on `component_profile` and `incident_actions` serve the current state to
   apps and, through the Real-Time Context Engine, to AI agents such as Claude Code.

## What you need

- A **Confluent Cloud account** with a payment method. To create a new environment your user needs
  OrganizationAdmin; to deploy into an environment you already have, EnvironmentAdmin on it is enough.
- Your organization must be able to use **Confluent-hosted models** and **Streaming Agents** (Open Preview).
- **Git, [uv](https://docs.astral.sh/uv/), [Terraform](https://developer.hashicorp.com/terraform/install)
  and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html)**.

You do not create or paste any API keys.

## Step-by-step guide

Run every command from the repo folder.

### Step 1: Get the code

```bash
git clone https://github.com/paras7865-oss/confluent-streamhouse-telemetry-intelligence.git
cd confluent-streamhouse-telemetry-intelligence
```

### Step 2: Sign in and deploy

```bash
confluent login
uv run deploy                             # or: uv run deploy --environment env-xxxxx
```

Answer `y`. Deploy takes about 10 minutes: it creates one Cloud API key from your login, runs
Terraform (`terraform/core`) for the cluster, Flink pool and keys, writes them to `.env`, then
creates `kafka_metrics` and `component_profile` and seeds nine component profiles.

**You should see** `Telemetry Intelligence is deployed`, with the **catalog** and **database** to
use in the Flink SQL workspace.

> [!WARNING]
> The deployment costs money while it exists. Run `uv run destroy` when you are done.

### Step 3: Build the pipeline

```bash
uv run pipeline
```

It submits the five files in [`pipeline/`](pipeline) in order. **You should see** five lines
starting with `ok`, three of them `RUNNING`.

### Step 4: Open the dashboard

In a **second terminal**:

```bash
uv run dashboard
```

It opens http://localhost:8003: one card per component, the signals Flink raised, and the agent's
decisions with the message it would post to the owning team. The cards fill in when the metrics
start; the two lower panels unlock when the pipeline produces data. A card keeps showing the last
decision made about its component. If the port is taken, add `--port 8010`.

### Step 5: Start the metrics

In a **third terminal**:

```bash
uv run metrics-sim
```

One real second is one minute on the cluster: 00:00 to 04:40 in 4 minutes 40 seconds. The first 80
seconds are quiet on purpose, while the anomaly detector learns each component's normal.

| Cluster time | Component | What happens | Expected decision |
|---|---|---|---|
| 01:20-01:35 | `broker-3` | Planned rolling restart, inside its maintenance window | `IGNORE` |
| 01:40-02:30 | `nightly-reporting-batch` | Nightly batch: 1.2 million records of lag, on schedule | `IGNORE` |
| 02:00-03:50 | `payments-settlement` | Consumer stops keeping up; lag passes its 5,000 SLO and keeps climbing | `NOTIFY_APP_TEAM` |
| 02:40-03:10 | `clickstream-ingest` | Producer over its quota, throttled about 400 ms | `NOTIFY_APP_TEAM` |
| 03:00-03:30 | `fraud-scoring` | Rebalance storm; lag saws up to 15,000 | `NOTIFY_APP_TEAM` |
| 03:40-04:20 | `broker-2` | Broker fails: 120 under-replicated, then 6 offline partitions | `PAGE_PLATFORM` |
| 03:40-04:20 | `orders-api` | Produce latency 1.5 s with no throttling | `PAGE_PLATFORM` |
| all run | `inventory-sync`, `broker-1` | Healthy controls | nothing to judge |

### Step 6: Check the data in Flink SQL

Open the [Flink SQL workspace](https://confluent.cloud/go/flink), select your environment, and set
the catalog and database from Step 2. Stop each `SELECT` when you are done with it.

```sql
-- What Flink flagged
SELECT component_id, cluster_clock, signals, avg_consumer_lag, avg_request_latency_ms
FROM `metric_signals`;
```

```sql
-- What the agent decided, and why
SELECT component_id, cluster_clock, signals, decision, diagnosis, recommended_action, team_message
FROM `incident_actions`
WHERE decision <> 'IGNORE';
```

### Step 7: Enable Lightning Tables and ask Claude

In the Console, open [Topics](https://confluent.cloud/go/topics), select your environment and
cluster, and click **+ Enable** in the **Lightning Tables** column for `component_profile` and
`incident_actions` (and optionally `metric_signals`). Wait for **Lightning Table is enabled**. Then:

```bash
uv run setup-rtce --check    # tests the connection and lists the queryable topics
uv run setup-rtce            # registers the MCP server with Claude Code
claude                       # start Claude Code in this folder
```

Run `/mcp`, check `telemetry-intel-rtce` is connected, and ask:

```text
Which Kafka components did the agent escalate, to which team, and why?
```

```text
You are the platform on-call lead. Using only live data, write the incident summary
for the last hour: what broke, who was told, and what is still open.
```

### Step 8: Run it again, or tear it down

Stop `metrics-sim` and the dashboard with Ctrl-C first.

```bash
uv run pipeline --reset     # fresh pipeline; then run metrics-sim again
uv run destroy              # remove everything deploy created
```

## Try it without a Confluent account

```bash
uv run dashboard --mock              # the dashboard on a built-in offline feed
uv run metrics-sim --dry-run --fast  # print the readings
uv run pipeline --dry-run            # print the pipeline SQL
```

## Commands

| Command | What it does |
|---|---|
| `uv run deploy` | Builds everything from your Confluent login. Safe to run again. `--environment env-xxxxx` uses an existing environment; `--region` picks another AWS region. |
| `uv run destroy` | Deletes what deploy created and the local `.env`. An existing environment is kept. |
| `uv run setup-tables` | Creates the two source tables and seeds the profiles. Deploy runs it. `--drop` drops them first. |
| `uv run pipeline` | Submits `pipeline/*.sql` in order. `--reset` rebuilds, `--drop` removes. `--dry-run` prints the SQL. |
| `uv run metrics-sim` | Streams one run. `--loop` replays it, `--seed 7` changes the noise, `--dry-run --fast` prints the readings. |
| `uv run dashboard` | Live dashboard at http://localhost:8003. `--mock` runs it offline with no keys, `--port` changes the port. |
| `uv run setup-rtce` | Connects Claude Code to your Lightning Tables. `--check` only tests, `--remove` unregisters. |
| `uv run pytest` | Checks the incident script and that the SQL, the code and the dashboard agree. |

## Troubleshooting

- **`uv run pipeline` says a table already exists.** Use `uv run pipeline --reset`.
- **No spikes when incidents start.** The detector needs a quiet minute first. Run
  `uv run pipeline --reset`, then start `uv run metrics-sim` from its default 00:00.
- **`metric_signals` is empty but `metric_features` has flagged rows.** Check
  `SELECT * FROM component_profile` returns nine rows; if not, run `uv run setup-tables`.
- **`decision` is NULL in `incident_actions`.** Look at `raw_response` and `agent_status` in the
  same row. An empty response usually means Confluent-hosted models or Streaming Agents are not
  enabled for your organization.
- **The dashboard stays empty.** The reason is printed in its terminal and served at
  http://localhost:8003/healthz.
- **Statements stopped after a few hours.** In an existing environment they run as you and stop
  after 4 hours. Run `uv run pipeline --reset`.

## Data model

`kafka_metrics` (append, Avro): one row per component per reading, nine rows a second. Every row
has every metric; the ones that do not apply to a component type are 0.

| Column | Meaning |
|---|---|
| `component_id`, `component_type` | A consumer group, producer client or broker |
| `cluster_clock` | Time of day on the cluster, `HH:mm`. The agent compares it with batch and maintenance windows. |
| `consumer_lag` | Records the group is behind (consumers) |
| `records_per_sec` | Throughput |
| `request_latency_ms` | p99 request latency |
| `throttle_time_ms` | Quota throttling per request (clients) |
| `rebalance_count` | Group rebalances since the previous reading (consumers) |
| `under_replicated_partitions`, `offline_partitions` | Replication health (brokers) |
| `event_time` | Real wall-clock time, with a 5-second watermark. Flink windows on this. |

`component_profile` (upsert by `component_id`, Avro): `component_type`, `owner_team`,
`slack_channel`, `criticality`, `lag_slo` and `expected_behaviour`.

The components and their incidents are defined once, in `telemetry_intelligence/components.py`.
After editing a profile there, run `uv run setup-tables --write-seed`.
