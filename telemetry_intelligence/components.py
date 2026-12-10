"""The nine simulated Kafka components: their profile, and what happens to each one during the run.

Single source of truth for both sides of the demo: `sql/03-seed-component-profile.sql` is rendered
from the profiles here (`render_seed_sql`, kept identical by tests/test_scenarios.py), and the
simulator plays `incidents`. The scenario lives in the gap between the two: what is normal for a
component (the profile) against what it does in this run (the metrics).
"""

from __future__ import annotations

from dataclasses import dataclass

CONSUMER, PRODUCER, BROKER = "CONSUMER", "PRODUCER", "BROKER"

# Incident kinds the simulator knows how to play.
LAG_RAMP = "lag_ramp"  # a consumer stops keeping up: lag climbs by `size` records a minute
BATCH = "batch"  # a backlog of `size` records lands at once and is worked off by the end
REBALANCE_STORM = "rebalance_storm"  # the group keeps rebalancing; lag saws up to `size`
THROTTLE = "throttle"  # a producer exceeds its quota: throttled `size` ms per request
SLOW_REQUESTS = "slow_requests"  # request latency rises to `size` ms
DEGRADED = "degraded"  # a broker falls over: `size` under-replicated partitions, then offline ones
RESTART = "restart"  # a planned rolling restart: `size` under-replicated partitions, briefly


def minutes(clock: str) -> int:
    """'02:45' -> 165 minutes after midnight."""
    hours, mins = clock.split(":")
    return int(hours) * 60 + int(mins)


def clock(minute: int) -> str:
    """165 -> '02:45'."""
    return f"{(minute // 60) % 24:02d}:{minute % 60:02d}"


@dataclass(frozen=True)
class Incident:
    kind: str
    start: str  # HH:mm on the cluster clock
    end: str  # up to, not including
    size: float

    def active(self, minute: int) -> bool:
        return minutes(self.start) <= minute < minutes(self.end)


@dataclass(frozen=True)
class Component:
    component_id: str
    component_type: str
    owner_team: str
    slack_channel: str
    criticality: str
    lag_slo: int
    expected_behaviour: str
    scenario: str
    expected_decision: str
    incidents: tuple[Incident, ...] = ()


COMPONENTS: tuple[Component, ...] = (
    Component(
        component_id="payments-settlement",
        component_type=CONSUMER,
        owner_team="payments-eng",
        slack_channel="#payments-oncall",
        criticality="tier-1",
        lag_slo=5000,
        expected_behaviour="Steady consumer, lag normally under 500. No batch windows.",
        scenario="Stops keeping up at 02:00: lag climbs 1,500 a minute until a fix at 03:50",
        expected_decision="NOTIFY_APP_TEAM",
        incidents=(Incident(LAG_RAMP, "02:00", "03:50", 1500),),
    ),
    Component(
        component_id="nightly-reporting-batch",
        component_type=CONSUMER,
        owner_team="analytics-eng",
        slack_channel="#analytics-data",
        criticality="tier-3",
        lag_slo=2000000,
        expected_behaviour="Nightly batch load 01:30-02:30: lag up to 1,500,000 during it is normal and drains by 02:45.",
        scenario="Nightly batch 01:40-02:30: 1.2 million records of lag, worked off on schedule",
        expected_decision="IGNORE",
        incidents=(Incident(BATCH, "01:40", "02:30", 1200000),),
    ),
    Component(
        component_id="fraud-scoring",
        component_type=CONSUMER,
        owner_team="risk-eng",
        slack_channel="#risk-oncall",
        criticality="tier-1",
        lag_slo=10000,
        expected_behaviour="Steady consumer with 6 members, lag normally under 500. Rebalances only on deploys, which happen 10:00-16:00.",
        scenario="Rebalance storm 03:00-03:30: the group keeps rebalancing and lag saws up to 15,000",
        expected_decision="NOTIFY_APP_TEAM",
        incidents=(Incident(REBALANCE_STORM, "03:00", "03:30", 15000),),
    ),
    Component(
        component_id="inventory-sync",
        component_type=CONSUMER,
        owner_team="supply-chain-eng",
        slack_channel="#supply-chain-alerts",
        criticality="tier-2",
        lag_slo=20000,
        expected_behaviour="Steady consumer, lag normally under 500.",
        scenario="Quiet control consumer",
        expected_decision="no signals",
    ),
    Component(
        component_id="clickstream-ingest",
        component_type=PRODUCER,
        owner_team="web-analytics",
        slack_channel="#web-analytics",
        criticality="tier-2",
        lag_slo=0,
        expected_behaviour="Produce quota 5 MB/s. Normally well under quota with no throttling.",
        scenario="Traffic surge 02:40-03:10 pushes it past its quota: throttled about 400 ms per request",
        expected_decision="NOTIFY_APP_TEAM",
        incidents=(Incident(THROTTLE, "02:40", "03:10", 400),),
    ),
    Component(
        component_id="orders-api",
        component_type=PRODUCER,
        owner_team="checkout-eng",
        slack_channel="#checkout-oncall",
        criticality="tier-1",
        lag_slo=0,
        expected_behaviour="Produce quota 20 MB/s, never throttled. p99 produce latency normally under 20 ms.",
        scenario="Produce latency jumps to about 1.5 s at 03:40-04:20 with no throttling: the brokers, not the client",
        expected_decision="PAGE_PLATFORM",
        incidents=(Incident(SLOW_REQUESTS, "03:40", "04:20", 1500),),
    ),
    Component(
        component_id="broker-1",
        component_type=BROKER,
        owner_team="kafka-platform",
        slack_channel="#kafka-platform-oncall",
        criticality="tier-1",
        lag_slo=0,
        expected_behaviour="No maintenance planned. Under-replicated and offline partitions should be 0.",
        scenario="Healthy control broker",
        expected_decision="no signals",
    ),
    Component(
        component_id="broker-2",
        component_type=BROKER,
        owner_team="kafka-platform",
        slack_channel="#kafka-platform-oncall",
        criticality="tier-1",
        lag_slo=0,
        expected_behaviour="No maintenance planned. Under-replicated and offline partitions should be 0.",
        scenario="Falls over 03:40-04:20: 120 under-replicated partitions, then 6 offline",
        expected_decision="PAGE_PLATFORM",
        incidents=(Incident(DEGRADED, "03:40", "04:20", 120),),
    ),
    Component(
        component_id="broker-3",
        component_type=BROKER,
        owner_team="kafka-platform",
        slack_channel="#kafka-platform-oncall",
        criticality="tier-1",
        lag_slo=0,
        expected_behaviour="Planned rolling restart in the maintenance window 01:15-01:45: brief under-replication during it is expected.",
        scenario="Planned rolling restart 01:20-01:35: about 40 under-replicated partitions, inside the maintenance window",
        expected_decision="IGNORE",
        incidents=(Incident(RESTART, "01:20", "01:35", 40),),
    ),
)

FIRST_INCIDENT = min(minutes(i.start) for c in COMPONENTS for i in c.incidents)


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def render_seed_sql() -> str:
    """The bounded INSERT that seeds `component_profile`. Safe to run again: the table is upsert."""
    rows = ",\n".join(
        f"  ({_sql_str(c.component_id)}, {_sql_str(c.component_type)}, {_sql_str(c.owner_team)}, "
        f"{_sql_str(c.slack_channel)}, {_sql_str(c.criticality)}, {c.lag_slo}, {_sql_str(c.expected_behaviour)})"
        for c in COMPONENTS
    )
    return (
        "-- The component profiles. Rendered from telemetry_intelligence/components.py: edit the profiles\n"
        "-- there, then run `uv run setup-tables --write-seed`. Running this again is harmless (upsert by component_id).\n"
        "INSERT INTO `component_profile` VALUES\n" + rows + ";\n"
    )
