"""The scripted run produces the metrics each incident needs, and the SQL matches the code."""

import re

from telemetry_intelligence import config
from telemetry_intelligence.components import BROKER, COMPONENTS, CONSUMER, FIRST_INCIDENT, minutes, render_seed_sql
from telemetry_intelligence.setup_tables import SEED_FILE, sql_files
from telemetry_intelligence.simulator import DEFAULT_END, DEFAULT_START, night

BY_ID = {component.component_id: component for component in COMPONENTS}


def run(seed: int = 42) -> dict[str, dict[int, dict]]:
    out: dict[str, dict[int, dict]] = {component_id: {} for component_id in BY_ID}
    for minute, readings in night(DEFAULT_START, DEFAULT_END, seed):
        for row in readings:
            out[row["component_id"]][minute] = row
    return out


def at(rows: dict[int, dict], clock: str, metric: str) -> float:
    return rows[minutes(clock)][metric]


def test_one_reading_per_component_per_minute():
    data = run()
    assert len(data) == 9
    assert all(len(rows) == minutes(DEFAULT_END) - minutes(DEFAULT_START) + 1 for rows in data.values())


def test_same_seed_same_readings():
    assert list(night("00:00", "00:30", 1)) == list(night("00:00", "00:30", 1))
    assert list(night("00:00", "00:30", 1)) != list(night("00:00", "00:30", 2))


def test_everything_is_healthy_before_the_first_incident():
    for rows in run().values():
        for minute, row in rows.items():
            if minute < FIRST_INCIDENT:
                assert row["consumer_lag"] < 500 and row["request_latency_ms"] < 30
                assert row["throttle_time_ms"] == row["rebalance_count"] == 0
                assert row["under_replicated_partitions"] == row["offline_partitions"] == 0


def test_payments_lag_climbs_past_its_slo_then_drains():
    rows = run()["payments-settlement"]
    slo = BY_ID["payments-settlement"].lag_slo
    assert at(rows, "01:59", "consumer_lag") < 500
    assert at(rows, "02:10", "consumer_lag") > slo
    assert at(rows, "03:00", "consumer_lag") < at(rows, "03:45", "consumer_lag")
    assert at(rows, "04:30", "consumer_lag") < 500
    assert all(row["request_latency_ms"] < 30 for row in rows.values())  # the brokers are fine: it is the consumer


def test_nightly_batch_lag_stays_inside_what_its_profile_calls_normal():
    rows = run()["nightly-reporting-batch"]
    peak = max(row["consumer_lag"] for row in rows.values())
    assert 1_000_000 < peak < 1_500_000 < BY_ID["nightly-reporting-batch"].lag_slo
    busy = [minute for minute, row in rows.items() if row["consumer_lag"] > 2000]
    assert minutes("01:30") <= min(busy) and max(busy) < minutes("02:30")


def test_fraud_scoring_rebalances_repeatedly_and_breaches_its_slo():
    rows = run()["fraud-scoring"]
    storm = [row for minute, row in rows.items() if minutes("03:00") <= minute < minutes("03:30")]
    assert sum(row["rebalance_count"] for row in storm) >= 10
    assert max(row["consumer_lag"] for row in storm) > BY_ID["fraud-scoring"].lag_slo
    assert sum(row["rebalance_count"] for row in rows.values()) == sum(row["rebalance_count"] for row in storm)


def test_clickstream_is_throttled_but_stays_under_the_slow_request_rule():
    rows = run()["clickstream-ingest"]
    surge = [row for minute, row in rows.items() if minutes("02:40") <= minute < minutes("03:10")]
    assert all(row["throttle_time_ms"] > 300 for row in surge)
    assert all(row["request_latency_ms"] < 500 for row in rows.values())


def test_orders_api_is_slow_without_being_throttled():
    rows = run()["orders-api"]
    assert at(rows, "03:50", "request_latency_ms") > 1000
    assert all(row["throttle_time_ms"] == 0 for row in rows.values())


def test_broker_2_goes_under_replicated_then_offline():
    rows = run()["broker-2"]
    assert at(rows, "03:45", "under_replicated_partitions") > 100 and at(rows, "03:45", "offline_partitions") == 0
    assert at(rows, "04:00", "offline_partitions") == 6
    assert at(rows, "04:25", "under_replicated_partitions") == 0


def test_broker_3_restart_is_inside_its_maintenance_window_and_never_offline():
    rows = run()["broker-3"]
    affected = [minute for minute, row in rows.items() if row["under_replicated_partitions"] > 0]
    assert minutes("01:15") <= min(affected) and max(affected) < minutes("01:45")
    assert all(row["offline_partitions"] == 0 for row in rows.values())
    assert "01:15-01:45" in BY_ID["broker-3"].expected_behaviour


def test_controls_stay_quiet():
    data = run()
    assert max(row["consumer_lag"] for row in data["inventory-sync"].values()) < 500
    assert max(row["request_latency_ms"] for row in data["broker-1"].values()) < 30


def test_metrics_that_do_not_apply_are_zero():
    for component_id, rows in run().items():
        kind = BY_ID[component_id].component_type
        for row in rows.values():
            if kind != CONSUMER:
                assert row["consumer_lag"] == row["rebalance_count"] == 0
            if kind != BROKER:
                assert row["under_replicated_partitions"] == row["offline_partitions"] == 0


def _columns(filename: str) -> list[str]:
    text = (config.SQL_DIR / filename).read_text(encoding="utf-8")
    return re.findall(r"^  `(\w+)` ", text, flags=re.MULTILINE)


def test_readings_have_exactly_the_table_columns():
    _, readings = next(night("00:00", "00:00", 42))
    assert [*readings[0], "event_time"] == _columns("01-source-kafka-metrics.sql")
    assert all(isinstance(v, float) for k, v in readings[0].items() if k not in ("component_id", "component_type", "cluster_clock"))


def test_seed_file_matches_the_profiles():
    assert (config.SQL_DIR / SEED_FILE).read_text(encoding="utf-8") == render_seed_sql()
    assert render_seed_sql().count("\n  ('") == len(COMPONENTS)
    assert len(_columns("02-source-component-profile.sql")) == 7


def test_sql_files_run_in_dependency_order():
    names = [name for name, _ in sql_files()]
    assert names == sorted(names) and names[-1] == SEED_FILE
    assert all(not sql.endswith(";") for _, sql in sql_files())
