"""The dashboard state and its offline mock feed (no network)."""

import json
import re
from collections import Counter, defaultdict

from telemetry_intelligence import config
from telemetry_intelligence.components import COMPONENTS
from telemetry_intelligence.dashboard.mock import events_for_run, profile_record
from telemetry_intelligence.dashboard.state import DECISIONS, ClusterState, headline
from telemetry_intelligence.pipeline import PIPELINE_DIR


def events() -> dict[str, list[dict]]:
    out = defaultdict(list)
    for _, kind, record in events_for_run():
        out[kind].append(record)
    return out


EVENTS = events()


def table_columns(filename: str) -> set[str]:
    return set(re.findall(r"^  `(\w+)` ", (config.SQL_DIR / filename).read_text(encoding="utf-8"), flags=re.MULTILINE))


def selected(prefix: str) -> set[str]:
    (path,) = PIPELINE_DIR.glob(f"{prefix}-*.sql")
    text = path.read_text(encoding="utf-8")
    final = text[text.rindex("\nSELECT") : text.rindex("\nFROM")]
    names = set()
    for part in re.split(r",\n(?=  \S)", final.replace("\nSELECT", "")):
        part = part.strip()
        names.add(re.split(r"\bAS\s+", part)[-1].strip("` \n") if " AS " in part else part.split(".")[-1].strip("` \n"))
    return names


def test_mock_records_have_exactly_the_columns_of_the_real_tables():
    assert set(EVENTS["reading"][0]) | {"event_time"} == table_columns("01-source-kafka-metrics.sql")
    assert set(EVENTS["profile"][0]) == table_columns("02-source-component-profile.sql")
    assert set(EVENTS["features"][0]) == selected("01")
    assert set(EVENTS["signal"][0]) == selected("02")
    assert set(EVENTS["action"][0]) == selected("05")


def test_mock_decisions_follow_the_incident_script():
    decided = defaultdict(Counter)
    for action in EVENTS["action"]:
        decided[action["component_id"]][action["decision"]] += 1
    for component in COMPONENTS:
        seen = decided[component.component_id]
        if component.expected_decision == "no signals":
            assert not seen, component.component_id
        else:
            assert seen.most_common(1)[0][0] == component.expected_decision, (component.component_id, seen)
    assert set(decided["nightly-reporting-batch"]) == {"IGNORE"}
    assert set(decided["broker-3"]) == {"IGNORE"}
    assert set(decided["broker-2"]) == {"PAGE_PLATFORM"}


def test_every_signal_gets_one_decision_with_a_message_when_someone_must_act():
    assert len(EVENTS["action"]) == len(EVENTS["signal"]) > 10
    for action in EVENTS["action"]:
        assert action["decision"] in DECISIONS
        acts = action["decision"] != "IGNORE"
        assert bool(action["team_message"]) == acts and bool(action["recommended_action"]) == acts
        assert len(action["team_message"] or "") <= 280


def test_headline_is_lag_for_consumers_and_latency_otherwise():
    assert headline({"component_type": "CONSUMER", "consumer_lag": 9.0, "request_latency_ms": 3.0}) == 9.0
    assert headline({"component_type": "BROKER", "consumer_lag": 0.0, "request_latency_ms": 3.0}) == 3.0
    assert headline({"component_type": "PRODUCER"}) is None


def test_state_snapshot_orders_components_and_serializes():
    state = ClusterState()
    assert state.snapshot()["live"] is False and state.snapshot()["components"] == []
    for kind, write in (
        ("profile", state.update_profile),
        ("reading", state.update_reading),
        ("features", state.update_features),
        ("signal", state.add_signal),
        ("action", state.add_action),
    ):
        for record in EVENTS[kind]:
            write(record)
    snap = state.snapshot()
    json.dumps(snap, default=str)
    assert [c["component_type"] for c in snap["components"]] == ["CONSUMER"] * 4 + ["PRODUCER"] * 2 + ["BROKER"] * 3
    assert snap["live"] and snap["reveal"] == {"detection": True, "actions": True}
    assert sum(snap["tally"].values()) == len(EVENTS["action"])
    assert snap["actions"][0] == EVENTS["action"][-1]  # newest first
    by_id = {c["component_id"]: c for c in snap["components"]}
    assert by_id["broker-2"]["latest_action"]["decision"] == "PAGE_PLATFORM"
    assert by_id["inventory-sync"]["latest_action"] is None
    assert len(by_id["nightly-reporting-batch"]["history"]) == 150  # capped, newest kept


def test_panels_stay_locked_until_the_pipeline_produces_data():
    state = ClusterState()
    state.update_profile(profile_record(COMPONENTS[0]))
    state.update_reading(EVENTS["reading"][0])
    assert state.snapshot()["reveal"] == {"detection": False, "actions": False}
    state.update_features(EVENTS["features"][0])
    assert state.snapshot()["reveal"] == {"detection": True, "actions": False}


def test_a_signal_fills_in_a_profile_the_profile_topic_did_not_deliver():
    state = ClusterState()
    state.add_signal(EVENTS["signal"][0])
    (component,) = state.snapshot()["components"]
    assert component["profile"]["owner_team"] == EVENTS["signal"][0]["owner_team"]


def test_errors_are_published_and_cleared():
    state = ClusterState()
    state.record_error("X", "why")
    assert state.snapshot()["connection_error"]["detail"] == "why"
    state.clear_error()
    assert state.snapshot()["connection_error"] is None
