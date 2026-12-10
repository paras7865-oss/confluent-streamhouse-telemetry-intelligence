"""The pipeline SQL stays consistent with the tables it reads and with itself."""

import re

from telemetry_intelligence import config
from telemetry_intelligence.components import COMPONENTS, FIRST_INCIDENT, minutes
from telemetry_intelligence.pipeline import DROPS, PIPELINE_DIR, pipeline_files
from telemetry_intelligence.simulator import DEFAULT_START, WINDOW_SEC


def sql(prefix: str) -> str:
    (path,) = PIPELINE_DIR.glob(f"{prefix}-*.sql")
    return path.read_text(encoding="utf-8")


def table_columns(filename: str) -> set[str]:
    return set(re.findall(r"^  `(\w+)` ", (config.SQL_DIR / filename).read_text(encoding="utf-8"), flags=re.MULTILINE))


def selected(text: str) -> set[str]:
    """Output column names of the final SELECT of a CREATE TABLE AS."""
    final = text[text.rindex("\nSELECT") : text.rindex("\nFROM")]
    names = set()
    for part in re.split(r",\n(?=  \S)", final.replace("\nSELECT", "")):
        part = part.strip()
        names.add(re.split(r"\bAS\s+", part)[-1].strip("` \n") if " AS " in part else part.split(".")[-1].strip("` \n"))
    return names


def test_five_statements_in_order_each_one_statement():
    names = [name for name, _ in pipeline_files()]
    assert [n.split("pipeline-")[1][:2] for n in names] == ["01", "02", "03", "04", "05"]
    assert all(re.fullmatch(r"[a-z0-9-]+", name) for name in names)
    assert all(not statement.endswith(";") for _, statement in pipeline_files())
    assert all(len(re.findall(r"^CREATE ", statement, flags=re.MULTILINE)) == 1 for _, statement in pipeline_files())


def test_features_read_only_columns_the_metrics_have():
    text = sql("01")
    windowed = text[text.index("WITH windowed AS") : text.index("scored AS")]
    used = set(re.findall(r"(?:AVG|MAX|SUM)\((\w+)\)", windowed)) | {"component_id", "event_time"}
    assert used <= table_columns("01-source-kafka-metrics.sql")
    assert table_columns("01-source-kafka-metrics.sql") - used == set()  # every metric is used


def test_signals_read_only_columns_features_and_profiles_have():
    text = sql("02")
    assert set(re.findall(r"\bf\.(\w+)", text)) <= selected(sql("01"))
    assert set(re.findall(r"\bp\.(\w+)", text)) <= table_columns("02-source-component-profile.sql")


def test_every_detection_flag_can_raise_a_signal():
    flags = {name for name in selected(sql("01")) if name.startswith(("is_", "has_"))}
    assert len(flags) == 7
    where = sql("02")[sql("02").index("\nWHERE") :]
    assert flags == set(re.findall(r"\bf\.((?:is|has)_\w+)", where))


def test_actions_read_only_columns_signals_have():
    assert set(re.findall(r"\bs\.(\w+)", sql("05"))) <= selected(sql("02"))


def test_agent_and_model_names_line_up():
    assert "CREATE MODEL IF NOT EXISTS `telemetry_llm`" in sql("03")
    assert "USING MODEL `telemetry_llm`" in sql("04")
    assert "CREATE AGENT IF NOT EXISTS `telemetry_agent`" in sql("04")
    assert "'telemetry_agent'," in sql("05")


def test_agent_prompt_has_no_unescaped_quote_and_names_every_decision_and_signal():
    text = sql("04")
    prompt = text[text.index("USING PROMPT '") + len("USING PROMPT '") : text.rindex("'\nWITH")]
    assert "'" not in prompt
    decisions = {c.expected_decision for c in COMPONENTS} - {"no signals"}
    assert decisions == {"IGNORE", "NOTIFY_APP_TEAM", "PAGE_PLATFORM"}
    assert all(decision in prompt for decision in decisions)
    for signal in re.findall(r"THEN '([A-Z_]+)'", sql("02")):
        assert signal in prompt, signal
    for label in ("Decision", "Diagnosis", "Action", "Team Message"):
        assert f"{label}:" in prompt and f"{label}:" in sql("05")


def test_every_object_the_pipeline_creates_is_dropped():
    created = set(re.findall(r"CREATE (?:TABLE|MODEL IF NOT EXISTS|AGENT IF NOT EXISTS) `(\w+)`", "".join(s for _, s in pipeline_files())))
    assert created == {drop.split("`")[1] for drop in DROPS}


def test_the_run_starts_early_enough_to_train_the_detector():
    training_windows = int(re.search(r"'minTrainingSize' VALUE (\d+)", sql("01")).group(1))
    quiet_windows = (FIRST_INCIDENT - minutes(DEFAULT_START)) // WINDOW_SEC  # one cluster minute per second
    assert quiet_windows > training_windows
