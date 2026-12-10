"""Thread-safe in-memory picture of the Kafka components, for the dashboard.

One `ClusterState` is shared by the feed thread (the Kafka consumer or the mock), which writes to
it, and the websocket loop, which reads `snapshot()`. Every access takes one lock; the writers are tiny.

The two pipeline panels unlock on their first record: `metric_features`/`metric_signals` do not
exist until `uv run pipeline` has run, and `incident_actions` has nothing until the agent answers.

`connection_error` carries the reason the feed is not flowing, so `live: false` never comes
without a cause someone can read.
"""

from __future__ import annotations

import threading
import time
from collections import deque

HISTORY = 150  # readings kept per component for the sparkline: 2.5 hours on the cluster
MAX_SIGNALS = 40
MAX_ACTIONS = 50
DECISIONS = ("IGNORE", "NOTIFY_APP_TEAM", "PAGE_PLATFORM")
PROFILE_FIELDS = ("component_type", "owner_team", "slack_channel", "criticality", "lag_slo", "expected_behaviour")
TYPE_ORDER = {"CONSUMER": 0, "PRODUCER": 1, "BROKER": 2}


def headline(record: dict) -> float | None:
    """The one number a component is watched by: lag for a consumer, request latency otherwise.

    The same choice pipeline/01 makes for the anomaly detector.
    """
    value = record.get("consumer_lag") if record.get("component_type") == "CONSUMER" else record.get("request_latency_ms")
    return None if value is None else float(value)


class ClusterState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._profiles: dict[str, dict] = {}
        self._readings: dict[str, dict] = {}
        self._history: dict[str, deque[float]] = {}
        self._features: dict[str, dict] = {}
        self._signals: deque[dict] = deque(maxlen=MAX_SIGNALS)
        self._actions: deque[dict] = deque(maxlen=MAX_ACTIONS)
        self._latest_action: dict[str, dict] = {}
        self._tally = dict.fromkeys(DECISIONS, 0)
        self._clock = ""
        self.seen_detection = False
        self.seen_actions = False
        self._last_msg_ts = 0.0
        self._connection_error: dict | None = None

    # --- errors -------------------------------------------------------------

    def record_error(self, code: str, detail: str) -> None:
        with self._lock:
            self._connection_error = {"code": code, "detail": detail, "ts": time.time()}

    def clear_error(self) -> None:
        """Records are arriving again, so drop the published error."""
        with self._lock:
            self._connection_error = None

    # --- writers, one per topic ----------------------------------------------

    def update_profile(self, record: dict) -> None:
        component = record.get("component_id")
        if not component:
            return
        with self._lock:
            self._profiles[component] = {field: record.get(field) for field in PROFILE_FIELDS}
            self._last_msg_ts = time.time()

    def update_reading(self, record: dict) -> None:
        component = record.get("component_id")
        if not component:
            return
        with self._lock:
            self._readings[component] = record
            value = headline(record)
            if value is not None:
                self._history.setdefault(component, deque(maxlen=HISTORY)).append(value)
            if record.get("cluster_clock"):
                self._clock = record["cluster_clock"]
            self._last_msg_ts = time.time()

    def update_features(self, record: dict) -> None:
        component = record.get("component_id")
        if not component:
            return
        with self._lock:
            self._features[component] = record
            self.seen_detection = True
            self._last_msg_ts = time.time()

    def add_signal(self, record: dict) -> None:
        component = record.get("component_id")
        with self._lock:
            self._signals.append(record)
            # A signal carries the profile, so the cards fill in even if the profile topic cannot be read.
            if component and component not in self._profiles and record.get("owner_team"):
                self._profiles[component] = {field: record.get(field) for field in PROFILE_FIELDS}
            self.seen_detection = True
            self._last_msg_ts = time.time()

    def add_action(self, record: dict) -> None:
        component = record.get("component_id")
        decision = record.get("decision")
        with self._lock:
            self._actions.append(record)
            if component:
                self._latest_action[component] = record
            if decision in self._tally:
                self._tally[decision] += 1
            self.seen_actions = True
            self._last_msg_ts = time.time()

    # --- reader -------------------------------------------------------------

    def _type_of(self, component: str) -> str:
        return (self._profiles.get(component) or {}).get("component_type") or (self._readings.get(component) or {}).get(
            "component_type", ""
        )

    def snapshot(self) -> dict:
        """A JSON-serializable view (serialize with default=str: Avro timestamps are datetimes)."""
        with self._lock:
            ids = sorted(
                set(self._profiles) | set(self._readings), key=lambda c: (TYPE_ORDER.get(self._type_of(c), 9), c)
            )
            components = [
                {
                    "component_id": component,
                    "component_type": self._type_of(component),
                    "profile": self._profiles.get(component),
                    "reading": self._readings.get(component),
                    "history": list(self._history.get(component, ())),
                    "features": self._features.get(component),
                    "latest_action": self._latest_action.get(component),
                }
                for component in ids
            ]
            return {
                "cluster_clock": self._clock,
                "components": components,
                "signals": list(reversed(self._signals)),
                "actions": list(reversed(self._actions)),
                "tally": dict(self._tally),
                "reveal": {"detection": self.seen_detection, "actions": self.seen_actions},
                "live": (time.time() - self._last_msg_ts) < 10 if self._last_msg_ts else False,
                "connection_error": self._connection_error,
                "ts": time.time(),
            }
