"""Offline feed for the dashboard (`uv run dashboard --mock`): no Kafka, no keys.

It plays the real simulated run (`simulator.night`) and stands in for the pipeline with plain
Python that follows the same rules as `pipeline/01` and `pipeline/02`: 5-reading windows, a spike
when the headline metric jumps to more than half again the last window, the six rule flags, standing conditions
checked every 15 minutes. The "agent" is a rule that follows the priority order in `pipeline/04`,
so the decisions match the incident table in the README.

`events_for_run` is a pure generator, which is what the tests drive.
"""

from __future__ import annotations

import time
from collections.abc import Iterator

from telemetry_intelligence import components as c
from telemetry_intelligence.components import COMPONENTS, Component, clock, minutes
from telemetry_intelligence.dashboard.state import ClusterState, headline
from telemetry_intelligence.simulator import DEFAULT_END, DEFAULT_START, WINDOW_SEC, night

SECONDS_PER_MINUTE = 1.0
PAUSE_BETWEEN_RUNS_SEC = 5
TRAINING_WINDOWS = 12  # like the real detector, say nothing for a component's first windows
SPIKE_JUMP = {c.CONSUMER: 1500.0, c.PRODUCER: 100.0, c.BROKER: 100.0}  # lag records, or latency ms
STANDING_CHECK_MINUTES = 15
AGENT_DELAY_MINUTES = 3  # the real agent takes a few seconds per decision

BY_ID = {component.component_id: component for component in COMPONENTS}
PROFILE_COLUMNS = ("owner_team", "slack_channel", "criticality", "lag_slo", "expected_behaviour")


def profile_record(component: Component) -> dict:
    return {
        "component_id": component.component_id,
        "component_type": component.component_type,
        **{column: getattr(component, column) for column in PROFILE_COLUMNS},
    }


def _in(component: Component, kind: str, minute: int) -> bool:
    return any(i.kind == kind and i.active(minute) for i in component.incidents)


def decide(component: Component, signal: dict, minute: int) -> dict:
    """Stand in for telemetry_agent: the same priority order as its prompt."""
    names = set(signal["signals"].split(", "))
    cid, lag, latency = component.component_id, signal["avg_consumer_lag"], signal["avg_request_latency_ms"]
    action = message = None
    if "OFFLINE_PARTITIONS" in names or ("UNDER_REPLICATED" in names and not _in(component, c.RESTART, minute)):
        decision = "PAGE_PLATFORM"
        diagnosis = (
            f"{cid} reports {signal['under_replicated_partitions']:.0f} under-replicated and "
            f"{signal['offline_partitions']:.0f} offline partitions with no maintenance planned, so the broker is failing."
        )
        action = f"Check the {cid} process and disk health, then restore it or reassign its partitions."
        message = f"{cid} is failing: {signal['under_replicated_partitions']:.0f} under-replicated, {signal['offline_partitions']:.0f} offline partitions. Paging platform on-call."
    elif "UNDER_REPLICATED" in names:
        decision = "IGNORE"
        diagnosis = f"Under-replication on {cid} at {signal['cluster_clock']} is the planned rolling restart inside its maintenance window."
    elif "LATENCY_HIGH" in names and "THROTTLED" not in names:
        decision = "PAGE_PLATFORM"
        diagnosis = f"{cid} sees p99 request latency of {latency:.0f} ms without being throttled, so the brokers or the network are slow, not the client."
        action = "Check broker health and replication for the partitions this client uses."
        message = f"{cid} ({component.criticality}) has {latency:.0f} ms request latency and is not throttled. Looks broker-side. Paging platform on-call."
    elif "THROTTLED" in names:
        decision = "NOTIFY_APP_TEAM"
        diagnosis = f"{cid} is being throttled {signal['avg_throttle_time_ms']:.0f} ms per request: it is exceeding its produce quota."
        action = "Reduce the produce rate or batch more, or request a quota increase."
        message = f"{cid} is over its Kafka quota and being throttled {signal['avg_throttle_time_ms']:.0f} ms per request. Please slow the producer or ask for more quota."
    elif "REBALANCING" in names:
        decision = "NOTIFY_APP_TEAM"
        diagnosis = f"{cid} rebalanced {signal['rebalances']:.0f} times in five minutes outside any deploy window, and lag is {lag:,.0f}: the group is unstable."
        action = "Look for crashing or slow members and check session.timeout.ms and max.poll.interval.ms."
        message = f"{cid} is in a rebalance storm and {lag:,.0f} records behind. Please check for crashing members and poll timeouts."
    elif "LAG_SLO_BREACH" in names or ("LAG_HIGH" in names and not _in(component, c.BATCH, minute)):
        decision = "NOTIFY_APP_TEAM"
        diagnosis = f"{cid} is {lag:,.0f} records behind against an SLO of {component.lag_slo:,} while request latency is normal, so the consumer itself is slow or stuck."
        action = "Check the consumer for a slow downstream call or a stuck partition, then scale the group out."
        message = f"{cid} is {lag:,.0f} records behind (SLO {component.lag_slo:,}) and brokers look healthy. Please check the consumer."
    elif "LAG_HIGH" in names:
        decision = "IGNORE"
        diagnosis = f"Lag of {lag:,.0f} on {cid} at {signal['cluster_clock']} is its scheduled batch load, inside the window and ceiling in its profile."
    else:
        decision = "IGNORE"
        diagnosis = "A brief jump with nothing above its limits."
    return {
        "component_id": cid,
        "component_type": component.component_type,
        "cluster_clock": signal["cluster_clock"],
        "signals": signal["signals"],
        "owner_team": component.owner_team,
        "slack_channel": component.slack_channel,
        "criticality": component.criticality,
        "avg_consumer_lag": lag,
        "avg_request_latency_ms": latency,
        "decision": decision,
        "diagnosis": diagnosis,
        "recommended_action": action,
        "team_message": message,
        "agent_status": "SUCCESS",
        "raw_response": f"Decision: {decision}\nDiagnosis: {diagnosis}\nAction: {action or 'N/A'}\nTeam Message: {message or 'N/A'}",
    }


def events_for_run(seed: int = 42, start: str = DEFAULT_START, end: str = DEFAULT_END) -> Iterator[tuple[int, str, dict]]:
    """Yield (minute, kind, record) for one run, in order.

    kind is one of: profile, reading, features, signal, action.
    """
    for component in COMPONENTS:
        yield minutes(start), "profile", profile_record(component)

    window: dict[str, list[dict]] = {component.component_id: [] for component in COMPONENTS}
    previous: dict[str, float] = {}
    windows_seen = dict.fromkeys(window, 0)
    pending: list[tuple[int, dict]] = []  # (minute due, action)

    for minute, readings in night(start, end, seed):
        for _, action in [p for p in pending if p[0] <= minute]:
            yield minute, "action", action
        pending = [p for p in pending if p[0] > minute]

        for row in readings:
            yield minute, "reading", row
            cid = row["component_id"]
            window[cid].append(row)
            if len(window[cid]) < WINDOW_SEC:
                continue
            rows, window[cid] = window[cid], []
            component = BY_ID[cid]

            def avg(metric: str, rows=rows) -> float:
                return sum(r[metric] for r in rows) / len(rows)

            value = sum(headline(r) for r in rows) / len(rows)
            trained = windows_seen[cid] >= TRAINING_WINDOWS
            expected_max = previous[cid] * 1.5 + SPIKE_JUMP[component.component_type] if trained else None
            is_spike = bool(trained and value > expected_max)
            previous[cid] = value
            windows_seen[cid] += 1
            window_start = minute - WINDOW_SEC + 1
            features = {
                "component_id": cid,
                "component_type": component.component_type,
                "cluster_clock": rows[-1]["cluster_clock"],
                "window_start": clock(window_start),
                "avg_consumer_lag": round(avg("consumer_lag")),
                "max_consumer_lag": max(r["consumer_lag"] for r in rows),
                "avg_records_per_sec": round(avg("records_per_sec")),
                "avg_request_latency_ms": round(avg("request_latency_ms"), 1),
                "avg_throttle_time_ms": round(avg("throttle_time_ms"), 1),
                "rebalances": sum(r["rebalance_count"] for r in rows),
                "under_replicated_partitions": max(r["under_replicated_partitions"] for r in rows),
                "offline_partitions": max(r["offline_partitions"] for r in rows),
                "expected_max_headline": round(expected_max, 1) if expected_max is not None else None,
                "is_spike": is_spike,
            }
            features |= {
                "is_lag_high": features["avg_consumer_lag"] > 2000,
                "is_throttled": features["avg_throttle_time_ms"] > 100,
                "is_latency_high": features["avg_request_latency_ms"] > 500,
                "is_rebalancing": features["rebalances"] >= 2,
                "is_under_replicated": features["under_replicated_partitions"] > 0,
                "has_offline_partitions": features["offline_partitions"] > 0,
            }
            yield minute, "features", features

            slo_breach = component.lag_slo > 0 and features["avg_consumer_lag"] >= component.lag_slo
            flags = (
                ("SPIKE", is_spike),
                ("LAG_HIGH", features["is_lag_high"]),
                ("LAG_SLO_BREACH", slo_breach),
                ("THROTTLED", features["is_throttled"]),
                ("LATENCY_HIGH", features["is_latency_high"]),
                ("REBALANCING", features["is_rebalancing"]),
                ("UNDER_REPLICATED", features["is_under_replicated"]),
                ("OFFLINE_PARTITIONS", features["has_offline_partitions"]),
            )
            standing = any(on for name, on in flags if name not in ("SPIKE", "LAG_SLO_BREACH"))
            if not (is_spike or (standing and window_start % STANDING_CHECK_MINUTES == 0)):
                continue
            signal = {
                **{k: features[k] for k in ("component_id", "component_type", "cluster_clock", "window_start")},
                "signals": ", ".join(name for name, on in flags if on),
                **{
                    k: features[k]
                    for k in (
                        "avg_consumer_lag",
                        "max_consumer_lag",
                        "avg_records_per_sec",
                        "avg_request_latency_ms",
                        "avg_throttle_time_ms",
                        "rebalances",
                        "under_replicated_partitions",
                        "offline_partitions",
                        "expected_max_headline",
                    )
                },
                **{column: getattr(component, column) for column in PROFILE_COLUMNS},
            }
            yield minute, "signal", signal
            pending.append((minute + AGENT_DELAY_MINUTES, decide(component, signal, minute)))

    for _, action in pending:
        yield minutes(end), "action", action


def run_mock(state: ClusterState, stop, seconds_per_minute: float = SECONDS_PER_MINUTE) -> None:
    """Play runs into `state` until `stop` is set."""
    routes = {
        "profile": state.update_profile,
        "reading": state.update_reading,
        "features": state.update_features,
        "signal": state.add_signal,
        "action": state.add_action,
    }
    while not stop.is_set():
        began = time.time()
        first = None
        for minute, kind, record in events_for_run():
            if stop.is_set():
                return
            first = minute if first is None else first
            wait = began + (minute - first) * seconds_per_minute - time.time()
            if wait > 0 and stop.wait(wait):
                return
            routes[kind](record)
        stop.wait(PAUSE_BETWEEN_RUNS_SEC)
