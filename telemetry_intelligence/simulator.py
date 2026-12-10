"""``metrics-sim`` — stream Kafka client and broker metrics for nine components into `kafka_metrics`.

Plays one scripted night on the cluster (00:00-04:40 by default). One real second is one minute on
the cluster, so a run takes 4 minutes 40 seconds; every tick produces one reading per component.
`event_time` is the real wall clock (what Flink windows and watermarks on); `cluster_clock` is the
time on the cluster (what the agent compares with batch and maintenance windows).

  uv run metrics-sim                          # one run, live
  uv run metrics-sim --loop                   # replay until Ctrl-C
  uv run metrics-sim --seconds-per-minute 2   # slower
  uv run metrics-sim --dry-run --fast         # print the readings, no Kafka, no waiting
  uv run metrics-sim --seed 7                 # different noise, same incidents

Run `uv run setup-tables` first: the simulator serializes with the schema Flink registered.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
import time
from collections.abc import Iterator

from telemetry_intelligence import components as c
from telemetry_intelligence import config
from telemetry_intelligence.components import COMPONENTS, Component, clock, minutes

TOPIC = "kafka_metrics"
# 80 quiet minutes before the first incident at 01:20: the anomaly detector in pipeline/01 says
# nothing for a component's first 12 five-second windows.
DEFAULT_START = "00:00"
DEFAULT_END = "04:40"
WINDOW_SEC = 5  # pipeline/01 groups readings into 5-second windows

# Healthy baselines per component type: records/s and p99 request latency in ms.
BASELINE = {c.CONSUMER: (1200.0, 12.0), c.PRODUCER: (2500.0, 8.0), c.BROKER: (9000.0, 5.0)}


def reading(component: Component, minute: int, rng: random.Random) -> dict:
    """One component's metrics at this minute: a healthy baseline, changed by whatever incident is active."""
    rate, latency = BASELINE[component.component_type]
    phase = sum(map(ord, component.component_id))
    wobble = math.sin(2 * math.pi * (minute + phase) / 40)
    m = {
        "consumer_lag": max(0.0, 220 + 90 * wobble + rng.gauss(0, 25)) if component.component_type == c.CONSUMER else 0.0,
        "records_per_sec": rate * (1 + 0.05 * wobble) + rng.gauss(0, rate * 0.01),
        "request_latency_ms": max(1.0, latency * (1 + 0.1 * wobble) + rng.gauss(0, latency * 0.06)),
        "throttle_time_ms": 0.0,
        "rebalance_count": 0.0,
        "under_replicated_partitions": 0.0,
        "offline_partitions": 0.0,
    }

    for incident in component.incidents:
        start, end = minutes(incident.start), minutes(incident.end)
        since, noise = minute - start, rng.uniform(0.95, 1.05)
        if incident.kind == c.LAG_RAMP:
            if incident.active(minute):  # falling further behind every minute
                m["consumer_lag"] += incident.size * (since + 1) * noise
                m["records_per_sec"] *= 0.25
            elif minute >= end:  # fixed: the backlog drains by about a third a minute
                m["consumer_lag"] += incident.size * (end - start) * 0.65 ** (minute - end + 1)
                m["records_per_sec"] *= 1.6 if m["consumer_lag"] > 1000 else 1.0
        elif incident.kind == c.BATCH and incident.active(minute):
            ramp = min(1.0, (since + 1) / 5)  # the backlog lands over five minutes...
            remaining = 1 - max(0, since - 5) / max(1, end - start - 5)  # ...then is worked off steadily
            m["consumer_lag"] += incident.size * ramp * remaining * noise
            m["records_per_sec"] *= 15
        elif incident.kind == c.REBALANCE_STORM and incident.active(minute):
            m["rebalance_count"] = 1.0 if rng.random() < 0.6 else 0.0
            m["consumer_lag"] += incident.size * (0.3 + 0.7 * ((since % 6) / 5)) * noise  # climbs, resets, climbs
            m["records_per_sec"] *= 0.4
        elif incident.kind == c.THROTTLE and incident.active(minute):
            m["throttle_time_ms"] = incident.size * noise
            m["request_latency_ms"] += incident.size * 0.75 * noise  # throttling shows up as latency too
            m["records_per_sec"] *= 1.8
        elif incident.kind == c.SLOW_REQUESTS and incident.active(minute):
            m["request_latency_ms"] = incident.size * noise
            m["records_per_sec"] *= 0.5
        elif incident.kind == c.DEGRADED and incident.active(minute):
            m["under_replicated_partitions"] = round(incident.size * noise)
            m["offline_partitions"] = 6.0 if since >= 10 else 0.0
            m["request_latency_ms"] = 900 * noise
            m["records_per_sec"] *= 0.2
        elif incident.kind == c.RESTART and incident.active(minute):
            m["under_replicated_partitions"] = round(incident.size * noise)
            m["request_latency_ms"] *= 1.5
            m["records_per_sec"] *= 0.7

    return {
        "component_id": component.component_id,
        "component_type": component.component_type,
        "cluster_clock": clock(minute),
        "consumer_lag": float(round(m["consumer_lag"])),
        "records_per_sec": round(m["records_per_sec"], 1),
        "request_latency_ms": round(m["request_latency_ms"], 1),
        "throttle_time_ms": round(m["throttle_time_ms"], 1),
        "rebalance_count": m["rebalance_count"],
        "under_replicated_partitions": float(m["under_replicated_partitions"]),
        "offline_partitions": m["offline_partitions"],
    }


def night(start: str, end: str, seed: int) -> Iterator[tuple[int, list[dict]]]:
    """Yield (minute of day, one reading per component) for every minute from start to end inclusive.

    Deterministic for a seed. Readings carry no `event_time`: the caller stamps it when it sends them.
    """
    rng = random.Random(seed)
    for minute in range(minutes(start), minutes(end) + 1):
        yield minute, [reading(component, minute, rng) for component in COMPONENTS]


class KafkaSink:
    """Avro producer for `kafka_metrics`, using the schema `setup-tables` registered."""

    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        settings = config.load(config.KAFKA_KEYS)
        registry = SchemaRegistryClient(
            {
                "url": settings["SCHEMA_REGISTRY_URL"],
                "basic.auth.user.info": f"{settings['SCHEMA_REGISTRY_API_KEY']}:{settings['SCHEMA_REGISTRY_API_SECRET']}",
            }
        )
        try:
            registry.get_latest_version(f"{TOPIC}-value")
        except Exception as error:
            sys.exit(f"No schema for {TOPIC} yet ({error}).\n  Run `uv run setup-tables` first.")

        self._serialize = AvroSerializer(
            registry, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True}
        )
        self._context = SerializationContext(TOPIC, MessageField.VALUE)
        self._producer = Producer(
            {
                "bootstrap.servers": settings["KAFKA_BOOTSTRAP"].split("://", 1)[-1],
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": settings["KAFKA_API_KEY"],
                "sasl.password": settings["KAFKA_API_SECRET"],
                "linger.ms": 50,
            }
        )
        self.failed = 0
        self._first_error = ""

    def _delivered(self, error, _message) -> None:
        if error is not None:
            self.failed += 1
            if not self._first_error:
                self._first_error = str(error)
                print(f"  Kafka delivery failed: {error}", file=sys.stderr)

    def send(self, readings: list[dict]) -> None:
        for row in readings:
            self._producer.produce(
                TOPIC,
                key=row["component_id"].encode("utf-8"),
                value=self._serialize(row, self._context),
                on_delivery=self._delivered,
            )
        self._producer.poll(0)

    def close(self) -> None:
        self._producer.flush(10)


class PrintSink:
    """--dry-run: one JSON line per reading on stdout."""

    failed = 0

    def send(self, readings: list[dict]) -> None:
        for row in readings:
            print(json.dumps(row))

    def close(self) -> None:
        pass


def headline(row: dict) -> str:
    """The one number worth watching for a component, for the per-minute terminal line."""
    if row["component_type"] == c.CONSUMER:
        return f"lag {row['consumer_lag']:>9,.0f}"
    if row["component_type"] == c.BROKER:
        return f"urp {row['under_replicated_partitions']:>3.0f}"
    return f"{row['request_latency_ms']:>6.0f} ms"


def play(sink, start: str, end: str, seed: int, seconds_per_minute: float, quiet: bool) -> int:
    """Send one run, paced against absolute deadlines so it never drifts. Returns readings sent."""
    # Start on a 5-second wall-clock boundary so an incident starting lands at the start of a Flink window.
    began = time.time() if seconds_per_minute == 0 else math.ceil(time.time() / WINDOW_SEC) * WINDOW_SEC
    sent = 0
    for tick, (minute, readings) in enumerate(night(start, end, seed)):
        wait = began + tick * seconds_per_minute - time.time()
        if wait > 0:
            time.sleep(wait)
        now_ms = int(time.time() * 1000)
        for row in readings:
            row["event_time"] = now_ms
        sink.send(readings)
        sent += len(readings)
        if not quiet:
            unusual = [f"{r['component_id']} {headline(r)}" for r, comp in zip(readings, COMPONENTS, strict=True) if any(i.active(minute) for i in comp.incidents)]
            print(f"{clock(minute)}  {'   '.join(unusual) or 'all quiet'}", file=sys.stderr)
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream Kafka client and broker metrics for nine components into kafka_metrics")
    parser.add_argument("--start", default=DEFAULT_START, help=f"Cluster time when the run starts (default {DEFAULT_START})")
    parser.add_argument("--end", default=DEFAULT_END, help=f"Cluster time when the run ends (default {DEFAULT_END})")
    parser.add_argument(
        "--seconds-per-minute",
        type=float,
        default=1.0,
        metavar="N",
        help="Real seconds per minute on the cluster (default 1: a run of 4 minutes 40 seconds)",
    )
    parser.add_argument("--seed", type=int, default=42, help="Seed for the metric noise (default 42)")
    parser.add_argument("--loop", action="store_true", help="Replay the run until Ctrl-C")
    parser.add_argument("--dry-run", action="store_true", help="Print readings as JSON lines instead of producing")
    parser.add_argument("--fast", action="store_true", help="Do not wait between readings")
    parser.add_argument("--quiet", action="store_true", help="Do not print the per-minute line")
    args = parser.parse_args()

    if minutes(args.end) < minutes(args.start):
        parser.error("--end must not be before --start")
    if args.seconds_per_minute <= 0:
        parser.error("--seconds-per-minute must be above 0")

    sink = PrintSink() if args.dry_run else KafkaSink()
    pace = 0.0 if args.fast else args.seconds_per_minute
    sent = 0
    try:
        while True:
            sent += play(sink, args.start, args.end, args.seed, pace, args.quiet or args.dry_run)
            if not args.loop:
                break
            print(f"Run finished at {args.end}. Starting again at {args.start}.", file=sys.stderr)
    except KeyboardInterrupt:
        print("\nStopped.", file=sys.stderr)
    finally:
        sink.close()

    print(f"Sent {sent - sink.failed} readings ({sink.failed} failed).", file=sys.stderr)
    if sink.failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
