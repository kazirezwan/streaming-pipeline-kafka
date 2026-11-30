"""Command line for the Kafka path.

    python -m stream.cli produce --events 20000
    python -m stream.cli process --db data/stream.duckdb
    python -m stream.cli verify  --db data/stream.duckdb --events 20000
"""
from __future__ import annotations

import argparse
import json
import os
import time

from stream.broker import KafkaClient
from stream.events import generate
from stream.processor import SimulatedCrash, run
from stream.sink import DuckDBSink

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")


def produce(topic: str, events: int, seed: int, partitions: int) -> dict:
    client = KafkaClient(BOOTSTRAP, topic)
    client.create_topic(partitions)
    p = client.producer()
    arrivals = generate(n=events, seed=seed)
    t0 = time.perf_counter()
    for a in arrivals:
        # Broker timestamp = arrival time, so the stream replays with its real disorder.
        p.produce(topic, key=a.key, value=a.value, timestamp=a.arrival_ms)
        p.poll(0)
    p.flush(60)
    secs = time.perf_counter() - t0
    return {"produced": len(arrivals), "seconds": round(secs, 2), "msgs_per_s": round(len(arrivals) / secs)}


def process(topic: str, db: str, group: str, lateness_ms: int, crash_after: int | None) -> dict:
    os.makedirs(os.path.dirname(db) or ".", exist_ok=True)
    sink = DuckDBSink(db)
    consumer = KafkaClient(BOOTSTRAP, topic).consumer(group)
    try:
        r = run(consumer, sink, topic, allowed_lateness_ms=lateness_ms, idle_polls_to_stop=5,
                crash_after=crash_after)
    except SimulatedCrash as exc:
        print(json.dumps({"crashed": str(exc)}))
        raise SystemExit(3) from exc
    finally:
        consumer.close()
        sink.close()
    return {"messages": r.messages, "checkpoints": r.checkpoints, "seconds": round(r.seconds, 2),
            "msgs_per_s": round(r.msgs_per_s), "resumed_from": r.resumed_from}


def verify(db: str, events: int, seed: int) -> dict:
    """Invariants that must hold for any partition interleaving."""
    arrivals = generate(n=events, seed=seed)
    uniq = {a.event.event_id: a.event for a in arrivals if a.event}
    sink = DuckDBSink(db)
    w, late, dead = sink.table("window_agg"), sink.table("late_events"), sink.table("dead_letter")
    sink.close()
    counted = int(w.orders.sum())
    rev = round(float(w.revenue.sum() + late.amount.sum()), 2)
    true_rev = round(sum(e.amount for e in uniq.values()), 2)
    out = {"unique_events": len(uniq), "counted_in_windows": counted, "late": len(late),
           "dead_letter": len(dead), "revenue": rev, "true_revenue": true_rev,
           "every_event_exactly_once": counted + len(late) == len(uniq) and abs(rev - true_rev) < 0.01,
           "poison_all_in_dead_letter": len(dead) == sum(a.event is None for a in arrivals)}
    if not (out["every_event_exactly_once"] and out["poison_all_in_dead_letter"]):
        raise SystemExit(json.dumps(out, indent=2))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["produce", "process", "verify"])
    ap.add_argument("--topic", default="orders")
    ap.add_argument("--events", type=int, default=20_000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--db", default="data/stream.duckdb")
    ap.add_argument("--group", default="order-windows")
    ap.add_argument("--lateness-ms", type=int, default=2_000)
    ap.add_argument("--crash-after", type=int, default=None, help="testing: die mid-stream")
    a = ap.parse_args()
    if a.cmd == "produce":
        out = produce(a.topic, a.events, a.seed, a.partitions)
    elif a.cmd == "process":
        out = process(a.topic, a.db, a.group, a.lateness_ms, a.crash_after)
    else:
        out = verify(a.db, a.events, a.seed)
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
