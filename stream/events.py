"""Order events, their wire format, and a seeded generator of realistic disorder.

The generator models what a real event stream looks like from the consumer side:
- network/device delay, so events arrive out of event-time order;
- a small share of very late events (offline devices, retries);
- duplicates (at-least-once producers re-send);
- two schema versions in flight at once (v1: float amount, v2: integer minor units);
- rare malformed "poison" messages.
"""
from __future__ import annotations

import json
from dataclasses import dataclass

import numpy as np

CATEGORIES = ("electronics", "fashion", "grocery", "books", "home")


@dataclass(frozen=True)
class OrderEvent:
    event_id: str
    event_time_ms: int
    category: str
    amount: float  # normalised to major currency units


class PoisonMessage(ValueError):
    """A message that cannot be parsed; it goes to the dead-letter table."""


def encode(e: OrderEvent, schema_version: int = 1) -> bytes:
    if schema_version == 1:
        body = {"v": 1, "id": e.event_id, "ts": e.event_time_ms, "cat": e.category,
                "amount": e.amount}
    else:  # v2: money as integer minor units + currency, a common real-world migration
        body = {"v": 2, "id": e.event_id, "ts": e.event_time_ms, "cat": e.category,
                "amount_minor": round(e.amount * 100), "currency": "USD"}
    return json.dumps(body, separators=(",", ":")).encode()


def decode(raw: bytes) -> OrderEvent:
    try:
        d = json.loads(raw)
        v = d.get("v", 1)
        if v == 1:
            amount = float(d["amount"])
        elif v == 2:
            amount = int(d["amount_minor"]) / 100.0
        else:
            raise PoisonMessage(f"unknown schema version {v}")
        cat = str(d["cat"])
        if cat not in CATEGORIES:
            raise PoisonMessage(f"unknown category {cat!r}")
        return OrderEvent(str(d["id"]), int(d["ts"]), cat, amount)
    except PoisonMessage:
        raise
    except (ValueError, KeyError, TypeError) as exc:
        raise PoisonMessage(str(exc)) from exc


@dataclass(frozen=True)
class Arrival:
    """One message as the broker receives it."""
    arrival_ms: int
    key: str
    value: bytes
    event: OrderEvent | None  # None for poison messages
    is_duplicate: bool


def generate(n: int = 50_000, seed: int = 7, rate_per_s: float = 200.0,
             delay_mean_ms: float = 400.0, late_frac: float = 0.01,
             late_extra_ms: tuple[int, int] = (5_000, 60_000), dup_frac: float = 0.02,
             v2_frac: float = 0.3, poison_frac: float = 0.001,
             start_ms: int = 1_767_225_600_000) -> list[Arrival]:
    """Return messages sorted by arrival time (the order a producer sends them)."""
    rng = np.random.default_rng(seed)
    gaps = rng.exponential(1000.0 / rate_per_s, n)
    event_ts = start_ms + np.cumsum(gaps).astype(np.int64)
    delay = rng.exponential(delay_mean_ms, n)
    late = rng.random(n) < late_frac
    delay[late] += rng.uniform(*late_extra_ms, late.sum())
    cats = rng.choice(len(CATEGORIES), n, p=[0.25, 0.3, 0.25, 0.1, 0.1])
    amounts = np.round(rng.lognormal(3.2, 0.8, n), 2)
    v2 = rng.random(n) < v2_frac

    out: list[Arrival] = []
    for i in range(n):
        e = OrderEvent(f"o-{seed}-{i:08d}", int(event_ts[i]), CATEGORIES[cats[i]], float(amounts[i]))
        arr = int(event_ts[i] + delay[i])
        value = encode(e, 2 if v2[i] else 1)
        out.append(Arrival(arr, e.event_id, value, e, False))
        if rng.random() < dup_frac:  # producer retry: same bytes again, a bit later
            out.append(Arrival(arr + int(rng.uniform(50, 3_000)), e.event_id, value, e, True))
    n_poison = int(round(n * poison_frac))
    for j in range(n_poison):
        t = int(rng.uniform(event_ts[0], event_ts[-1]))
        out.append(Arrival(t, f"poison-{j}", b'{"v":1,"id":"broken","ts":', None, False))
    out.sort(key=lambda a: a.arrival_ms)
    return out
