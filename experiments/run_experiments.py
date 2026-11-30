"""Experiments on a seeded stream (in-memory broker, so results are reproducible).

1. Allowed lateness vs completeness vs result latency.
2. Checkpoint interval vs throughput.
3. What duplicates would cost without de-duplication.
4. Exactly-once under repeated crashes.
Writes results/experiments.json and results/figures/lateness_tradeoff.png.
"""
from __future__ import annotations

import json
import platform
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from stream.broker import InMemoryBroker
from stream.events import generate
from stream.processor import SimulatedCrash, run
from stream.sink import DuckDBSink

OUT = Path(__file__).resolve().parent.parent / "results"
N, SEED, WINDOW = 100_000, 42, 10_000


def make_broker(arrivals):
    b = InMemoryBroker("orders", partitions=3)
    for a in arrivals:
        b.produce(a.key, a.value, a.arrival_ms)
    return b


def truth(arrivals):
    """Batch ground truth: every unique valid event in its event-time window."""
    uniq = {a.event.event_id: a.event for a in arrivals if a.event}
    agg = defaultdict(lambda: [0, 0.0])
    for e in uniq.values():
        k = (e.event_time_ms - e.event_time_ms % WINDOW, e.category)
        agg[k][0] += 1
        agg[k][1] += e.amount
    return uniq, agg


def main() -> dict:
    arrivals = generate(n=N, seed=SEED)
    broker = make_broker(arrivals)
    uniq, agg = truth(arrivals)
    out: dict = {"setup": {
        "events": N, "messages": len(arrivals), "seed": SEED, "window_ms": WINDOW, "partitions": 3,
        "duplicates_sent": sum(a.is_duplicate for a in arrivals),
        "poison_sent": sum(a.event is None for a in arrivals),
        "machine": f"{platform.processor() or platform.machine()}, python {platform.python_version()}"}}

    # 1. lateness trade-off
    rows = []
    for lat in [0, 250, 500, 1_000, 2_000, 5_000, 10_000, 30_000, 60_000]:
        s = DuckDBSink()
        run(broker.consumer(), s, "orders", window_ms=WINDOW, allowed_lateness_ms=lat)
        w = s.table("window_agg")
        counted = int(w.orders.sum())
        delay = (w.emitted_at_ms - w.window_end_ms) / 1000
        errs = [abs(r.revenue - agg[(r.window_start_ms, r.category)][1]) / agg[(r.window_start_ms, r.category)][1]
                for r in w.itertuples()]
        rows.append({"allowed_lateness_ms": lat, "completeness_pct": round(100 * counted / len(uniq), 3),
                     "late_events": len(uniq) - counted,
                     "median_result_delay_s": round(float(np.median(delay)), 2),
                     "p95_result_delay_s": round(float(np.percentile(delay, 95)), 2),
                     "mean_window_revenue_error_pct": round(100 * float(np.mean(errs)), 3)})
        s.close()
    out["lateness_tradeoff"] = rows

    # 2. checkpoint interval
    ck = []
    for every in [100, 1_000, 10_000]:
        best = None
        for _ in range(3):
            s = DuckDBSink()
            r = run(broker.consumer(), s, "orders", checkpoint_every=every)
            best = max(best or 0, r.msgs_per_s)
            s.close()
        ck.append({"checkpoint_every": every, "msgs_per_s_best_of_3": round(best)})
    out["checkpoint_throughput"] = ck

    # 3. duplicates without de-duplication
    s = DuckDBSink()
    run(broker.consumer(), s, "orders", dedup=False)
    w = s.table("window_agg")
    late = s.table("late_events")
    true_rev = sum(e.amount for e in uniq.values())
    s_ok = DuckDBSink()
    run(broker.consumer(), s_ok, "orders")
    w_ok = s_ok.table("window_agg")
    late_ok = s_ok.table("late_events")
    out["dedup"] = {
        "true_revenue": round(true_rev, 2),
        "with_dedup_revenue_incl_late": round(float(w_ok.revenue.sum() + late_ok.amount.sum()), 2),
        "without_dedup_revenue_in_windows": round(float(w.revenue.sum()), 2),
        "without_dedup_overcount_in_windows_pct": round(
            100 * (float(w.revenue.sum()) / float(w_ok.revenue.sum()) - 1), 3),
        "late_table_rows_without_dedup": len(late)}

    # 4. exactly-once under crashes: crash at random points until the run completes
    rng = np.random.default_rng(0)
    trials = []
    reference = w_ok.drop(columns="emitted_at_ms").sort_values(["window_start_ms", "category"]) \
        .reset_index(drop=True)
    for t in range(5):
        s = DuckDBSink()
        crashes = 0
        while True:
            try:
                run(broker.consumer(), s, "orders",
                    crash_after=int(rng.integers(500, 40_000)) if crashes < 4 else None)
                break
            except SimulatedCrash:
                crashes += 1
        got = s.table("window_agg").drop(columns="emitted_at_ms") \
            .sort_values(["window_start_ms", "category"]).reset_index(drop=True)
        trials.append({"trial": t, "crashes": crashes, "identical_to_clean_run": bool(got.equals(reference)),
                       "late_rows": len(s.table("late_events")), "dead_letter_rows": len(s.table("dead_letter"))})
        s.close()
    out["exactly_once_trials"] = trials
    out["clean_run"] = {"windows": len(w_ok), "late_rows": len(late_ok),
                        "dead_letter_rows": len(s_ok.table("dead_letter")),
                        "counted_plus_late_equals_unique": int(w_ok.orders.sum()) + len(late_ok) == len(uniq)}

    # figure
    (OUT / "figures").mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    x = [r["median_result_delay_s"] for r in rows]
    y = [r["completeness_pct"] for r in rows]
    ax.plot(x, y, marker="o", color="#4a6fa5", lw=2)
    for r in rows:
        ax.annotate(f'{r["allowed_lateness_ms"] / 1000:g}s', (r["median_result_delay_s"], r["completeness_pct"]),
                    fontsize=8, xytext=(4, -10), textcoords="offset points")
    ax.set_xscale("log")
    ax.set_xlabel("median result delay after window end (s, log scale)")
    ax.set_ylabel("events counted in their window (%)")
    ax.set_title("Allowed lateness: completeness vs delay (labels = lateness)", fontsize=10)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(OUT / "figures" / "lateness_tradeoff.png", dpi=150)
    (OUT / "experiments.json").write_text(json.dumps(out, indent=2))
    return out


if __name__ == "__main__":
    print(json.dumps(main(), indent=2))
