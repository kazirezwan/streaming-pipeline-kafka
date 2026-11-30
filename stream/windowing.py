"""Event-time tumbling windows with per-partition watermarks and de-duplication.

Watermark
    Each partition tracks the largest event time it has seen. The watermark is
    the minimum of those, minus `allowed_lateness_ms`. Taking the minimum over
    partitions matters: one fast partition must not close windows that a slower
    partition still has data for.

Window life cycle
    A window [start, end) is emitted once the watermark passes `end`. An event
    that arrives for an already-emitted window is "late" and goes to a side
    output (the dead-letter table) instead of silently changing a published
    number.

De-duplication
    Event ids are remembered until the watermark is `dedup_ttl_ms` past their
    event time; a duplicate inside that horizon is dropped.

All state is a plain dict, so it can be checkpointed to JSON with the offsets.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from stream.events import OrderEvent

NEG_INF = -(2**62)
POS_INF = 2**62


@dataclass
class WindowResult:
    window_start_ms: int
    window_end_ms: int
    category: str
    orders: int
    revenue: float
    emitted_at_ms: int  # processing (arrival) time of the message that closed it


@dataclass
class Late:
    event: OrderEvent
    window_start_ms: int
    arrival_ms: int


@dataclass
class Stats:
    processed: int = 0
    duplicates: int = 0
    late: int = 0
    poison: int = 0


@dataclass
class TumblingWindows:
    window_ms: int = 10_000
    allowed_lateness_ms: int = 2_000
    dedup_ttl_ms: int = 120_000
    partitions: tuple[int, ...] = (0,)
    dedup: bool = True  # switch off only to measure what duplicates would cost
    # --- state (checkpointed) ---
    open: dict[str, list] = field(default_factory=dict)      # "start|cat" -> [orders, revenue]
    max_ts: dict[int, int] = field(default_factory=dict)     # partition -> max event time
    closed_until_ms: int = NEG_INF                              # windows ending <= this are emitted
    seen: dict[str, int] = field(default_factory=dict)       # event_id -> event time
    stats: Stats = field(default_factory=Stats)

    def watermark(self) -> int:
        if len(self.max_ts) < len(self.partitions):
            return NEG_INF  # some partition has not reported yet: no progress
        return min(self.max_ts.values()) - self.allowed_lateness_ms

    def _start(self, ts: int) -> int:
        return ts - ts % self.window_ms

    def process(self, event: OrderEvent, partition: int, arrival_ms: int
                ) -> tuple[list[WindowResult], Late | None]:
        if self.dedup:
            if event.event_id in self.seen:
                self.stats.duplicates += 1
                return [], None
            self.seen[event.event_id] = event.event_time_ms
        self.stats.processed += 1

        start = self._start(event.event_time_ms)
        late = None
        if start + self.window_ms <= self.closed_until_ms:
            self.stats.late += 1
            late = Late(event, start, arrival_ms)
        else:
            acc = self.open.setdefault(f"{start}|{event.category}", [0, 0.0])
            acc[0] += 1
            acc[1] += event.amount
        self.max_ts[partition] = max(self.max_ts.get(partition, event.event_time_ms),
                                     event.event_time_ms)
        return self._fire(arrival_ms), late

    def _fire(self, now_ms: int, force: bool = False) -> list[WindowResult]:
        wm = self.watermark()
        has_wm = wm > NEG_INF
        # Every window whose end is <= floor(wm) is complete, whether or not it had events.
        limit = POS_INF if force else (self._start(wm) if has_wm else NEG_INF)
        if not force and limit <= self.closed_until_ms:
            return []  # watermark has not crossed a window boundary: nothing to do
        out = []
        for key in [k for k in self.open if int(k.split("|")[0]) + self.window_ms <= limit]:
            start_s, cat = key.split("|")
            n, rev = self.open.pop(key)
            start = int(start_s)
            out.append(WindowResult(start, start + self.window_ms, cat, n, round(rev, 2), now_ms))
        if force:
            if out:
                self.closed_until_ms = max(self.closed_until_ms, max(r.window_end_ms for r in out))
        elif has_wm:
            self.closed_until_ms = max(self.closed_until_ms, limit)
        if has_wm:
            horizon = wm - self.dedup_ttl_ms
            for k in [k for k, t in self.seen.items() if t < horizon]:
                del self.seen[k]
        return sorted(out, key=lambda r: (r.window_start_ms, r.category))

    def flush(self, now_ms: int) -> list[WindowResult]:
        """End of a bounded stream: emit everything still open."""
        return self._fire(now_ms, force=True)

    # ---- checkpointing ----
    def snapshot(self) -> dict:
        return {"open": self.open, "max_ts": {str(k): v for k, v in self.max_ts.items()},
                "closed_until_ms": self.closed_until_ms, "seen": self.seen,
                "stats": self.stats.__dict__}

    def restore(self, snap: dict) -> None:
        self.open = {k: list(v) for k, v in snap["open"].items()}
        self.max_ts = {int(k): v for k, v in snap["max_ts"].items()}
        self.closed_until_ms = snap["closed_until_ms"]
        self.seen = dict(snap["seen"])
        self.stats = Stats(**snap["stats"])
