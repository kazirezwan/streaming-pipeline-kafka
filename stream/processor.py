"""The consume -> window -> checkpoint loop, shared by the in-memory and Kafka paths."""
from __future__ import annotations

import time
from dataclasses import dataclass

from stream.broker import Consumer
from stream.events import PoisonMessage, decode
from stream.sink import DuckDBSink
from stream.windowing import Late, TumblingWindows, WindowResult


class SimulatedCrash(RuntimeError):
    """Raised by tests to kill the processor between checkpoints."""


@dataclass
class RunReport:
    messages: int
    checkpoints: int
    seconds: float
    resumed_from: dict[int, int]

    @property
    def msgs_per_s(self) -> float:
        return self.messages / self.seconds if self.seconds else float("nan")


def run(consumer: Consumer, sink: DuckDBSink, topic: str, window_ms: int = 10_000,
        allowed_lateness_ms: int = 2_000, checkpoint_every: int = 1_000,
        batch_size: int = 500, idle_polls_to_stop: int = 3,
        crash_after: int | None = None, dedup: bool = True) -> RunReport:
    """Process until the topic is drained (bounded run), then flush open windows.

    `crash_after` counts messages handled in *this* call; it exists for tests.
    """
    ops = TumblingWindows(window_ms=window_ms, allowed_lateness_ms=allowed_lateness_ms,
                          partitions=tuple(consumer.partitions), dedup=dedup)
    offsets, state = sink.load_checkpoint(topic)
    if state:
        ops.restore(state)
    consumer.seek(offsets)
    resumed_from = dict(offsets)

    pending_results: list[WindowResult] = []
    pending_late: list[Late] = []
    pending_dead: list[tuple[int, int, str, bytes]] = []
    since_ckpt = handled = checkpoints = idle = 0
    last_arrival = 0
    t0 = time.perf_counter()

    def checkpoint() -> None:
        nonlocal since_ckpt, checkpoints
        sink.commit(topic, pending_results, pending_late, pending_dead, offsets, ops.snapshot())
        pending_results.clear()
        pending_late.clear()
        pending_dead.clear()
        since_ckpt = 0
        checkpoints += 1

    while idle < idle_polls_to_stop:
        batch = consumer.poll_batch(batch_size)
        if not batch:
            idle += 1
            continue
        idle = 0
        for m in batch:
            if crash_after is not None and handled >= crash_after:
                raise SimulatedCrash(f"crashed after {handled} messages")
            last_arrival = max(last_arrival, m.timestamp_ms)
            try:
                event = decode(m.value)
            except PoisonMessage as exc:
                ops.stats.poison += 1
                pending_dead.append((m.partition, m.offset, str(exc), m.value))
            else:
                fired, late = ops.process(event, m.partition, m.timestamp_ms)
                pending_results.extend(fired)
                if late:
                    pending_late.append(late)
            offsets[m.partition] = m.offset + 1
            handled += 1
            since_ckpt += 1
            if since_ckpt >= checkpoint_every:
                checkpoint()

    pending_results.extend(ops.flush(last_arrival))
    checkpoint()
    return RunReport(handled, checkpoints, time.perf_counter() - t0, resumed_from)
