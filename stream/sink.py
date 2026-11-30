"""DuckDB sink: results, offsets and operator state committed in ONE transaction.

This is the core of the exactly-once guarantee. On restart the processor
reloads the last checkpoint (offsets + window state) and re-reads from those
offsets. Anything processed after the checkpoint was never committed, so it is
simply processed again; results are upserts keyed by (window_start, category),
so a replayed window overwrites itself instead of being counted twice.
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb

from stream.windowing import Late, WindowResult

DDL = """
CREATE TABLE IF NOT EXISTS window_agg (
    window_start_ms BIGINT, window_end_ms BIGINT, category VARCHAR,
    orders BIGINT, revenue DOUBLE, emitted_at_ms BIGINT,
    PRIMARY KEY (window_start_ms, category));
CREATE TABLE IF NOT EXISTS late_events (
    event_id VARCHAR PRIMARY KEY, event_time_ms BIGINT, window_start_ms BIGINT,
    category VARCHAR, amount DOUBLE, arrival_ms BIGINT);
CREATE TABLE IF NOT EXISTS dead_letter (
    topic VARCHAR, partition INTEGER, "offset" BIGINT, error VARCHAR, raw VARCHAR,
    PRIMARY KEY (topic, partition, "offset"));
CREATE TABLE IF NOT EXISTS consumer_offsets (
    topic VARCHAR, partition INTEGER, next_offset BIGINT, PRIMARY KEY (topic, partition));
CREATE TABLE IF NOT EXISTS operator_state (id INTEGER PRIMARY KEY, state JSON, checkpoints BIGINT);
"""


class DuckDBSink:
    def __init__(self, path: str | Path = ":memory:"):
        self.con = duckdb.connect(str(path))
        self.con.execute(DDL)

    def load_checkpoint(self, topic: str) -> tuple[dict[int, int], dict | None]:
        offsets = dict(self.con.execute(
            "SELECT partition, next_offset FROM consumer_offsets WHERE topic = ?", [topic]).fetchall())
        row = self.con.execute("SELECT state FROM operator_state WHERE id = 1").fetchone()
        return offsets, (json.loads(row[0]) if row else None)

    def commit(self, topic: str, results: list[WindowResult], late: list[Late],
               dead: list[tuple[int, int, str, bytes]], offsets: dict[int, int], state: dict) -> None:
        c = self.con
        c.execute("BEGIN")
        try:
            if results:
                c.executemany("INSERT OR REPLACE INTO window_agg VALUES (?, ?, ?, ?, ?, ?)",
                              [(r.window_start_ms, r.window_end_ms, r.category, r.orders, r.revenue,
                                r.emitted_at_ms) for r in results])
            if late:
                c.executemany("INSERT OR REPLACE INTO late_events VALUES (?, ?, ?, ?, ?, ?)",
                              [(x.event.event_id, x.event.event_time_ms, x.window_start_ms,
                                x.event.category, x.event.amount, x.arrival_ms) for x in late])
            if dead:
                c.executemany("INSERT OR REPLACE INTO dead_letter VALUES (?, ?, ?, ?, ?)",
                              [(topic, p, o, err, raw.decode(errors="replace")) for p, o, err, raw in dead])
            c.executemany("INSERT OR REPLACE INTO consumer_offsets VALUES (?, ?, ?)",
                          [(topic, p, o) for p, o in offsets.items()])
            c.execute("""INSERT INTO operator_state VALUES (1, ?, 1)
                         ON CONFLICT (id) DO UPDATE SET state = excluded.state,
                         checkpoints = operator_state.checkpoints + 1""", [json.dumps(state)])
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise

    def table(self, name: str):
        return self.con.execute(f"SELECT * FROM {name}").df()

    def close(self) -> None:
        self.con.close()
