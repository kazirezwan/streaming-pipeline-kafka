# streaming-pipeline-kafka

Stream processing on Kafka with the parts that make streaming hard:
- event-time windows
- per-partition watermarks
- late data
- duplicates
- poison messages
- two schema versions in flight
- **exactly-once results across crashes**

![CI](https://github.com/kazirezwan/streaming-pipeline-kafka/actions/workflows/ci.yml/badge.svg)

```mermaid
flowchart LR
  P[producer<br/>idempotent, keyed] --> K[(Kafka topic<br/>3 partitions)]
  K --> C[consumer<br/>manual assign]
  C --> D{decode v1/v2}
  D -- malformed --> DL[(dead_letter)]
  D --> W[tumbling windows<br/>watermark = min partition max - lateness<br/>dedup by event id]
  W -- window closed --> R[(window_agg)]
  W -- too late --> L[(late_events)]
  W -. every 1,000 msgs: results + offsets + state<br/>in ONE DuckDB transaction .-> R
```

## How exactly-once works here

Kafka offsets are **not** committed to Kafka. Every 1,000 messages the processor writes three things in one DuckDB transaction:
- the closed windows;
- the next offset for each partition;
- a JSON snapshot of the operator state (open windows, partition watermarks, the dedup set).

After a crash, the processor reloads that checkpoint and re-reads from the stored offsets. Work done after the checkpoint was never committed, so it is simply redone. Window rows are upserts keyed by `(window_start, category)`, so a replayed window overwrites itself instead of being counted twice. Flink uses the same idea: a checkpoint plus a transactional sink.

## Design choices

| Problem | Choice |
|---|---|
| Out-of-order events | Event-time windows (10 s). A window closes when the watermark passes its end. |
| One fast partition | Watermark = the **minimum** over partitions of max event time, minus allowed lateness. No watermark until every partition has reported. |
| Late events | Sent to `late_events` instead of silently changing a number already published. |
| Duplicates (producer retries) | Event ids are remembered until the watermark is 120 s past them. |
| Schema change | v1 carries `amount` as a float; v2 carries `amount_minor` (integer cents) + `currency`. Both decode to the same event. |
| Poison messages | Malformed JSON or unknown versions go to `dead_letter` with partition and offset; the stream keeps going. |

## Quick start

```bash
pip install -r requirements.txt
pytest -q                                   # unit tests, in-memory broker
python -m experiments.run_experiments       # results/experiments.json + figure

docker compose up -d --wait kafka           # real Kafka (KRaft)
python -m stream.cli produce --events 20000
python -m stream.cli process --db data/stream.duckdb
python -m stream.cli verify  --db data/stream.duckdb --events 20000
```

## Results (real runs)

### Setup

The experiments use a seeded stream (seed 42) on the in-memory broker, so anyone can reproduce them:
- 100,000 order events at 200/s, delivered as 102,068 messages: 1,968 duplicates and 100 poison messages included;
- 3 partitions;
- network delay drawn from an exponential distribution (mean 0.4 s);
- 1% of events delayed a further 5-60 s.

The in-memory broker models partitions, offsets and seek; the same processor runs against real Kafka in CI.

### 1. Allowed lateness: completeness vs delay

| Allowed lateness | Events counted in their window | Late events | Median result delay | Mean window revenue error |
|---|---|---|---|---|
| 0 s | 96.30% | 3,698 | 0.14 s | 3.71% |
| 0.5 s | 98.29% | 1,714 | 0.66 s | 1.73% |
| 1 s | 98.79% | 1,206 | 1.13 s | 1.23% |
| **2 s** | **99.04%** | 964 | 2.17 s | 1.00% |
| 10 s | 99.19% | 811 | 10.14 s | 0.85% |
| 30 s | 99.54% | 458 | 30.14 s | 0.47% |
| 60 s | 100.00% | 0 | 60.14 s | 0.00% |

The curve has a clear knee around 1-2 s. Going from 2 s to 10 s quintuples the delay but adds only 0.15 percentage points. The remaining late events belong to the 1% "very late" tail, and only waiting a full minute catches them. 2 s is the default; the `late_events` table keeps the tail for a later batch correction.

![lateness trade-off](results/figures/lateness_tradeoff.png)

### 2. Checkpoint interval vs throughput

Single process, 2 vCPUs, best of 3 runs:

| Checkpoint every | Messages/s |
|---|---|
| 100 messages | 4,783 |
| 1,000 messages | 17,793 |
| 10,000 messages | 24,966 |

Frequent checkpoints cost throughput; rare ones mean more re-processing after a crash. 1,000 is the default.

### 3. What de-duplication prevents

- With de-duplication, windowed revenue plus the `late_events` table equals the true revenue to the cent: $3,374,953.02.
- Without it, revenue in windows is over-counted by **1.98%**, matching the roughly 2% duplicate rate.

### 4. Exactly-once under crashes

- In 5 trials the processor was killed 3-4 times at random points and restarted each time.
- In all 5 trials the final `window_agg` table was **identical** to an uninterrupted run, with the same 964 late events and 100 dead-letter rows.
- On a clean run, events counted in windows plus late events equals the number of unique events exactly.

### 5. Real Kafka (CI)

The `kafka` CI job runs the whole path against Apache Kafka 3.8 (KRaft) from `docker-compose.yml`:
1. produce 20,000 events (about 20,400 messages);
2. process, and crash after 7,500 messages;
3. restart, which resumes from the 7,000-offset checkpoint;
4. run a third time and find nothing left to read;
5. verify that every unique event was counted exactly once and that every poison message is in `dead_letter`.

Result of the CI run on commit `dfc042c`:

| Step | Result |
|---|---|
| Produce | 20,395 messages in 0.57 s (about 36,000 msg/s, idempotent producer, lz4) |
| Crash, then restart | Resumed from the checkpoint at offset 7,000 (not the crash point, 7,500) and processed the remaining 13,395 messages |
| Third run | 0 messages left to read |
| Verify | 20,000 unique events = 19,941 counted in windows + 59 late. Revenue $671,660.07 equals the true total. All 20 poison messages are in `dead_letter`. |

The ordering across partitions differs from run to run on a real broker, so this job checks these invariants rather than exact window values. The summary is also uploaded as a build artifact.

## Limitations

- There is a single consumer process. Scaling out would need a consumer group with partition ownership, one checkpoint per partition, and state partitioned the same way as the topic.
- An idle partition stops the watermark. Production systems add idle-partition timeouts; this pipeline only handles the bounded case by flushing at the end.
- The DuckDB sink is a local file. With Postgres or a lakehouse table the same pattern needs that store's transactions or idempotent writes.

## Licence

MIT, © 2026 Kazi Rezwan Rashid.
