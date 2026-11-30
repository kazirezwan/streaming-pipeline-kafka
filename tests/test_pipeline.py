import pytest

from stream.broker import InMemoryBroker
from stream.events import PoisonMessage, decode, encode, generate
from stream.processor import SimulatedCrash, run
from stream.sink import DuckDBSink

KEY = ["window_start_ms", "category"]


@pytest.fixture(scope="module")
def stream():
    arrivals = generate(n=8_000, seed=3)
    broker = InMemoryBroker("orders", partitions=3)
    for a in arrivals:
        broker.produce(a.key, a.value, a.arrival_ms)
    uniq = {a.event.event_id: a.event for a in arrivals if a.event}
    return arrivals, broker, uniq


def clean_run(broker):
    s = DuckDBSink()
    run(broker.consumer(), s, "orders")
    return s


def test_schema_v1_and_v2_decode_to_same_event():
    a = generate(n=1, seed=0, v2_frac=0.0, dup_frac=0, poison_frac=0)[0].event
    assert decode(encode(a, 1)) == decode(encode(a, 2))


def test_poison_message_is_rejected():
    with pytest.raises(PoisonMessage):
        decode(b'{"v":1,"id":"x","ts":')
    with pytest.raises(PoisonMessage):
        decode(b'{"v":9,"id":"x","ts":1,"cat":"books"}')


def test_every_unique_event_is_counted_once(stream):
    arrivals, broker, uniq = stream
    s = clean_run(broker)
    w, late, dead = s.table("window_agg"), s.table("late_events"), s.table("dead_letter")
    assert int(w.orders.sum()) + len(late) == len(uniq)
    assert len(dead) == sum(a.event is None for a in arrivals)
    assert not w.duplicated(KEY).any()


def test_crash_and_resume_gives_identical_results(stream):
    _, broker, _ = stream
    ref = clean_run(broker).table("window_agg").drop(columns="emitted_at_ms") \
        .sort_values(KEY).reset_index(drop=True)
    s = DuckDBSink()
    for crash in (1_234, 2_500, None):
        try:
            run(broker.consumer(), s, "orders", checkpoint_every=700, crash_after=crash)
        except SimulatedCrash:
            pass
    got = s.table("window_agg").drop(columns="emitted_at_ms").sort_values(KEY).reset_index(drop=True)
    assert got.equals(ref)


def test_resume_starts_from_committed_offsets(stream):
    _, broker, _ = stream
    s = DuckDBSink()
    with pytest.raises(SimulatedCrash):
        run(broker.consumer(), s, "orders", checkpoint_every=1_000, crash_after=2_500)
    offsets, state = s.load_checkpoint("orders")
    assert sum(offsets.values()) == 2_000      # last checkpoint, not the crash point
    assert state is not None
