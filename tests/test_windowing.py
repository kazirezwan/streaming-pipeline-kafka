from stream.events import OrderEvent
from stream.windowing import TumblingWindows


def ev(i, ts, cat="books", amount=10.0):
    return OrderEvent(f"e{i}", ts, cat, amount)


def test_window_fires_only_after_watermark_passes_end():
    w = TumblingWindows(window_ms=10_000, allowed_lateness_ms=2_000, partitions=(0,))
    assert w.process(ev(1, 1_000), 0, 1_100)[0] == []
    assert w.process(ev(2, 11_000), 0, 11_100)[0] == []      # watermark 9_000 < 10_000
    fired, _ = w.process(ev(3, 12_500), 0, 12_600)           # watermark 10_500 >= 10_000
    assert [(r.window_start_ms, r.orders) for r in fired] == [(0, 1)]


def test_slow_partition_holds_back_the_watermark():
    w = TumblingWindows(window_ms=10_000, allowed_lateness_ms=0, partitions=(0, 1))
    w.process(ev(1, 1_000), 0, 1_000)
    fired, _ = w.process(ev(2, 50_000), 0, 50_000)
    assert fired == []                                        # partition 1 silent -> no watermark
    fired, _ = w.process(ev(3, 5_000), 1, 50_001)            # min(50_000, 5_000) = 5_000
    assert fired == []
    fired, _ = w.process(ev(4, 20_000), 1, 50_002)
    assert [r.window_start_ms for r in fired] == [0]


def test_duplicate_is_dropped():
    w = TumblingWindows(partitions=(0,))
    w.process(ev(1, 1_000), 0, 1_000)
    w.process(ev(1, 1_000), 0, 1_500)
    assert w.stats.duplicates == 1
    out = w.flush(2_000)
    assert out[0].orders == 1


def test_event_for_closed_window_goes_to_side_output():
    w = TumblingWindows(window_ms=10_000, allowed_lateness_ms=0, partitions=(0,))
    w.process(ev(1, 1_000), 0, 1_000)
    fired, _ = w.process(ev(2, 15_000), 0, 15_000)
    assert [r.window_start_ms for r in fired] == [0]
    fired, late = w.process(ev(3, 2_000), 0, 15_100)          # belongs to the emitted window
    assert fired == [] and late is not None and late.window_start_ms == 0
    assert w.stats.late == 1


def test_snapshot_restore_round_trip():
    w = TumblingWindows(partitions=(0, 1))
    w.process(ev(1, 1_000), 0, 1_000)
    w.process(ev(2, 3_000, "grocery", 5.5), 1, 3_000)
    w2 = TumblingWindows(partitions=(0, 1))
    w2.restore(w.snapshot())
    assert w2.snapshot() == w.snapshot()
    assert [(r.category, r.revenue) for r in w2.flush(9_000)] == [("books", 10.0), ("grocery", 5.5)]
