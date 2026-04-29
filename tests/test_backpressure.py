import pytest

from cassandra_rekey.backpressure import BackpressureMonitor


def test_starts_at_max_permits():
    m = BackpressureMonitor(max_permits=8, threshold_ms=50.0)
    assert m.permits() == 8


def test_halves_permits_above_threshold():
    m = BackpressureMonitor(max_permits=8, threshold_ms=50.0)
    for _ in range(10):
        m.record(200.0)
    assert m.permits() < 8
    assert m.permits() >= 1


def test_steps_back_up_after_recovery():
    m = BackpressureMonitor(max_permits=8, threshold_ms=50.0)
    for _ in range(20):
        m.record(500.0)
    throttled = m.permits()
    for _ in range(40):
        m.record(5.0)
    assert m.permits() > throttled


def test_min_permits_floor():
    m = BackpressureMonitor(max_permits=4, threshold_ms=10.0, min_permits=2)
    for _ in range(50):
        m.record(1000.0)
    assert m.permits() >= 2


def test_invalid_max_permits():
    with pytest.raises(ValueError):
        BackpressureMonitor(max_permits=0, threshold_ms=10.0)


def test_invalid_min_permits():
    with pytest.raises(ValueError):
        BackpressureMonitor(max_permits=4, threshold_ms=10.0, min_permits=5)


def test_ewma_smoothing():
    m = BackpressureMonitor(max_permits=8, threshold_ms=100.0)
    m.record(10.0)
    m.record(200.0)
    # EWMA pulls toward latest sample but does not jump fully
    assert 10.0 < m.latency_ms < 200.0
