"""Test reclaim_stuck_chunks with a fake Cassandra session.

The real query path is exercised against a live cluster in the integration
suite — here we just verify the cutoff math + LWT predicate.
"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

from cassandra_rekey.state import StateStore


class _Result:
    def __init__(self, applied: bool = True) -> None:
        self._row = SimpleNamespace(applied=applied)

    def one(self):
        return self._row

    def __iter__(self):
        return iter([])


class FakeSession:
    def __init__(self, rows: list) -> None:
        self.rows = rows
        self.executed: list[tuple[str, tuple]] = []

    def execute(self, query, params=()):
        sql = query if isinstance(query, str) else getattr(query, "query_string", "")
        self.executed.append((sql, params))
        if "SELECT chunk_id, status, updated_at" in sql:
            return iter(self.rows)
        if "UPDATE" in sql and "IF status" in sql:
            return _Result(applied=True)
        return _Result()


def _row(chunk_id: int, status: str, age_seconds: int):
    return SimpleNamespace(
        chunk_id=chunk_id,
        status=status,
        updated_at=datetime.now(UTC) - timedelta(seconds=age_seconds),
    )


def test_reclaim_only_running_past_cutoff():
    rows = [
        _row(0, "RUNNING", age_seconds=10),     # too fresh
        _row(1, "RUNNING", age_seconds=900),    # stale → reclaim
        _row(2, "DONE", age_seconds=900),       # not RUNNING → skip
        _row(3, "PENDING", age_seconds=900),    # not RUNNING → skip
        _row(4, "RUNNING", age_seconds=900),    # stale → reclaim
    ]
    sess = FakeSession(rows)
    state = StateStore(sess, "rekey_meta")  # type: ignore[arg-type]
    n = state.reclaim_stuck_chunks(uuid4(), "users", stuck_after_seconds=300)
    assert n == 2
    update_calls = [c for c in sess.executed if "UPDATE" in c[0]]
    assert len(update_calls) == 2
    chunk_ids = sorted(c[1][4] for c in update_calls)
    assert chunk_ids == [1, 4]


def test_reclaim_handles_null_updated_at():
    rows = [
        SimpleNamespace(chunk_id=0, status="RUNNING", updated_at=None),
    ]
    sess = FakeSession(rows)
    state = StateStore(sess, "rekey_meta")  # type: ignore[arg-type]
    assert state.reclaim_stuck_chunks(uuid4(), "users", stuck_after_seconds=300) == 0


def test_reclaim_returns_zero_when_nothing_stuck():
    sess = FakeSession([_row(0, "RUNNING", age_seconds=10)])
    state = StateStore(sess, "rekey_meta")  # type: ignore[arg-type]
    assert state.reclaim_stuck_chunks(uuid4(), "users", stuck_after_seconds=300) == 0
