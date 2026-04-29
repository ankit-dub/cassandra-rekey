"""Logic tests for executor pause behaviour using fake state + rekeyer."""

import asyncio
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from cassandra_rekey.executor import ChunkResult, run_table


class FakeState:
    def __init__(self, paused: bool = False) -> None:
        self.paused = paused
        self.pause_after_call: int | None = None
        self._calls = 0

    def is_paused(self, job_id, table_name) -> bool:
        self._calls += 1
        if self.pause_after_call is not None and self._calls >= self.pause_after_call:
            return True
        return self.paused


class FakeRekeyer:
    def __init__(self) -> None:
        self.calls: list[int] = []

    async def run_chunk(self, job_id, chunk_id, start, end) -> ChunkResult:
        self.calls.append(chunk_id)
        return ChunkResult(chunk_id=chunk_id, rows_processed=1, rows_skipped=0)


@pytest.mark.asyncio
async def test_run_table_skips_when_paused_upfront():
    state = FakeState(paused=True)
    rekeyer = FakeRekeyer()
    pending = [(0, 0, 100), (1, 100, 200), (2, 200, 300)]
    results = await run_table(
        rekeyer=rekeyer,  # type: ignore[arg-type]
        job_id=uuid4(),
        table_name="t",
        pending=pending,
        state=state,  # type: ignore[arg-type]
        monitor=None,
        workers=2,
    )
    assert all(r.paused for r in results)
    assert rekeyer.calls == []


@pytest.mark.asyncio
async def test_run_table_stops_at_batch_boundary_after_pause():
    state = FakeState(paused=False)
    rekeyer = FakeRekeyer()
    # 4 chunks, batch size 2 → after first batch state flips paused, second batch skipped
    pending = [(0, 0, 100), (1, 100, 200), (2, 200, 300), (3, 300, 400)]

    pause_state = MagicMock(wraps=state)
    pause_state.is_paused.side_effect = [False, False, False, True, True, True, True]

    results = await run_table(
        rekeyer=rekeyer,  # type: ignore[arg-type]
        job_id=uuid4(),
        table_name="t",
        pending=pending,
        state=pause_state,
        monitor=None,
        workers=2,
    )
    # First batch ran, second batch should not have called run_chunk
    assert len(rekeyer.calls) <= 2


@pytest.mark.asyncio
async def test_run_table_completes_when_never_paused():
    state = FakeState(paused=False)
    rekeyer = FakeRekeyer()
    pending = [(i, i * 100, (i + 1) * 100) for i in range(5)]
    results = await run_table(
        rekeyer=rekeyer,  # type: ignore[arg-type]
        job_id=uuid4(),
        table_name="t",
        pending=pending,
        state=state,  # type: ignore[arg-type]
        monitor=None,
        workers=3,
    )
    assert sorted(rekeyer.calls) == [0, 1, 2, 3, 4]
    assert all(not r.paused for r in results)
