import asyncio
import logging
import time
from dataclasses import dataclass
from uuid import UUID

from cassandra.cluster import Session
from cassandra.query import SimpleStatement

from cassandra_rekey.backpressure import BackpressureMonitor
from cassandra_rekey.config import ExecutionConfig, TableConfig
from cassandra_rekey.crypto.base import EncryptProvider
from cassandra_rekey.planner import MURMUR3_MAX
from cassandra_rekey.state import StateStore

log = logging.getLogger(__name__)


@dataclass
class ChunkResult:
    chunk_id: int
    rows_processed: int
    rows_skipped: int
    paused: bool = False


class TableRekeyer:
    """Re-encrypts a single table by claiming chunks from the state store."""

    def __init__(
        self,
        session: Session,
        keyspace: str,
        table: TableConfig,
        provider: EncryptProvider,
        state: StateStore,
        exec_cfg: ExecutionConfig,
        monitor: BackpressureMonitor | None = None,
    ) -> None:
        self._s = session
        self._ks = keyspace
        self._table = table
        self._provider = provider
        self._state = state
        self._cfg = exec_cfg
        self._monitor = monitor
        self._pk_cols = ", ".join(table.primary_key)
        self._enc_cols = list(table.encrypted_columns)
        self._select_cols = (
            f"{self._pk_cols}, key_version, " + ", ".join(self._enc_cols)
        )

    def _select_stmt(self, end_inclusive: bool) -> str:
        op = "<=" if end_inclusive else "<"
        first_pk = self._table.primary_key[0]
        return (
            f"SELECT {self._select_cols} FROM {self._ks}.{self._table.name} "
            f"WHERE token({first_pk}) >= %s AND token({first_pk}) {op} %s"
        )

    def _update_stmt(self) -> str:
        set_clause = ", ".join(f"{c} = %s" for c in self._enc_cols)
        where_clause = " AND ".join(f"{c} = %s" for c in self._table.primary_key)
        return (
            f"UPDATE {self._ks}.{self._table.name} "
            f"SET {set_clause}, key_version = %s "
            f"WHERE {where_clause}"
        )

    async def run_chunk(
        self,
        job_id: UUID,
        chunk_id: int,
        start_token: int,
        end_token: int,
    ) -> ChunkResult:
        if self._state.is_paused(job_id, self._table.name):
            log.info("chunk %s skipped — job paused", chunk_id)
            return ChunkResult(chunk_id=chunk_id, rows_processed=0, rows_skipped=0, paused=True)

        if not self._state.claim_chunk(job_id, self._table.name, chunk_id):
            log.debug("chunk %s already claimed", chunk_id)
            return ChunkResult(chunk_id=chunk_id, rows_processed=0, rows_skipped=0)

        end_inclusive = end_token == MURMUR3_MAX
        select_sql = self._select_stmt(end_inclusive)
        update_sql = self._update_stmt()
        target_version = self._provider.key_version

        rows_processed = 0
        rows_skipped = 0
        loop = asyncio.get_running_loop()

        try:
            stmt = SimpleStatement(select_sql, fetch_size=self._cfg.page_size)
            t0 = time.perf_counter()
            result = await loop.run_in_executor(
                None, lambda: self._s.execute(stmt, (start_token, end_token))
            )
            self._record_latency(t0)

            for row in result:
                if getattr(row, "key_version", None) == target_version:
                    rows_skipped += 1
                    continue

                new_values = []
                for col in self._enc_cols:
                    ct = getattr(row, col)
                    if ct is None:
                        new_values.append(None)
                        continue
                    pt = self._provider.decrypt(bytes(ct))
                    new_values.append(self._provider.encrypt(pt))

                if not self._cfg.dry_run:
                    pk_values = [getattr(row, c) for c in self._table.primary_key]
                    t1 = time.perf_counter()
                    await loop.run_in_executor(
                        None,
                        lambda v=new_values, p=pk_values: self._s.execute(
                            update_sql, (*v, target_version, *p)
                        ),
                    )
                    self._record_latency(t1)
                rows_processed += 1

            self._state.finish_chunk(job_id, self._table.name, chunk_id, rows_processed)
            return ChunkResult(
                chunk_id=chunk_id, rows_processed=rows_processed, rows_skipped=rows_skipped
            )
        except Exception as e:
            log.exception("chunk %s failed", chunk_id)
            self._state.fail_chunk(
                job_id,
                self._table.name,
                chunk_id,
                attempt=1,
                error=str(e),
                terminal=False,
            )
            raise

    def _record_latency(self, started_at: float) -> None:
        if self._monitor is not None:
            self._monitor.record((time.perf_counter() - started_at) * 1000.0)


async def run_table(
    rekeyer: TableRekeyer,
    job_id: UUID,
    table_name: str,
    pending: list[tuple[int, int, int]],
    state: StateStore,
    monitor: BackpressureMonitor | None,
    workers: int,
) -> list[ChunkResult]:
    """Drives chunks through a permit-bounded worker pool, honoring pause + backpressure."""
    sem = asyncio.Semaphore(workers)
    results: list[ChunkResult] = []

    async def _bound(c: tuple[int, int, int]) -> ChunkResult:
        async with sem:
            if state.is_paused(job_id, table_name):
                return ChunkResult(chunk_id=c[0], rows_processed=0, rows_skipped=0, paused=True)
            await _await_permits(monitor, workers)
            return await rekeyer.run_chunk(job_id, c[0], c[1], c[2])

    for batch in _batches(pending, workers):
        coros = [_bound(c) for c in batch]
        results.extend(await asyncio.gather(*coros, return_exceptions=False))
        if state.is_paused(job_id, table_name):
            log.info("table %s paused — stopping batch loop", table_name)
            break
    return results


async def _await_permits(monitor: BackpressureMonitor | None, max_permits: int) -> None:
    if monitor is None:
        return
    while monitor.permits() < 1:
        await asyncio.sleep(0.5)


def _batches(items: list[tuple[int, int, int]], size: int) -> list[list[tuple[int, int, int]]]:
    if size < 1:
        size = 1
    return [items[i : i + size] for i in range(0, len(items), size)]
