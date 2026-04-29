import asyncio
import logging
import time
from dataclasses import dataclass
from uuid import UUID

from cassandra import ConsistencyLevel
from cassandra.cluster import Session
from cassandra.query import SimpleStatement

from cassandra_rekey.backpressure import BackpressureMonitor
from cassandra_rekey.config import ExecutionConfig, TableConfig
from cassandra_rekey.crypto.base import EncryptProvider
from cassandra_rekey.planner import MURMUR3_MAX
from cassandra_rekey.queries import select_chunk, update_row
from cassandra_rekey.state import StateStore

log = logging.getLogger(__name__)


@dataclass
class ChunkResult:
    chunk_id: int
    rows_processed: int
    rows_skipped: int
    rows_lwt_lost: int = 0
    paused: bool = False


def _cl(name: str) -> int:
    try:
        return getattr(ConsistencyLevel, name)
    except AttributeError as e:
        raise ValueError(f"unknown consistency level: {name}") from e


class TableRekeyer:
    """Re-encrypts a single table by claiming chunks from the state store.

    All Cassandra-facing concerns (queries, consistency level, TTL/writetime
    preservation, LWT race guard) collapse onto this class. The executor stays
    a thin scheduler over it.
    """

    def __init__(
        self,
        session: Session,
        keyspace: str,
        table: TableConfig,
        provider: EncryptProvider,
        state: StateStore,
        exec_cfg: ExecutionConfig,
        old_key_version: str,
        monitor: BackpressureMonitor | None = None,
    ) -> None:
        self._s = session
        self._ks = keyspace
        self._table = table
        self._provider = provider
        self._state = state
        self._cfg = exec_cfg
        self._monitor = monitor
        self._old_kv = old_key_version
        self._read_cl = _cl(table.consistency.read)
        self._write_cl = _cl(table.consistency.write)
        self._enc_cols = list(table.encrypted_columns)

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
        select_sql = select_chunk(
            self._ks,
            self._table,
            end_inclusive=end_inclusive,
            preserve_ttl=self._table.preserve_ttl,
            preserve_writetime=self._table.preserve_writetime,
        )
        update_sql = update_row(
            self._ks,
            self._table,
            use_timestamp=self._table.preserve_writetime,
            use_ttl=self._table.preserve_ttl,
            lwt_guard=self._table.use_lwt_guard,
        )
        target_version = self._provider.key_version

        rows_processed = 0
        rows_skipped = 0
        rows_lwt_lost = 0
        loop = asyncio.get_running_loop()

        try:
            select_stmt = self._s.prepare(select_sql)
            select_stmt.consistency_level = self._read_cl
            select_stmt.fetch_size = self._cfg.page_size
            update_stmt = self._s.prepare(update_sql)
            update_stmt.consistency_level = self._write_cl

            t0 = time.perf_counter()
            result = await loop.run_in_executor(
                None, lambda: self._s.execute(select_stmt, (start_token, end_token))
            )
            self._record_latency(t0)

            for row in result:
                outcome = await self._process_row(loop, row, update_stmt, target_version)
                if outcome == "rotated":
                    rows_processed += 1
                elif outcome == "skipped":
                    rows_skipped += 1
                elif outcome == "lwt_lost":
                    rows_lwt_lost += 1

            self._state.finish_chunk(job_id, self._table.name, chunk_id, rows_processed)
            return ChunkResult(
                chunk_id=chunk_id,
                rows_processed=rows_processed,
                rows_skipped=rows_skipped,
                rows_lwt_lost=rows_lwt_lost,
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

    async def _process_row(self, loop, row, update_stmt, target_version: str) -> str:
        # Already at target version → nothing to do
        if getattr(row, "key_version", None) == target_version:
            return "skipped"

        # Tombstone / fully-null encrypted payload → skip silently
        if all(getattr(row, c, None) is None for c in self._enc_cols):
            return "skipped"

        # Decrypt + re-encrypt each non-null encrypted column
        new_values: list[bytes | None] = []
        min_ttl: int | None = None
        max_writetime: int | None = None
        for col in self._enc_cols:
            ct = getattr(row, col)
            if ct is None:
                new_values.append(None)
            else:
                pt = self._provider.decrypt(bytes(ct))
                new_values.append(self._provider.encrypt(pt))

            if self._table.preserve_ttl:
                ttl_val = getattr(row, f"{col}_ttl", None)
                if ttl_val is not None and ttl_val > 0:
                    min_ttl = ttl_val if min_ttl is None else min(min_ttl, ttl_val)
            if self._table.preserve_writetime:
                wt_val = getattr(row, f"{col}_wt", None)
                if wt_val is not None:
                    max_writetime = (
                        wt_val if max_writetime is None else max(max_writetime, wt_val)
                    )

        if self._cfg.dry_run:
            return "rotated"

        params: list = list(new_values)
        params.append(target_version)
        # USING TIMESTAMP/TTL placeholders come BEFORE SET in CQL clause but
        # parameter order in the prepared statement still matches the textual
        # order: TIMESTAMP, TTL, then SET values, then WHERE values.
        leading: list = []
        if self._table.preserve_writetime and max_writetime is not None:
            leading.append(max_writetime)
        if self._table.preserve_ttl and min_ttl is not None:
            leading.append(min_ttl)
        pk_values = [getattr(row, c) for c in self._table.all_pk]
        full_params = (*leading, *params, *pk_values)
        if self._table.use_lwt_guard:
            full_params = (*full_params, self._old_kv)

        t1 = time.perf_counter()
        result = await loop.run_in_executor(
            None,
            lambda p=full_params: self._s.execute(update_stmt, p),
        )
        self._record_latency(t1)

        if self._table.use_lwt_guard:
            applied_row = result.one()
            if applied_row is not None and not getattr(applied_row, "applied", True):
                return "lwt_lost"
        return "rotated"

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
