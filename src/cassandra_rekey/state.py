import contextlib
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID

from cassandra.cluster import Session
from cassandra.query import SimpleStatement

from cassandra_rekey.planner import TokenChunk


class ChunkStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    DONE = "DONE"
    FAILED = "FAILED"


class JobStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    DONE = "DONE"
    FAILED = "FAILED"


_DDL_KEYSPACE = """
CREATE KEYSPACE IF NOT EXISTS {ks}
WITH replication = {{'class': 'NetworkTopologyStrategy', '{dc}': 3}};
"""

_DDL_JOBS = """
CREATE TABLE IF NOT EXISTS {ks}.rekey_jobs (
    job_id uuid,
    table_name text,
    status text,
    total_chunks int,
    schema_fingerprint text,
    created_at timestamp,
    PRIMARY KEY (job_id, table_name)
);
"""

_DDL_JOBS_FINGERPRINT = (
    "ALTER TABLE {ks}.rekey_jobs ADD schema_fingerprint text"
)

_DDL_CHUNKS = """
CREATE TABLE IF NOT EXISTS {ks}.rekey_chunks (
    job_id uuid,
    table_name text,
    chunk_id int,
    start_token bigint,
    end_token bigint,
    status text,
    rows_processed int,
    attempt int,
    last_error text,
    updated_at timestamp,
    PRIMARY KEY ((job_id, table_name), chunk_id)
);
"""


class StateStore:
    """Cassandra-backed persistence for rekey job + chunk progress.

    All chunk transitions go through LWT to make worker claims race-safe across
    a multi-replica executor deployment.
    """

    def __init__(self, session: Session, keyspace: str) -> None:
        self._s = session
        self._ks = keyspace

    def init_schema(self, local_dc: str) -> None:
        self._s.execute(SimpleStatement(_DDL_KEYSPACE.format(ks=self._ks, dc=local_dc)))
        self._s.execute(SimpleStatement(_DDL_JOBS.format(ks=self._ks)))
        self._s.execute(SimpleStatement(_DDL_CHUNKS.format(ks=self._ks)))
        # ALTER for upgrade path from v0.1 → v0.2 (schema_fingerprint column).
        # Tolerate AlreadyExists / InvalidRequest by best-effort try.
        with contextlib.suppress(Exception):
            self._s.execute(SimpleStatement(_DDL_JOBS_FINGERPRINT.format(ks=self._ks)))

    def create_job(
        self,
        job_id: UUID,
        table_name: str,
        total_chunks: int,
        schema_fingerprint: str | None = None,
    ) -> None:
        self._s.execute(
            f"INSERT INTO {self._ks}.rekey_jobs "
            "(job_id, table_name, status, total_chunks, schema_fingerprint, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s) IF NOT EXISTS",
            (
                job_id,
                table_name,
                JobStatus.PENDING.value,
                total_chunks,
                schema_fingerprint,
                datetime.now(UTC),
            ),
        )

    def get_schema_fingerprint(self, job_id: UUID, table_name: str) -> str | None:
        row = self._s.execute(
            f"SELECT schema_fingerprint FROM {self._ks}.rekey_jobs "
            "WHERE job_id = %s AND table_name = %s",
            (job_id, table_name),
        ).one()
        if row is None:
            return None
        return row.schema_fingerprint

    def insert_chunks(self, job_id: UUID, table_name: str, chunks: list[TokenChunk]) -> None:
        stmt = self._s.prepare(
            f"INSERT INTO {self._ks}.rekey_chunks "
            "(job_id, table_name, chunk_id, start_token, end_token, status, "
            " rows_processed, attempt, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, 0, 0, ?) IF NOT EXISTS"
        )
        now = datetime.now(UTC)
        for c in chunks:
            self._s.execute(
                stmt,
                (
                    job_id,
                    table_name,
                    c.chunk_id,
                    c.start_token,
                    c.end_token,
                    ChunkStatus.PENDING.value,
                    now,
                ),
            )

    def claim_chunk(self, job_id: UUID, table_name: str, chunk_id: int) -> bool:
        """Atomically transition a chunk from PENDING → RUNNING. Returns True if claimed."""
        result = self._s.execute(
            f"UPDATE {self._ks}.rekey_chunks "
            "SET status = %s, updated_at = %s "
            "WHERE job_id = %s AND table_name = %s AND chunk_id = %s "
            "IF status = %s",
            (
                ChunkStatus.RUNNING.value,
                datetime.now(UTC),
                job_id,
                table_name,
                chunk_id,
                ChunkStatus.PENDING.value,
            ),
        )
        return bool(result.one().applied)

    def finish_chunk(
        self,
        job_id: UUID,
        table_name: str,
        chunk_id: int,
        rows_processed: int,
    ) -> None:
        self._s.execute(
            f"UPDATE {self._ks}.rekey_chunks "
            "SET status = %s, rows_processed = %s, updated_at = %s "
            "WHERE job_id = %s AND table_name = %s AND chunk_id = %s",
            (
                ChunkStatus.DONE.value,
                rows_processed,
                datetime.now(UTC),
                job_id,
                table_name,
                chunk_id,
            ),
        )

    def fail_chunk(
        self,
        job_id: UUID,
        table_name: str,
        chunk_id: int,
        attempt: int,
        error: str,
        terminal: bool,
    ) -> None:
        new_status = ChunkStatus.FAILED if terminal else ChunkStatus.PENDING
        self._s.execute(
            f"UPDATE {self._ks}.rekey_chunks "
            "SET status = %s, attempt = %s, last_error = %s, updated_at = %s "
            "WHERE job_id = %s AND table_name = %s AND chunk_id = %s",
            (
                new_status.value,
                attempt,
                error[:1000],
                datetime.now(UTC),
                job_id,
                table_name,
                chunk_id,
            ),
        )

    def set_job_status(self, job_id: UUID, table_name: str, status: JobStatus) -> None:
        self._s.execute(
            f"UPDATE {self._ks}.rekey_jobs SET status = %s "
            "WHERE job_id = %s AND table_name = %s",
            (status.value, job_id, table_name),
        )

    def get_job_status(self, job_id: UUID, table_name: str) -> JobStatus | None:
        row = self._s.execute(
            f"SELECT status FROM {self._ks}.rekey_jobs "
            "WHERE job_id = %s AND table_name = %s",
            (job_id, table_name),
        ).one()
        if row is None:
            return None
        return JobStatus(row.status)

    def is_paused(self, job_id: UUID, table_name: str) -> bool:
        return self.get_job_status(job_id, table_name) == JobStatus.PAUSED

    def reclaim_stuck_chunks(
        self,
        job_id: UUID,
        table_name: str,
        stuck_after_seconds: int,
    ) -> int:
        """Transition chunks RUNNING for too long back to PENDING. Returns count reclaimed.

        ``updated_at`` is the contract: the executor refreshes it on claim, and a
        chunk that has not been touched within ``stuck_after_seconds`` is assumed
        orphaned by a crashed worker.
        """
        from datetime import timedelta

        now = datetime.now(UTC)
        cutoff = now - timedelta(seconds=stuck_after_seconds)
        rows = self._s.execute(
            f"SELECT chunk_id, status, updated_at FROM {self._ks}.rekey_chunks "
            "WHERE job_id = %s AND table_name = %s",
            (job_id, table_name),
        )
        reclaimed = 0
        for r in rows:
            if r.status != ChunkStatus.RUNNING.value:
                continue
            if r.updated_at is None or r.updated_at >= cutoff:
                continue
            result = self._s.execute(
                f"UPDATE {self._ks}.rekey_chunks "
                "SET status = %s, updated_at = %s "
                "WHERE job_id = %s AND table_name = %s AND chunk_id = %s "
                "IF status = %s",
                (
                    ChunkStatus.PENDING.value,
                    now,
                    job_id,
                    table_name,
                    r.chunk_id,
                    ChunkStatus.RUNNING.value,
                ),
            )
            if result.one().applied:
                reclaimed += 1
        return reclaimed

    def pending_chunks(self, job_id: UUID, table_name: str) -> list[tuple[int, int, int]]:
        """Returns (chunk_id, start_token, end_token) for chunks still to run."""
        rows = self._s.execute(
            f"SELECT chunk_id, start_token, end_token, status "
            f"FROM {self._ks}.rekey_chunks "
            "WHERE job_id = %s AND table_name = %s",
            (job_id, table_name),
        )
        return [
            (r.chunk_id, r.start_token, r.end_token)
            for r in rows
            if r.status in (ChunkStatus.PENDING.value, ChunkStatus.FAILED.value)
        ]

    def job_progress(self, job_id: UUID, table_name: str) -> dict[str, int]:
        rows = self._s.execute(
            f"SELECT status FROM {self._ks}.rekey_chunks "
            "WHERE job_id = %s AND table_name = %s",
            (job_id, table_name),
        )
        counts: dict[str, int] = {s.value: 0 for s in ChunkStatus}
        for r in rows:
            counts[r.status] = counts.get(r.status, 0) + 1
        return counts
