"""End-to-end rekey flow against a real Cassandra container.

Requires Docker + ``testcontainers[cassandra]``. Skipped automatically when
unavailable so the suite still runs in plain unit-test environments.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING

import pytest
from cryptography.fernet import Fernet

from cassandra_rekey.config import (
    ClusterConfig,
    ExecutionConfig,
    ProviderConfig,
    RekeyConfig,
    StateConfig,
    TableConfig,
)
from cassandra_rekey.crypto.fernet import FernetProvider
from cassandra_rekey.executor import TableRekeyer, run_table
from cassandra_rekey.introspect import introspect, validate
from cassandra_rekey.planner import split_token_range
from cassandra_rekey.state import StateStore

if TYPE_CHECKING:
    from cassandra.cluster import Session

pytestmark = pytest.mark.integration


APP_KS = "app_data"
META_KS = "rekey_meta"
TABLE = "users"
ROW_COUNT = 200
CHUNK_COUNT = 16


def _ddl(session: Session) -> None:
    session.execute(
        f"CREATE KEYSPACE IF NOT EXISTS {APP_KS} "
        "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
    )
    session.execute(
        f"CREATE TABLE IF NOT EXISTS {APP_KS}.{TABLE} ("
        "tenant_id uuid, user_id uuid, ssn blob, email blob, key_version text, "
        "PRIMARY KEY ((tenant_id, user_id))"
        ")"
    )


def _seed(session: Session, old_key: bytes) -> list[tuple[uuid.UUID, uuid.UUID, bytes, bytes]]:
    cipher = Fernet(old_key)
    rows = []
    insert = session.prepare(
        f"INSERT INTO {APP_KS}.{TABLE} (tenant_id, user_id, ssn, email, key_version) "
        "VALUES (?, ?, ?, ?, ?)"
    )
    for i in range(ROW_COUNT):
        tid = uuid.uuid4()
        uid = uuid.uuid4()
        ssn_pt = f"ssn-{i}".encode()
        email_pt = f"user{i}@example.com".encode()
        ssn_ct = cipher.encrypt(ssn_pt)
        email_ct = cipher.encrypt(email_pt)
        session.execute(insert, (tid, uid, ssn_ct, email_ct, "v1"))
        rows.append((tid, uid, ssn_pt, email_pt))
    return rows


def _build_cfg(host: str, port: int) -> RekeyConfig:
    return RekeyConfig(
        cluster=ClusterConfig(
            contact_points=[host], port=port, local_dc="datacenter1", keyspace=APP_KS
        ),
        state=StateConfig(keyspace=META_KS),
        provider=ProviderConfig(type="fernet", new_key_version="v2", old_key_version="v1"),
        tables=[
            TableConfig(
                name=TABLE,
                partition_key=["tenant_id", "user_id"],
                encrypted_columns=["ssn", "email"],
                chunks=CHUNK_COUNT,
                consistency={"read": "ONE", "write": "ONE"},
            )
        ],
        execution=ExecutionConfig(workers=4, page_size=50),
    )


def test_full_rekey_flow(session: Session, cassandra_container: tuple[str, int]) -> None:
    host, port = cassandra_container
    old_key = Fernet.generate_key()
    new_key = Fernet.generate_key()

    _ddl(session)
    expected = _seed(session, old_key)

    cfg = _build_cfg(host, port)
    # State store needs replication that works on single-node container.
    session.execute(
        f"CREATE KEYSPACE IF NOT EXISTS {META_KS} "
        "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
    )
    state = StateStore(session, META_KS)
    state.init_schema("datacenter1")  # ALTER swallowed on already-applied schema

    # Validate live schema matches config
    schema = introspect(session, APP_KS, TABLE)
    assert validate(schema, cfg.tables[0]) == []

    job_id = uuid.uuid4()
    chunks = split_token_range(CHUNK_COUNT)
    state.create_job(job_id, TABLE, len(chunks), schema_fingerprint=schema.fingerprint())
    state.insert_chunks(job_id, TABLE, chunks)

    provider = FernetProvider(old_key, new_key, "v2")
    rekeyer = TableRekeyer(
        session,
        APP_KS,
        cfg.tables[0],
        provider,
        state,
        cfg.execution,
        old_key_version="v1",
    )
    pending = state.pending_chunks(job_id, TABLE)
    assert len(pending) == CHUNK_COUNT

    results = asyncio.run(
        run_table(rekeyer, job_id, TABLE, pending, state, monitor=None, workers=4)
    )
    assert sum(r.rows_processed for r in results) == ROW_COUNT

    # Every row must now decrypt under the new key + carry key_version=v2.
    new_cipher = Fernet(new_key)
    rows = list(
        session.execute(
            f"SELECT tenant_id, user_id, ssn, email, key_version FROM {APP_KS}.{TABLE}"
        )
    )
    assert len(rows) == ROW_COUNT
    by_pk = {(r.tenant_id, r.user_id): r for r in rows}
    for tid, uid, ssn_pt, email_pt in expected:
        r = by_pk[(tid, uid)]
        assert r.key_version == "v2"
        assert new_cipher.decrypt(bytes(r.ssn)) == ssn_pt
        assert new_cipher.decrypt(bytes(r.email)) == email_pt

    # Re-running is idempotent — every row is now skipped.
    state.insert_chunks(job_id, TABLE, chunks)  # no-op IF NOT EXISTS
    pending2 = state.pending_chunks(job_id, TABLE)
    assert pending2 == []  # all DONE
