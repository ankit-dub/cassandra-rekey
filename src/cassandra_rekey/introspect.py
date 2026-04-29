"""Cassandra schema introspection + fingerprinting.

Reads ``system_schema`` to validate that the configured table actually has the
columns we're about to encrypt, that none of them are partition/clustering
columns or counters, and that none of them carry secondary indexes (which
would silently break after rekey).

A fingerprint is also computed and written to ``rekey_jobs.schema_fingerprint``
at plan time. The executor verifies the live fingerprint at chunk-claim time
and aborts if the schema drifted under it (an ALTER TABLE landed mid-rekey).
"""

import hashlib
from dataclasses import dataclass

from cassandra.cluster import Session

from cassandra_rekey.config import TableConfig


@dataclass(frozen=True)
class TableSchema:
    keyspace: str
    name: str
    partition_key: tuple[str, ...]
    clustering_key: tuple[str, ...]
    columns: dict[str, str]  # name -> CQL type
    indexed_columns: frozenset[str]
    has_counter: bool

    def fingerprint(self) -> str:
        """Stable hash over schema bits we care about for rekey safety."""
        parts = [
            f"ks={self.keyspace}",
            f"name={self.name}",
            f"pk={','.join(self.partition_key)}",
            f"ck={','.join(self.clustering_key)}",
            "cols=" + ",".join(f"{k}:{v}" for k, v in sorted(self.columns.items())),
            f"idx={','.join(sorted(self.indexed_columns))}",
            f"counter={int(self.has_counter)}",
        ]
        return hashlib.sha256("|".join(parts).encode()).hexdigest()


def introspect(session: Session, keyspace: str, table: str) -> TableSchema:
    cols = list(
        session.execute(
            "SELECT column_name, type, kind FROM system_schema.columns "
            "WHERE keyspace_name=%s AND table_name=%s",
            (keyspace, table),
        )
    )
    if not cols:
        raise ValueError(f"table {keyspace}.{table} not found")

    pk = tuple(c.column_name for c in cols if c.kind == "partition_key")
    ck = tuple(c.column_name for c in cols if c.kind == "clustering")
    columns = {c.column_name: c.type for c in cols}
    has_counter = any(c.type == "counter" for c in cols)

    indexed = frozenset(
        r.options["target"]
        for r in session.execute(
            "SELECT options FROM system_schema.indexes "
            "WHERE keyspace_name=%s AND table_name=%s",
            (keyspace, table),
        )
        if r.options and "target" in r.options
    )

    return TableSchema(
        keyspace=keyspace,
        name=table,
        partition_key=pk,
        clustering_key=ck,
        columns=columns,
        indexed_columns=indexed,
        has_counter=has_counter,
    )


def validate(schema: TableSchema, table_cfg: TableConfig) -> list[str]:
    """Return a list of human-readable problems. Empty list = OK."""
    problems: list[str] = []

    cfg_pk = tuple(table_cfg.partition_key)
    cfg_ck = tuple(table_cfg.clustering_key)
    if cfg_pk != schema.partition_key:
        problems.append(
            f"partition_key mismatch: config={cfg_pk} actual={schema.partition_key}"
        )
    if cfg_ck and cfg_ck != schema.clustering_key:
        problems.append(
            f"clustering_key mismatch: config={cfg_ck} actual={schema.clustering_key}"
        )

    for col in table_cfg.encrypted_columns:
        if col not in schema.columns:
            problems.append(f"encrypted column '{col}' not present in table")
            continue
        if schema.columns[col] == "counter":
            problems.append(f"encrypted column '{col}' is a counter (cannot SET)")
        if col in schema.indexed_columns:
            problems.append(
                f"encrypted column '{col}' has a secondary index — rekey would "
                "leave stale entries; drop+rebuild the index after rekey or skip"
            )

    if "key_version" not in schema.columns:
        problems.append(
            "table is missing required 'key_version' column "
            "(add: ALTER TABLE ... ADD key_version text)"
        )

    return problems
