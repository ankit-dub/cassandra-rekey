"""Pure CQL builders.

Lives apart from ``executor.py`` so query generation can be unit-tested without
a Cassandra session. Every builder returns a parameterized statement string —
no values are interpolated.
"""

from cassandra_rekey.config import TableConfig


def select_chunk(
    keyspace: str,
    table: TableConfig,
    end_inclusive: bool,
    *,
    preserve_ttl: bool = False,
    preserve_writetime: bool = False,
) -> str:
    """SELECT for a token range, returning PK + clustering + encrypted cols.

    When ``preserve_ttl`` / ``preserve_writetime`` are set, the SELECT also
    requests ``TTL(col)`` / ``WRITETIME(col)`` for each encrypted column so the
    UPDATE can reapply them.
    """
    pk_cols = table.all_pk
    extra = ["key_version"]
    for c in table.encrypted_columns:
        extra.append(c)
        if preserve_ttl:
            extra.append(f"TTL({c}) AS {c}_ttl")
        if preserve_writetime:
            extra.append(f"WRITETIME({c}) AS {c}_wt")

    select_list = ", ".join([*pk_cols, *extra])
    pk_tuple = ", ".join(table.partition_key)
    op = "<=" if end_inclusive else "<"
    return (
        f"SELECT {select_list} FROM {keyspace}.{table.name} "
        f"WHERE token({pk_tuple}) >= ? AND token({pk_tuple}) {op} ?"
    )


def update_row(
    keyspace: str,
    table: TableConfig,
    *,
    use_timestamp: bool = False,
    use_ttl: bool = False,
    lwt_guard: bool = False,
) -> str:
    """UPDATE setting encrypted cols + key_version, scoped to the full primary key.

    ``USING TIMESTAMP ? AND TTL ?`` clauses are appended only when the
    corresponding flag is set, mirroring the read-side preservation choices.
    ``IF key_version = ?`` adds an LWT guard rejecting concurrent app writes
    that already advanced the row to the new key.
    """
    set_clause = ", ".join(f"{c} = ?" for c in table.encrypted_columns)
    set_clause += ", key_version = ?"
    where_clause = " AND ".join(f"{c} = ?" for c in table.all_pk)

    using_parts: list[str] = []
    if use_timestamp:
        using_parts.append("TIMESTAMP ?")
    if use_ttl:
        using_parts.append("TTL ?")
    using = f" USING {' AND '.join(using_parts)}" if using_parts else ""

    sql = f"UPDATE {keyspace}.{table.name}{using} SET {set_clause} WHERE {where_clause}"
    if lwt_guard:
        sql += " IF key_version = ?"
    return sql
