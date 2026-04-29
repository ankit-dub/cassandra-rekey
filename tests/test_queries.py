from cassandra_rekey.config import TableConfig
from cassandra_rekey.queries import select_chunk, update_row


def _table(**overrides) -> TableConfig:
    base = dict(
        name="users",
        partition_key=["tenant_id", "user_id"],
        clustering_key=["event_time"],
        encrypted_columns=["ssn", "email"],
    )
    base.update(overrides)
    return TableConfig(**base)


def test_select_uses_full_partition_key_in_token():
    sql = select_chunk("app", _table(), end_inclusive=False)
    assert "token(tenant_id, user_id) >= ?" in sql
    assert "token(tenant_id, user_id) < ?" in sql


def test_select_inclusive_for_last_chunk():
    sql = select_chunk("app", _table(), end_inclusive=True)
    assert "token(tenant_id, user_id) <= ?" in sql


def test_select_includes_clustering_and_encrypted_cols():
    sql = select_chunk("app", _table(), end_inclusive=False)
    for col in ("tenant_id", "user_id", "event_time", "key_version", "ssn", "email"):
        assert col in sql


def test_select_includes_ttl_and_writetime_aliases_when_requested():
    sql = select_chunk(
        "app", _table(), end_inclusive=False, preserve_ttl=True, preserve_writetime=True
    )
    assert "TTL(ssn) AS ssn_ttl" in sql
    assert "WRITETIME(email) AS email_wt" in sql


def test_select_omits_ttl_writetime_when_not_requested():
    sql = select_chunk("app", _table(), end_inclusive=False)
    assert "TTL(" not in sql
    assert "WRITETIME(" not in sql


def test_update_where_includes_full_primary_key():
    sql = update_row("app", _table())
    assert "WHERE tenant_id = ? AND user_id = ? AND event_time = ?" in sql


def test_update_uses_timestamp_and_ttl_when_preserving():
    sql = update_row("app", _table(), use_timestamp=True, use_ttl=True)
    assert "USING TIMESTAMP ? AND TTL ?" in sql


def test_update_appends_lwt_guard():
    sql = update_row("app", _table(), lwt_guard=True)
    assert sql.endswith("IF key_version = ?")


def test_update_no_clustering_table():
    t = _table(clustering_key=[])
    sql = update_row("app", t)
    assert "WHERE tenant_id = ? AND user_id = ?" in sql
    assert "event_time" not in sql
