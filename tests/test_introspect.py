from cassandra_rekey.config import TableConfig
from cassandra_rekey.introspect import TableSchema, validate


def _schema(**overrides) -> TableSchema:
    base = dict(
        keyspace="app",
        name="users",
        partition_key=("tenant_id", "user_id"),
        clustering_key=("event_time",),
        columns={
            "tenant_id": "uuid",
            "user_id": "uuid",
            "event_time": "timestamp",
            "ssn": "blob",
            "email": "blob",
            "key_version": "text",
        },
        indexed_columns=frozenset(),
        has_counter=False,
    )
    base.update(overrides)
    return TableSchema(**base)


def _cfg(**overrides) -> TableConfig:
    base = dict(
        name="users",
        partition_key=["tenant_id", "user_id"],
        clustering_key=["event_time"],
        encrypted_columns=["ssn", "email"],
    )
    base.update(overrides)
    return TableConfig(**base)


def test_validate_clean_schema():
    assert validate(_schema(), _cfg()) == []


def test_validate_partition_key_mismatch():
    schema = _schema(partition_key=("tenant_id",))
    problems = validate(schema, _cfg())
    assert any("partition_key mismatch" in p for p in problems)


def test_validate_missing_encrypted_column():
    schema = _schema(columns={"tenant_id": "uuid", "user_id": "uuid", "event_time": "timestamp",
                              "key_version": "text"})
    problems = validate(schema, _cfg())
    assert any("ssn" in p and "not present" in p for p in problems)


def test_validate_missing_key_version_column():
    schema = _schema(columns={
        "tenant_id": "uuid", "user_id": "uuid", "event_time": "timestamp",
        "ssn": "blob", "email": "blob",
    })
    problems = validate(schema, _cfg())
    assert any("key_version" in p for p in problems)


def test_validate_rejects_indexed_encrypted_column():
    schema = _schema(indexed_columns=frozenset({"ssn"}))
    problems = validate(schema, _cfg())
    assert any("ssn" in p and "secondary index" in p for p in problems)


def test_validate_rejects_counter_encrypted_column():
    schema = _schema(columns={
        "tenant_id": "uuid", "user_id": "uuid", "event_time": "timestamp",
        "ssn": "counter", "email": "blob", "key_version": "text",
    })
    problems = validate(schema, _cfg())
    assert any("counter" in p for p in problems)


def test_fingerprint_is_stable_for_same_schema():
    a = _schema()
    b = _schema()
    assert a.fingerprint() == b.fingerprint()


def test_fingerprint_changes_when_column_added():
    base = _schema()
    altered = _schema(columns={**base.columns, "new_col": "text"})
    assert base.fingerprint() != altered.fingerprint()


def test_fingerprint_changes_when_index_added():
    base = _schema()
    altered = _schema(indexed_columns=frozenset({"email"}))
    assert base.fingerprint() != altered.fingerprint()
