import pytest

from cassandra_rekey.config import TableConfig


def test_legacy_primary_key_treated_as_partition_key():
    t = TableConfig(name="t", primary_key=["id"], encrypted_columns=["data"])
    assert t.partition_key == ["id"]
    assert t.clustering_key == []


def test_partition_and_clustering_kept_separate():
    t = TableConfig(
        name="t",
        partition_key=["a", "b"],
        clustering_key=["c"],
        encrypted_columns=["data"],
    )
    assert t.all_pk == ["a", "b", "c"]


def test_rejects_overlap_between_partition_and_clustering():
    with pytest.raises(Exception):
        TableConfig(
            name="t",
            partition_key=["a"],
            clustering_key=["a"],
            encrypted_columns=["data"],
        )


def test_rejects_encrypted_column_in_primary_key():
    with pytest.raises(Exception):
        TableConfig(
            name="t",
            partition_key=["id"],
            encrypted_columns=["id"],
        )


def test_requires_partition_key():
    with pytest.raises(Exception):
        TableConfig(name="t", encrypted_columns=["data"])
