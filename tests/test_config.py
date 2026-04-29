from pathlib import Path

import pytest
import yaml

from cassandra_rekey.config import load_config


def _write(tmp_path: Path, data: dict) -> Path:
    p = tmp_path / "cfg.yaml"
    p.write_text(yaml.safe_dump(data))
    return p


def test_load_minimal_config(tmp_path: Path):
    cfg = load_config(
        _write(
            tmp_path,
            {
                "cluster": {
                    "contact_points": ["c1"],
                    "local_dc": "dc1",
                    "keyspace": "app",
                },
                "provider": {
                    "type": "fernet",
                    "old_key_env": "OLD",
                    "new_key_env": "NEW",
                },
                "tables": [
                    {
                        "name": "t1",
                        "primary_key": ["id"],
                        "encrypted_columns": ["data"],
                    }
                ],
            },
        )
    )
    assert cfg.cluster.port == 9042
    assert cfg.execution.workers == 8
    assert cfg.tables[0].chunks == 256


def test_invalid_chunks_rejected(tmp_path: Path):
    with pytest.raises(Exception):
        load_config(
            _write(
                tmp_path,
                {
                    "cluster": {
                        "contact_points": ["c1"],
                        "local_dc": "dc1",
                        "keyspace": "app",
                    },
                    "provider": {"type": "fernet"},
                    "tables": [
                        {
                            "name": "t1",
                            "primary_key": ["id"],
                            "encrypted_columns": ["data"],
                            "chunks": 0,
                        }
                    ],
                },
            )
        )
