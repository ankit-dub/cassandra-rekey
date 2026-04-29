from pathlib import Path

import yaml
from pydantic import BaseModel, Field, field_validator


class ClusterConfig(BaseModel):
    contact_points: list[str]
    port: int = 9042
    local_dc: str
    keyspace: str
    username: str | None = None
    password: str | None = None


class StateConfig(BaseModel):
    keyspace: str = "rekey_meta"


class ProviderConfig(BaseModel):
    type: str = "fernet"
    old_key_env: str | None = None
    new_key_env: str | None = None
    new_key_version: str = "v2"
    module: str | None = None  # for custom providers


class TableConfig(BaseModel):
    name: str
    primary_key: list[str] = Field(min_length=1)
    encrypted_columns: list[str] = Field(min_length=1)
    chunks: int = 256

    @field_validator("chunks")
    @classmethod
    def _positive_chunks(cls, v: int) -> int:
        if v < 1:
            raise ValueError("chunks must be >= 1")
        return v


class ExecutionConfig(BaseModel):
    workers: int = 8
    page_size: int = 1000
    max_attempts: int = 3
    dry_run: bool = False
    read_p99_threshold_ms: float | None = None  # enables backpressure when set


class RekeyConfig(BaseModel):
    cluster: ClusterConfig
    state: StateConfig = StateConfig()
    provider: ProviderConfig
    tables: list[TableConfig] = Field(min_length=1)
    execution: ExecutionConfig = ExecutionConfig()


def load_config(path: Path) -> RekeyConfig:
    with path.open() as f:
        raw = yaml.safe_load(f)
    return RekeyConfig.model_validate(raw)
