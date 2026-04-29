from pathlib import Path
from typing import Self

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator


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
    # fernet
    old_key_env: str | None = None
    new_key_env: str | None = None
    # aws_kms
    old_cmk_arn: str | None = None
    new_cmk_arn: str | None = None
    aws_region: str | None = None
    # common
    new_key_version: str = "v2"
    old_key_version: str = "v1"
    module: str | None = None  # for custom providers


class ConsistencyConfig(BaseModel):
    """Cassandra consistency levels for rekey reads / writes.

    Strings are passed through to ``cassandra.ConsistencyLevel``.
    Defaults are conservative (LOCAL_QUORUM) so multi-DC clusters do not silently
    diverge — single-node test clusters can override to ``ONE``.
    """

    read: str = "LOCAL_QUORUM"
    write: str = "LOCAL_QUORUM"


class TableConfig(BaseModel):
    """Per-table rekey configuration.

    ``partition_key`` and ``clustering_key`` mirror Cassandra's PRIMARY KEY
    structure exactly. Composite partition keys are passed wholesale to
    ``token(...)`` so token-range scans are correct.

    ``primary_key`` is accepted as a backwards-compatible alias and treated as
    a single-column partition key with no clustering columns.
    """

    name: str
    partition_key: list[str] = Field(default_factory=list)
    clustering_key: list[str] = Field(default_factory=list)
    primary_key: list[str] | None = None  # legacy alias
    encrypted_columns: list[str] = Field(min_length=1)
    chunks: int = 256
    preserve_ttl: bool = False
    preserve_writetime: bool = False
    use_lwt_guard: bool = False
    consistency: ConsistencyConfig = ConsistencyConfig()

    @field_validator("chunks")
    @classmethod
    def _positive_chunks(cls, v: int) -> int:
        if v < 1:
            raise ValueError("chunks must be >= 1")
        return v

    @model_validator(mode="after")
    def _resolve_keys(self) -> Self:
        if self.primary_key and not self.partition_key:
            self.partition_key = list(self.primary_key)
        if not self.partition_key:
            raise ValueError(f"table {self.name}: partition_key is required")
        overlap = set(self.partition_key) & set(self.clustering_key)
        if overlap:
            raise ValueError(
                f"table {self.name}: columns appear in both partition + clustering: {overlap}"
            )
        enc_in_pk = set(self.encrypted_columns) & (
            set(self.partition_key) | set(self.clustering_key)
        )
        if enc_in_pk:
            raise ValueError(
                f"table {self.name}: encrypted columns cannot be part of the primary key: "
                f"{enc_in_pk} (rotate by copy-and-swap to a new table instead)"
            )
        return self

    @property
    def all_pk(self) -> list[str]:
        """Partition + clustering columns, in declaration order."""
        return [*self.partition_key, *self.clustering_key]


class ExecutionConfig(BaseModel):
    workers: int = 8
    page_size: int = 1000
    max_attempts: int = 3
    dry_run: bool = False
    read_p99_threshold_ms: float | None = None  # enables backpressure when set
    stuck_chunk_seconds: int = 600  # RUNNING longer than this is treated as orphaned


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
