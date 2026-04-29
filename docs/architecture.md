# Architecture

## Overview

`cassandra-rekey` re-encrypts column-level encrypted blobs in Cassandra without downtime. The work is sliced along the Murmur3 token ring into independent **chunks**, executed by a bounded worker pool, with progress persisted to a Cassandra-backed state store so any run can pause and resume.

```mermaid
flowchart TB
    subgraph CLI
        A[plan] --> B[run] --> C[status / pause / resume]
    end

    subgraph Core
        P[Planner<br/>token-range splitter]
        E[Executor<br/>asyncio worker pool]
        S[State Store<br/>rekey_jobs, rekey_chunks]
        BP[Backpressure Monitor]
    end

    subgraph Providers
        F[Fernet]
        K[AWS KMS]
        X[Custom EncryptProvider]
    end

    subgraph Cassandra
        M[(meta keyspace)]
        T[(target keyspace)]
    end

    A --> P --> S
    B --> E
    E <--> S
    E --> Providers
    Providers --> T
    BP --> E
    S --> M
```

## Components

### Planner
Splits the Murmur3 token range `[-2^63, 2^63 - 1]` into N equal chunks per table.
For each `(job_id, table_name, chunk_id)`, persists `(start_token, end_token, status=PENDING)` to `rekey_chunks`.

### State Store
Two tables in a dedicated `rekey_meta` keyspace:

```cql
CREATE TABLE rekey_jobs (
  job_id uuid,
  table_name text,
  status text,
  total_chunks int,
  created_at timestamp,
  PRIMARY KEY (job_id, table_name)
);

CREATE TABLE rekey_chunks (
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
```

Worker claim is **lightweight transaction** (LWT) on `rekey_chunks` — `UPDATE ... IF status = 'PENDING'`. Prevents two workers from processing the same chunk.

### Executor
- `asyncio.Semaphore(workers)` caps concurrency
- Each worker loop:
  1. Pick a `PENDING` chunk via LWT claim
  2. Page through `SELECT pk, encrypted_cols FROM table WHERE token(pk) >= ? AND token(pk) < ?`
  3. For each row: skip if `key_version == new_version`, else decrypt → re-encrypt → `UPDATE ... SET col = ?, key_version = ?`
  4. Mark chunk `DONE`
- On exception: `attempt += 1`, status back to `PENDING`, log to `last_error`. Bounded retries before `FAILED`.

### Idempotency
A `key_version` text column on every encrypted row is the contract. Re-running a chunk is safe — already-rotated rows are skipped.

### Backpressure
An optional monitor polls Cassandra `nodetool tpstats` (or driver metrics). If read p99 exceeds threshold, executor reduces semaphore permits or pauses entirely. Resumes when latency normalizes.

## Failure modes

| Failure | Effect | Recovery |
|---|---|---|
| Worker crash mid-chunk | Chunk stays `RUNNING`, but updated_at is stale | Janitor re-claims chunks `RUNNING` for > N minutes |
| Cassandra meta down | Executor halts, no work lost | Restart after meta is up |
| Decryption error on a row | Chunk fails, error logged | Operator inspects, may quarantine or manually fix |
| Network partition | Driver retries; chunk may go to FAILED | Resume picks up FAILED + PENDING |

## Why Cassandra-backed state (not SQLite)
- Multi-node executors (k8s deployment with replicas) can coordinate via LWT
- No external dependency — re-uses the cluster being migrated
- Survives operator pod restarts trivially

## Concurrency model
Single asyncio event loop, multiple coroutines. The DataStax driver is sync but exposes futures; we wrap with `loop.run_in_executor` or use `asyncio_extras` adapters. Connection pool tuned per-worker.
