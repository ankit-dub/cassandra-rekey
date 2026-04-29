import asyncio
import logging
import os
from pathlib import Path
from uuid import UUID, uuid4

import typer
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster
from rich.console import Console
from rich.table import Table

from cassandra_rekey.backpressure import BackpressureMonitor
from cassandra_rekey.config import RekeyConfig, load_config
from cassandra_rekey.crypto import FernetProvider
from cassandra_rekey.crypto.base import EncryptProvider
from cassandra_rekey.executor import TableRekeyer, run_table
from cassandra_rekey.introspect import introspect, validate
from cassandra_rekey.planner import split_token_range
from cassandra_rekey.state import JobStatus, StateStore

app = typer.Typer(help="Zero-downtime, resumable Cassandra re-encryption tool")
console = Console()
log = logging.getLogger(__name__)


def _connect(cfg: RekeyConfig) -> Cluster:
    auth = None
    if cfg.cluster.username and cfg.cluster.password:
        auth = PlainTextAuthProvider(cfg.cluster.username, cfg.cluster.password)
    return Cluster(
        contact_points=cfg.cluster.contact_points,
        port=cfg.cluster.port,
        auth_provider=auth,
    )


def _build_provider(cfg: RekeyConfig) -> EncryptProvider:
    p = cfg.provider
    if p.type == "fernet":
        if not p.old_key_env or not p.new_key_env:
            raise typer.BadParameter("fernet provider requires old_key_env and new_key_env")
        old = os.environ.get(p.old_key_env)
        new = os.environ.get(p.new_key_env)
        if not old or not new:
            raise typer.BadParameter("fernet keys missing from environment")
        return FernetProvider(old.encode(), new.encode(), p.new_key_version)
    if p.type == "aws_kms":
        if not p.old_cmk_arn or not p.new_cmk_arn:
            raise typer.BadParameter("aws_kms provider requires old_cmk_arn and new_cmk_arn")
        try:
            from cassandra_rekey.crypto.aws_kms import AwsKmsProvider
        except ImportError as e:
            raise typer.BadParameter(
                "aws_kms provider unavailable. Install with: pip install 'cassandra-rekey[kms]'"
            ) from e
        kms_client = None
        if p.aws_region:
            import boto3
            kms_client = boto3.client("kms", region_name=p.aws_region)
        return AwsKmsProvider(
            old_cmk_arn=p.old_cmk_arn,
            new_cmk_arn=p.new_cmk_arn,
            new_key_version=p.new_key_version,
            kms_client=kms_client,
        )
    raise typer.BadParameter(f"unknown provider type: {p.type}")


@app.command("init-state")
def init_state(config: Path = typer.Option(..., exists=True, dir_okay=False)) -> None:
    """Create the rekey_meta keyspace and tables if missing."""
    cfg = load_config(config)
    cluster = _connect(cfg)
    session = cluster.connect()
    state = StateStore(session, cfg.state.keyspace)
    state.init_schema(cfg.cluster.local_dc)
    console.print(f"[green]initialized[/] state keyspace [bold]{cfg.state.keyspace}[/]")
    cluster.shutdown()


@app.command("plan")
def plan(
    config: Path = typer.Option(..., exists=True, dir_okay=False),
    job_id: str | None = typer.Option(None, help="Reuse an existing job id (UUID)"),
) -> None:
    """Persist a per-table chunk plan to the state store."""
    cfg = load_config(config)
    jid = UUID(job_id) if job_id else uuid4()

    cluster = _connect(cfg)
    session = cluster.connect()
    state = StateStore(session, cfg.state.keyspace)

    fatal = False
    for t in cfg.tables:
        schema = introspect(session, cfg.cluster.keyspace, t.name)
        problems = validate(schema, t)
        if problems:
            console.print(f"[red]{t.name}[/]: schema validation failed")
            for p in problems:
                console.print(f"  - {p}")
            fatal = True
            continue
        chunks = split_token_range(t.chunks)
        state.create_job(jid, t.name, len(chunks), schema_fingerprint=schema.fingerprint())
        state.insert_chunks(jid, t.name, chunks)
        console.print(
            f"[cyan]planned[/] {t.name}: {len(chunks)} chunks, "
            f"fp={schema.fingerprint()[:12]}"
        )

    if fatal:
        cluster.shutdown()
        raise typer.Exit(code=2)

    console.print(f"[bold green]job_id[/] = {jid}")
    cluster.shutdown()


@app.command("doctor")
def doctor(config: Path = typer.Option(..., exists=True, dir_okay=False)) -> None:
    """Read-only pre-flight: validates each configured table against live schema."""
    cfg = load_config(config)
    cluster = _connect(cfg)
    session = cluster.connect()
    any_fail = False
    for t in cfg.tables:
        try:
            schema = introspect(session, cfg.cluster.keyspace, t.name)
        except Exception as e:
            console.print(f"[red]{t.name}[/]: {e}")
            any_fail = True
            continue
        problems = validate(schema, t)
        if problems:
            any_fail = True
            console.print(f"[red]{t.name}[/]: {len(problems)} issue(s)")
            for p in problems:
                console.print(f"  - {p}")
        else:
            console.print(
                f"[green]{t.name}[/]: OK — pk={schema.partition_key} ck={schema.clustering_key}"
            )
    cluster.shutdown()
    if any_fail:
        raise typer.Exit(code=1)


@app.command("run")
def run(
    config: Path = typer.Option(..., exists=True, dir_okay=False),
    job_id: str = typer.Option(..., help="Job UUID from `plan`"),
    workers: int | None = typer.Option(None, help="Override execution.workers"),
) -> None:
    """Execute pending chunks for the given job."""
    cfg = load_config(config)
    if workers is not None:
        cfg.execution.workers = workers
    jid = UUID(job_id)
    provider = _build_provider(cfg)

    cluster = _connect(cfg)
    session = cluster.connect()
    state = StateStore(session, cfg.state.keyspace)

    monitor: BackpressureMonitor | None = None
    if cfg.execution.read_p99_threshold_ms is not None:
        monitor = BackpressureMonitor(
            max_permits=cfg.execution.workers,
            threshold_ms=cfg.execution.read_p99_threshold_ms,
        )

    # Reclaim chunks abandoned by a previous run (crashed worker).
    for t in cfg.tables:
        n = state.reclaim_stuck_chunks(
            jid, t.name, cfg.execution.stuck_chunk_seconds
        )
        if n:
            console.print(f"[yellow]reclaimed[/] {t.name}: {n} stuck chunks")

    async def _drive() -> None:
        for t in cfg.tables:
            if state.is_paused(jid, t.name):
                console.print(f"[yellow]{t.name}[/]: paused — skipping")
                continue

            stored_fp = state.get_schema_fingerprint(jid, t.name)
            if stored_fp is not None:
                live_fp = introspect(session, cfg.cluster.keyspace, t.name).fingerprint()
                if live_fp != stored_fp:
                    console.print(
                        f"[red]{t.name}[/]: schema drifted since plan "
                        f"(stored={stored_fp[:12]} live={live_fp[:12]}). "
                        "Re-plan to a new job_id before continuing."
                    )
                    raise typer.Exit(code=3)

            pending = state.pending_chunks(jid, t.name)
            if not pending:
                console.print(f"[yellow]{t.name}[/]: nothing to do")
                state.set_job_status(jid, t.name, JobStatus.DONE)
                continue
            console.print(f"[cyan]{t.name}[/]: {len(pending)} pending chunks")
            state.set_job_status(jid, t.name, JobStatus.RUNNING)
            rekeyer = TableRekeyer(
                session,
                cfg.cluster.keyspace,
                t,
                provider,
                state,
                cfg.execution,
                old_key_version=cfg.provider.old_key_version,
                monitor=monitor,
            )
            results = await run_table(
                rekeyer, jid, t.name, pending, state, monitor, cfg.execution.workers
            )
            total = sum(r.rows_processed for r in results)
            skipped = sum(r.rows_skipped for r in results)
            paused = any(r.paused for r in results)
            if paused:
                console.print(f"[yellow]{t.name} paused[/]: rotated={total}")
            else:
                state.set_job_status(jid, t.name, JobStatus.DONE)
                console.print(
                    f"[green]{t.name} done[/]: rotated={total}, already-current={skipped}"
                )

    asyncio.run(_drive())
    cluster.shutdown()


@app.command("janitor")
def janitor(
    config: Path = typer.Option(..., exists=True, dir_okay=False),
    job_id: str = typer.Option(...),
    stuck_after_seconds: int = typer.Option(
        600, help="RUNNING chunks idle longer than this are reclaimed"
    ),
) -> None:
    """Reclaim chunks stuck in RUNNING (e.g. from a crashed worker) back to PENDING."""
    cfg = load_config(config)
    jid = UUID(job_id)
    cluster = _connect(cfg)
    session = cluster.connect()
    state = StateStore(session, cfg.state.keyspace)
    total = 0
    for t in cfg.tables:
        n = state.reclaim_stuck_chunks(jid, t.name, stuck_after_seconds)
        if n:
            console.print(f"[yellow]reclaimed[/] {t.name}: {n} chunks")
            total += n
    if total == 0:
        console.print("[green]nothing stuck[/]")
    cluster.shutdown()


@app.command("pause")
def pause(
    config: Path = typer.Option(..., exists=True, dir_okay=False),
    job_id: str = typer.Option(...),
) -> None:
    """Mark all tables in the job as PAUSED — workers exit at next chunk boundary."""
    cfg = load_config(config)
    jid = UUID(job_id)
    cluster = _connect(cfg)
    session = cluster.connect()
    state = StateStore(session, cfg.state.keyspace)
    for t in cfg.tables:
        state.set_job_status(jid, t.name, JobStatus.PAUSED)
        console.print(f"[yellow]paused[/] {t.name}")
    cluster.shutdown()


@app.command("resume")
def resume(
    config: Path = typer.Option(..., exists=True, dir_okay=False),
    job_id: str = typer.Option(...),
) -> None:
    """Flip PAUSED tables back to RUNNING. Run `run` again to drive remaining chunks."""
    cfg = load_config(config)
    jid = UUID(job_id)
    cluster = _connect(cfg)
    session = cluster.connect()
    state = StateStore(session, cfg.state.keyspace)
    for t in cfg.tables:
        state.set_job_status(jid, t.name, JobStatus.RUNNING)
        console.print(f"[green]resumed[/] {t.name}")
    cluster.shutdown()


@app.command("status")
def status(
    config: Path = typer.Option(..., exists=True, dir_okay=False),
    job_id: str = typer.Option(...),
) -> None:
    """Show per-table chunk counts by status."""
    cfg = load_config(config)
    jid = UUID(job_id)
    cluster = _connect(cfg)
    session = cluster.connect()
    state = StateStore(session, cfg.state.keyspace)

    table = Table(title=f"job {jid}")
    table.add_column("table")
    table.add_column("PENDING", justify="right")
    table.add_column("RUNNING", justify="right")
    table.add_column("DONE", justify="right", style="green")
    table.add_column("FAILED", justify="right", style="red")
    for t in cfg.tables:
        c = state.job_progress(jid, t.name)
        table.add_row(
            t.name, str(c["PENDING"]), str(c["RUNNING"]), str(c["DONE"]), str(c["FAILED"])
        )
    console.print(table)
    cluster.shutdown()


if __name__ == "__main__":
    app()
