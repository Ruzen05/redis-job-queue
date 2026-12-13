"""Typer CLI (`mini-celery`) for running workers, enqueuing tasks, and monitoring queues."""

from __future__ import annotations

import json
import time
from typing import Annotated

import redis
import typer
import uvicorn
from rich.console import Console
from rich.table import Table

from redis_job_queue.broker import InMemoryRedisAdapter, JobBroker
from redis_job_queue.config import load_settings
from redis_job_queue.web import create_app
from redis_job_queue.worker import TaskWorker

app = typer.Typer(
    help="Mini Celery Redis task queue with scheduled jobs, retries, and web monitor."
)
console = Console()


def _make_broker(in_memory: bool = False) -> JobBroker:
    settings = load_settings()
    if in_memory:
        return JobBroker(InMemoryRedisAdapter(), namespace=settings.namespace)
    client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    return JobBroker(client, namespace=settings.namespace)


@app.command("enqueue")
def enqueue_cmd(
    task_name: Annotated[str, typer.Argument(help="Registered task name.")],
    kwargs_json: Annotated[str, typer.Option(help="JSON keyword arguments.")] = "{}",
    delay: Annotated[float, typer.Option(help="Schedule delay in seconds.")] = 0.0,
    max_retries: Annotated[int, typer.Option(help="Maximum retries before DLQ.")] = 3,
    in_memory: Annotated[bool, typer.Option(help="Use in-memory Redis simulator.")] = False,
) -> None:
    """Enqueue an immediate or scheduled task."""
    broker = _make_broker(in_memory=in_memory)
    job = broker.enqueue(
        task_name=task_name,
        kwargs=json.loads(kwargs_json),
        delay_seconds=delay,
        max_retries=max_retries,
    )
    console.print(
        f"[green]Enqueued job {job.id}[/green] ({job.task_name}, state={job.state.value})"
    )


@app.command("stats")
def stats_cmd(
    in_memory: Annotated[bool, typer.Option(help="Use in-memory Redis simulator.")] = False,
) -> None:
    """Display ready, scheduled, and dead-letter queue depths."""
    st = _make_broker(in_memory=in_memory).stats()
    table = Table(title="Job Queue Status")
    table.add_column("Queue / Metric")
    table.add_column("Count", justify="right")
    table.add_row("Ready", str(st.ready_count))
    table.add_row("Scheduled (ZSET)", str(st.scheduled_count))
    table.add_row("Dead Letter (DLQ)", str(st.dlq_count))
    table.add_row("Total Tracked", str(st.total_jobs))
    console.print(table)


@app.command("worker")
def worker_cmd(
    poll_interval: Annotated[float, typer.Option(help="Idle sleep between polls (sec).")] = 0.5,
    once: Annotated[bool, typer.Option(help="Drain ready jobs once and exit.")] = False,
    in_memory: Annotated[bool, typer.Option(help="Use in-memory Redis simulator.")] = False,
) -> None:
    """Start a task worker polling the Redis broker."""
    broker = _make_broker(in_memory=in_memory)
    worker = TaskWorker(broker)
    worker.register("echo", lambda **kw: kw)
    if once:
        done = worker.drain()
        console.print(f"[cyan]Processed {len(done)} job(s)[/cyan]")
        return

    console.print("[green]Worker started. Press Ctrl+C to stop.[/green]")
    while True:
        job = worker.step()
        if job is None:
            time.sleep(poll_interval)


@app.command("serve")
def serve_cmd(
    host: Annotated[str, typer.Option(help="Bind host.")] = "127.0.0.1",
    port: Annotated[int, typer.Option(help="Bind port.")] = 8000,
    in_memory: Annotated[bool, typer.Option(help="Run with in-memory broker for demo.")] = True,
) -> None:
    """Launch the queue monitoring web UI and job API."""
    broker = _make_broker(in_memory=in_memory)
    uvicorn.run(create_app(broker=broker), host=host, port=port)
