"""FastAPI monitoring UI and job submission API for redis-job-queue."""

from __future__ import annotations

import html

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

from redis_job_queue.broker import JobBroker
from redis_job_queue.models import EnqueueRequest, JobRecord, QueueStats
from redis_job_queue.worker import TaskWorker


def create_app(broker: JobBroker | None = None, worker: TaskWorker | None = None) -> FastAPI:
    """Create the FastAPI queue monitoring dashboard and task enqueue API."""
    active_broker = broker or JobBroker()
    active_worker = worker or TaskWorker(active_broker)
    if "echo" not in active_worker.registry:
        active_worker.register("echo", lambda **kw: kw)
    app = FastAPI(title="Redis Job Queue Monitor", version="0.1.0")
    app.state.broker = active_broker
    app.state.worker = active_worker

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/stats", response_model=QueueStats)
    def api_stats() -> QueueStats:
        return active_broker.stats()

    @app.get("/api/jobs", response_model=list[JobRecord])
    def api_jobs() -> list[JobRecord]:
        return active_broker.list_jobs()

    @app.get("/api/jobs/{job_id}", response_model=JobRecord)
    def api_job_detail(job_id: str) -> JobRecord:
        try:
            return active_broker.get_job(job_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/api/jobs/enqueue", response_model=JobRecord, status_code=201)
    def api_enqueue(payload: EnqueueRequest) -> JobRecord:
        return active_broker.enqueue(
            task_name=payload.task_name,
            kwargs=payload.kwargs,
            delay_seconds=payload.delay_seconds,
            max_retries=payload.max_retries,
        )

    @app.post("/api/worker/drain", response_model=list[JobRecord])
    def api_worker_drain() -> list[JobRecord]:
        return active_worker.drain()

    @app.get("/", response_class=HTMLResponse)
    def monitor_dashboard() -> str:
        st = active_broker.stats()
        jobs = active_broker.list_jobs()[:30]
        rows = "".join(
            f"<tr><td><code>{html.escape(j.id)}</code></td>"
            f"<td>{html.escape(j.task_name)}</td>"
            f"<td><strong>{html.escape(j.state.value)}</strong></td>"
            f"<td>{j.attempts}/{j.max_retries}</td>"
            f"<td>{html.escape(j.last_error or '-')}</td></tr>"
            for j in jobs
        )
        return (
            "<!doctype html><html><head><meta charset='utf-8'>"
            "<title>Redis Job Queue Monitor</title></head><body>"
            "<h1>Mini Celery — Redis Job Queue Monitor</h1>"
            f"<p>Ready: {st.ready_count} | Scheduled: {st.scheduled_count} | "
            f"DLQ: {st.dlq_count} | Total: {st.total_jobs}</p>"
            "<table border='1' cellpadding='6'><tr><th>Job ID</th><th>Task</th>"
            f"<th>State</th><th>Attempts</th><th>Last Error</th></tr>{rows}</table>"
            "</body></html>"
        )

    return app
