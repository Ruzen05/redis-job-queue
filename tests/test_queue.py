"""Tests for Redis job queue scheduling, exponential backoff retries, DLQ, and monitor UI."""

from __future__ import annotations

from fastapi.testclient import TestClient

from redis_job_queue.broker import InMemoryRedisAdapter, JobBroker
from redis_job_queue.models import JobState
from redis_job_queue.web import create_app
from redis_job_queue.worker import TaskWorker


def test_scheduled_jobs_retries_backoff_and_dlq() -> None:
    broker = JobBroker(InMemoryRedisAdapter())
    worker = TaskWorker(broker)

    attempts_seen = 0

    @worker.task("flaky.send_email")
    def send_email(to: str) -> str:
        nonlocal attempts_seen
        attempts_seen += 1
        if attempts_seen < 3:
            raise ConnectionError("SMTP transient failure")
        return f"sent:{to}"

    @worker.task("always.fail")
    def always_fail() -> None:
        raise ValueError("permanent error")

    # 1. Delayed scheduled job stays unpromoted before ETA, succeeds after retry progression
    delayed = broker.enqueue(
        "flaky.send_email",
        kwargs={"to": "user@example.com"},
        delay_seconds=10.0,
        max_retries=2,
        now_ts=1000.0,
    )
    assert delayed.state == JobState.SCHEDULED
    assert worker.step(now_ts=1005.0) is None

    # Due at t=1010 -> attempt 1 fails -> backoff 1s (run_at=1011)
    r1 = worker.step(now_ts=1010.0)
    assert r1 is not None and r1.state == JobState.RETRYING

    # Due at t=1012 -> attempt 2 fails -> backoff 2s (run_at=1014)
    r2 = worker.step(now_ts=1012.0)
    assert r2 is not None and r2.state == JobState.RETRYING

    # Due at t=1015 -> attempt 3 succeeds
    r3 = worker.step(now_ts=1015.0)
    assert r3 is not None and r3.state == JobState.SUCCEEDED
    assert r3.result == "sent:user@example.com"

    # 2. Job exceeding max_retries moves cleanly into DLQ
    dead_job = broker.enqueue("always.fail", max_retries=0, now_ts=2000.0)
    final = worker.step(now_ts=2000.0)
    assert final is not None and final.state == JobState.DEAD
    assert final.id == dead_job.id
    assert broker.stats().dlq_count == 1


def test_monitoring_dashboard_and_api() -> None:
    broker = JobBroker(InMemoryRedisAdapter())
    worker = TaskWorker(broker)
    client = TestClient(create_app(broker=broker, worker=worker))

    assert client.get("/health").json() == {"status": "ok"}

    enq = client.post(
        "/api/jobs/enqueue",
        json={"task_name": "echo", "kwargs": {"hello": "world"}, "max_retries": 1},
    )
    assert enq.status_code == 201
    jid = enq.json()["id"]

    drained = client.post("/api/worker/drain")
    assert drained.status_code == 200
    assert drained.json()[0]["state"] == "succeeded"

    detail = client.get(f"/api/jobs/{jid}").json()
    assert detail["result"] == {"hello": "world"}
    assert "Redis Job Queue Monitor" in client.get("/").text
