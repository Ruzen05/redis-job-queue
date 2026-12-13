"""Worker task registry and retry-capable job execution loop."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

from redis_job_queue.broker import JobBroker
from redis_job_queue.models import JobRecord, JobState


class TaskWorker:
    """Executes registered Python tasks popped from `JobBroker`."""

    def __init__(self, broker: JobBroker) -> None:
        self.broker = broker
        self.registry: dict[str, Callable[..., Any]] = {}

    def task(self, name: str | None = None) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator registering a task callable by dotted or explicit name."""

        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            key = name or f"{fn.__module__}.{fn.__name__}"
            self.registry[key] = fn
            return fn

        return decorator

    def register(self, name: str, fn: Callable[..., Any]) -> None:
        """Programmatically register a task handler."""
        self.registry[name] = fn

    def step(self, now_ts: float | None = None) -> JobRecord | None:
        """Promote any due scheduled jobs and execute up to one ready job."""
        ts = time.time() if now_ts is None else now_ts
        self.broker.promote_due_jobs(now_ts=ts)
        job = self.broker.pop_ready_job()
        if job is None:
            return None

        handler = self.registry.get(job.task_name)
        if handler is None:
            job.attempts += 1
            return self.broker.schedule_retry(
                job, f"Unknown task handler '{job.task_name}'", now_ts=ts
            )

        job.state = JobState.RUNNING
        job.attempts += 1
        self.broker.save_job(job)

        try:
            res = handler(**job.kwargs)
            job.state = JobState.SUCCEEDED
            job.result = res
            job.last_error = None
            self.broker.save_job(job)
            return job
        except Exception as exc:
            return self.broker.schedule_retry(job, f"{type(exc).__name__}: {exc}", now_ts=ts)

    def drain(self, now_ts: float | None = None, max_steps: int = 500) -> list[JobRecord]:
        """Process all currently due/ready jobs synchronously up to `max_steps`."""
        processed: list[JobRecord] = []
        for _ in range(max_steps):
            item = self.step(now_ts=now_ts)
            if item is None:
                break
            processed.append(item)
        return processed
