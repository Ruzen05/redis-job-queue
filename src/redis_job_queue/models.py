"""Domain schemas for queued jobs, retries, scheduled runs, and queue metrics."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class JobState(StrEnum):
    """Lifecycle states of a background job."""

    PENDING = "pending"
    SCHEDULED = "scheduled"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    RETRYING = "retrying"
    DEAD = "dead"


class EnqueueRequest(BaseModel):
    """API payload to submit an immediate or delayed background job."""

    task_name: str = Field(min_length=1, max_length=100)
    kwargs: dict[str, Any] = Field(default_factory=dict)
    delay_seconds: float = Field(default=0.0, ge=0.0)
    max_retries: int = Field(default=3, ge=0, le=20)


class JobRecord(BaseModel):
    """Serialized task metadata persisted in Redis hashes."""

    id: str
    task_name: str
    kwargs: dict[str, Any] = Field(default_factory=dict)
    state: JobState
    attempts: int = 0
    max_retries: int = 3
    run_at: float
    last_error: str | None = None
    result: Any = None
    created_at: str


class QueueStats(BaseModel):
    """Live broker depth and outcome counters."""

    ready_count: int
    scheduled_count: int
    dlq_count: int
    total_jobs: int
    state_counts: dict[str, int] = Field(default_factory=dict)
