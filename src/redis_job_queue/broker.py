"""Redis broker layer (supports real `redis.Redis` or `InMemoryRedisAdapter`)."""

from __future__ import annotations

import threading
import time
import uuid
from collections import Counter, deque
from datetime import UTC, datetime
from typing import Any, Protocol

from redis_job_queue.models import JobRecord, JobState, QueueStats


class RedisLike(Protocol):
    """Minimal subset of `redis.Redis(decode_responses=True)` commands used by `JobBroker`."""

    def lpush(self, name: str, *values: str) -> Any: ...
    def rpop(self, name: str) -> Any: ...
    def llen(self, name: str) -> int: ...
    def lrange(self, name: str, start: int, end: int) -> list[str]: ...
    def zadd(self, name: str, mapping: dict[str, float]) -> Any: ...
    def zrangebyscore(self, name: str, min: float | str, max: float | str) -> list[str]: ...
    def zrem(self, name: str, *values: str) -> Any: ...
    def zcard(self, name: str) -> int: ...
    def hset(self, name: str, key: str, value: str) -> Any: ...
    def hget(self, name: str, key: str) -> str | None: ...
    def hgetall(self, name: str) -> dict[str, str]: ...


class InMemoryRedisAdapter:
    """Thread-safe in-memory Redis data structures implementing Lists, ZSETs, and Hashes."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._lists: dict[str, deque[str]] = {}
        self._zsets: dict[str, dict[str, float]] = {}
        self._hashes: dict[str, dict[str, str]] = {}

    def lpush(self, name: str, *values: str) -> int:
        with self._lock:
            q = self._lists.setdefault(name, deque())
            for v in values:
                q.appendleft(str(v))
            return len(q)

    def rpop(self, name: str) -> str | None:
        with self._lock:
            q = self._lists.get(name)
            return q.pop() if q else None

    def llen(self, name: str) -> int:
        with self._lock:
            return len(self._lists.get(name, ()))

    def lrange(self, name: str, start: int, end: int) -> list[str]:
        with self._lock:
            items = list(self._lists.get(name, ()))
            if end == -1:
                return items[start:]
            return items[start : end + 1]

    def zadd(self, name: str, mapping: dict[str, float]) -> int:
        with self._lock:
            zs = self._zsets.setdefault(name, {})
            added = sum(1 for k in mapping if k not in zs)
            zs.update({str(k): float(v) for k, v in mapping.items()})
            return added

    def zrangebyscore(self, name: str, min: float | str, max: float | str) -> list[str]:
        lo = float("-inf") if min == "-inf" else float(min)
        hi = float("inf") if max == "+inf" else float(max)
        with self._lock:
            zs = self._zsets.get(name, {})
            matched = [(score, member) for member, score in zs.items() if lo <= score <= hi]
            matched.sort(key=lambda pair: (pair[0], pair[1]))
            return [m for _, m in matched]

    def zrem(self, name: str, *values: str) -> int:
        with self._lock:
            zs = self._zsets.get(name, {})
            removed = 0
            for val in values:
                if str(val) in zs:
                    del zs[str(val)]
                    removed += 1
            return removed

    def zcard(self, name: str) -> int:
        with self._lock:
            return len(self._zsets.get(name, {}))

    def hset(self, name: str, key: str, value: str) -> int:
        with self._lock:
            h = self._hashes.setdefault(name, {})
            is_new = 0 if key in h else 1
            h[str(key)] = str(value)
            return is_new

    def hget(self, name: str, key: str) -> str | None:
        with self._lock:
            return self._hashes.get(name, {}).get(str(key))

    def hgetall(self, name: str) -> dict[str, str]:
        with self._lock:
            return dict(self._hashes.get(name, {}))


class JobBroker:
    """Coordinates ready lists, delayed sorted sets, job hashes, and dead-letter storage."""

    def __init__(
        self, redis_client: RedisLike | None = None, namespace: str = "minicelery"
    ) -> None:
        self.redis: RedisLike = redis_client or InMemoryRedisAdapter()
        self.namespace = namespace
        self.ready_key = f"{namespace}:ready"
        self.sched_key = f"{namespace}:scheduled"
        self.dlq_key = f"{namespace}:dlq"
        self.jobs_hash = f"{namespace}:jobs"

    def save_job(self, job: JobRecord) -> None:
        self.redis.hset(self.jobs_hash, job.id, job.model_dump_json())

    def get_job(self, job_id: str) -> JobRecord:
        raw = self.redis.hget(self.jobs_hash, job_id)
        if raw is None:
            raise KeyError(f"Job '{job_id}' not found")
        return JobRecord.model_validate_json(raw)

    def list_jobs(self) -> list[JobRecord]:
        raw_map = self.redis.hgetall(self.jobs_hash)
        jobs = [JobRecord.model_validate_json(v) for v in raw_map.values()]
        jobs.sort(key=lambda j: j.created_at, reverse=True)
        return jobs

    def enqueue(
        self,
        task_name: str,
        kwargs: dict[str, Any] | None = None,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        now_ts: float | None = None,
    ) -> JobRecord:
        """Enqueue a task immediately or schedule it cleanly into the delayed ZSET."""
        ts = time.time() if now_ts is None else now_ts
        run_at = ts + max(0.0, delay_seconds)
        job_id = uuid.uuid4().hex[:12]
        state = JobState.SCHEDULED if delay_seconds > 0 else JobState.PENDING
        job = JobRecord(
            id=job_id,
            task_name=task_name,
            kwargs=kwargs or {},
            state=state,
            attempts=0,
            max_retries=max_retries,
            run_at=run_at,
            created_at=datetime.now(UTC).isoformat(),
        )
        self.save_job(job)
        if delay_seconds > 0:
            self.redis.zadd(self.sched_key, {job.id: run_at})
        else:
            self.redis.lpush(self.ready_key, job.id)
        return job

    def promote_due_jobs(self, now_ts: float | None = None) -> int:
        """Move due jobs from scheduled ZSET into ready queue."""
        cutoff = time.time() if now_ts is None else now_ts
        due_ids = self.redis.zrangebyscore(self.sched_key, "-inf", cutoff)
        if not due_ids:
            return 0
        promoted = 0
        for jid in due_ids:
            if self.redis.zrem(self.sched_key, jid):
                job = self.get_job(jid)
                job.state = JobState.PENDING
                self.save_job(job)
                self.redis.lpush(self.ready_key, jid)
                promoted += 1
        return promoted

    def pop_ready_job(self) -> JobRecord | None:
        jid = self.redis.rpop(self.ready_key)
        if jid is None:
            return None
        return self.get_job(str(jid))

    def schedule_retry(
        self, job: JobRecord, error_msg: str, now_ts: float | None = None
    ) -> JobRecord:
        """Re-schedule failed job with exponential backoff or route to DLQ."""
        ts = time.time() if now_ts is None else now_ts
        job.last_error = error_msg
        if job.attempts <= job.max_retries:
            backoff_sec = float(2 ** max(0, job.attempts - 1))
            job.state = JobState.RETRYING
            job.run_at = ts + backoff_sec
            self.save_job(job)
            self.redis.zadd(self.sched_key, {job.id: job.run_at})
        else:
            job.state = JobState.DEAD
            self.save_job(job)
            self.redis.lpush(self.dlq_key, job.id)
        return job

    def stats(self) -> QueueStats:
        jobs = self.list_jobs()
        counts = Counter(j.state.value for j in jobs)
        return QueueStats(
            ready_count=self.redis.llen(self.ready_key),
            scheduled_count=self.redis.zcard(self.sched_key),
            dlq_count=self.redis.llen(self.dlq_key),
            total_jobs=len(jobs),
            state_counts=dict(counts),
        )
