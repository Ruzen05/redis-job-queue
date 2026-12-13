# Redis Job Queue (Mini Celery)

[![CI](https://github.com/Ruzen05/redis-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/Ruzen05/redis-job-queue/actions/workflows/ci.yml)

A lightweight distributed task queue built from scratch on Redis primitives (`LPUSH`/`RPOP` ready queue, `ZADD`/`ZRANGEBYSCORE` delayed scheduler, `HSET` job state, and Dead-Letter Queue), complete with worker loops, exponential backoff retries, an in-memory Redis adapter for instant offline testing, and a FastAPI monitoring UI.

## Architecture

```mermaid
flowchart LR
    Producer[App / API / CLI Enqueue] -->|Immediate| Ready[Redis LIST ready]
    Producer -->|Delayed| Sched[Redis ZSET scheduled]
    Worker[TaskWorker Loop] -->|Promote Due| Sched
    Sched --> Ready
    Ready -->|RPOP| Worker
    Worker -->|Error <= max_retries| Backoff[Exponential Backoff ZSET]
    Worker -->|Retries Exhausted| DLQ[Redis LIST dlq]
    Dash[FastAPI Monitoring UI] --> Ready
```

## Quickstart

```bash
uv sync --dev
uv run mini-celery serve --port 8000
```

## Development

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest -v
```

## License

MIT
