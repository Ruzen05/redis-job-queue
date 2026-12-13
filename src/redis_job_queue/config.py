"""Configuration loader for redis-job-queue."""

from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    """Redis connection URL and queue key prefix."""

    redis_url: str
    namespace: str


def load_settings() -> Settings:
    """Load Redis broker URL and namespace settings."""
    load_dotenv()
    return Settings(
        redis_url=os.getenv("REDIS_URL", "redis://localhost:6379/0"),
        namespace=os.getenv("JOBQUEUE_NAMESPACE", "minicelery"),
    )
