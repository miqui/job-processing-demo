from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from threading import Lock
from zoneinfo import ZoneInfo

from job_processing_demo.jobs import Job
from job_processing_demo.queue import FifoJobQueue

EST = ZoneInfo("America/New_York")

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ScheduledJob:
    """A job scheduled to become available at a specific EST timestamp."""

    job: Job
    run_at: datetime


class ScheduleStore:
    """Thread-safe in-memory store for scheduled jobs, separate from the FIFO queue."""

    def __init__(self) -> None:
        self._items: list[ScheduledJob] = []
        self._lock = Lock()

    def schedule(self, job: Job, run_at: datetime) -> ScheduledJob:
        scheduled = ScheduledJob(job=job, run_at=normalize_est(run_at))
        with self._lock:
            self._items.append(scheduled)
            self._items.sort(key=lambda item: item.run_at)
        logger.info("scheduled job=%s run_at=%s", job.to_json(), scheduled.run_at.isoformat())
        return scheduled

    def due_at_or_before(self, now: datetime) -> list[ScheduledJob]:
        normalized_now = normalize_est(now)
        with self._lock:
            return [scheduled for scheduled in self._items if scheduled.run_at <= normalized_now]

    def pop_due(self, now: datetime) -> list[ScheduledJob]:
        normalized_now = normalize_est(now)
        with self._lock:
            due = [scheduled for scheduled in self._items if scheduled.run_at <= normalized_now]
            self._items = [
                scheduled for scheduled in self._items if scheduled.run_at > normalized_now
            ]
        return due

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)


class Scheduler:
    """Moves due scheduled jobs from the schedule store into the FIFO worker queue."""

    def __init__(self, store: ScheduleStore, queue: FifoJobQueue) -> None:
        self.store = store
        self.queue = queue

    def allocate_due(self, now: datetime | None = None) -> int:
        allocation_time = current_est() if now is None else normalize_est(now)
        due_jobs = self.store.pop_due(allocation_time)
        for scheduled in due_jobs:
            self.queue.enqueue(scheduled.job)
            logger.info(
                "allocated scheduled job=%s run_at=%s allocation_time=%s",
                scheduled.job.to_json(),
                scheduled.run_at.isoformat(),
                allocation_time.isoformat(),
            )
        return len(due_jobs)


def current_est() -> datetime:
    return datetime.now(tz=EST)


def normalize_est(value: datetime) -> datetime:
    """Interpret naive datetimes as EST and normalize aware datetimes to EST."""
    if value.tzinfo is None:
        return value.replace(tzinfo=EST)
    return value.astimezone(EST)


def parse_est_timestamp(value: str) -> datetime:
    """Parse an ISO-8601 timestamp as an America/New_York timestamp."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("timestamp must be ISO-8601, e.g. 2026-01-02T09:30:00") from exc
    return normalize_est(parsed)
