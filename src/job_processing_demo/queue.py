from __future__ import annotations

from collections import deque
from threading import Lock

from job_processing_demo.jobs import Job


class FifoJobQueue:
    """Thread-safe in-memory FIFO queue for jobs."""

    def __init__(self) -> None:
        self._items: deque[Job] = deque()
        self._lock = Lock()

    def enqueue(self, job: Job) -> None:
        with self._lock:
            self._items.append(job)

    def dequeue(self) -> Job | None:
        with self._lock:
            if not self._items:
                return None
            return self._items.popleft()

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)
