from __future__ import annotations

from datetime import datetime

from job_processing_demo.jobs import Job
from job_processing_demo.queue import FifoJobQueue
from job_processing_demo.scheduler import EST, Scheduler, ScheduleStore


def test_can_schedule_job_in_separate_in_memory_store() -> None:
    store = ScheduleStore()
    job = Job(type="echo", message="scheduled hello")
    run_at = datetime(2026, 1, 2, 9, 30, tzinfo=EST)

    scheduled = store.schedule(job, run_at)

    assert scheduled.job == job
    assert scheduled.run_at == run_at
    assert len(store) == 1


def test_due_scheduled_jobs_are_removed_from_store_and_added_to_fifo_queue() -> None:
    store = ScheduleStore()
    queue = FifoJobQueue()
    due_job = Job(type="echo", message="due")
    future_job = Job(type="echo", message="future")
    now = datetime(2026, 1, 2, 9, 30, tzinfo=EST)
    store.schedule(due_job, datetime(2026, 1, 2, 9, 29, tzinfo=EST))
    store.schedule(future_job, datetime(2026, 1, 2, 9, 31, tzinfo=EST))
    scheduler = Scheduler(store=store, queue=queue)

    moved = scheduler.allocate_due(now=now)

    assert moved == 1
    assert len(store) == 1
    assert len(queue) == 1
    assert queue.dequeue() == due_job
    remaining = store.due_at_or_before(datetime(2026, 1, 2, 9, 31, tzinfo=EST))
    assert [scheduled.job for scheduled in remaining] == [future_job]
