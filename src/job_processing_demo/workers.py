from __future__ import annotations

import logging
from collections.abc import Iterable

from job_processing_demo.jobs import Job, execute_job
from job_processing_demo.queue import FifoJobQueue

logger = logging.getLogger(__name__)


class Producer:
    """Generates echo jobs and places them in a FIFO queue."""

    def __init__(self, producer_id: int, queue: FifoJobQueue, messages: Iterable[str]) -> None:
        self.producer_id = producer_id
        self.queue = queue
        self.messages = list(messages)

    def produce_all(self) -> list[Job]:
        produced: list[Job] = []
        for message in self.messages:
            job = Job(type="echo", message=message)
            self.queue.enqueue(job)
            produced.append(job)
            logger.info("producer=%s enqueued job=%s", self.producer_id, job.to_json())
        return produced


class Consumer:
    """Consumes jobs from a FIFO queue and executes supported job types."""

    def __init__(self, consumer_id: int, queue: FifoJobQueue) -> None:
        self.consumer_id = consumer_id
        self.queue = queue

    def consume_available(self) -> list[str]:
        results: list[str] = []
        while True:
            job = self.queue.dequeue()
            if job is None:
                logger.info("consumer=%s found queue empty", self.consumer_id)
                return results
            logger.info("consumer=%s loaded job=%s", self.consumer_id, job.to_json())
            try:
                result = execute_job(job)
            except ValueError:
                logger.exception("consumer=%s failed job=%s", self.consumer_id, job.to_json())
                continue
            logger.info("consumer=%s executed echo result=%s", self.consumer_id, result)
            results.append(result)
