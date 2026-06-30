from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor

from job_processing_demo.queue import FifoJobQueue
from job_processing_demo.scheduler import (
    Scheduler,
    ScheduleStore,
    current_est,
    parse_est_timestamp,
)
from job_processing_demo.workers import Consumer, Producer


def _parse_bool(value: str) -> bool:
    normalized = value.lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    raise argparse.ArgumentTypeError("must be true or false")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="job-processing-demo",
        description="Run local producer/consumer echo job processing demo.",
    )
    parser.add_argument(
        "--producers",
        type=int,
        required=True,
        help="Number of producers to run in parallel; must be >= 0.",
    )
    parser.add_argument(
        "--consumers",
        type=int,
        required=True,
        help="Number of consumers to run in parallel; must be >= 0.",
    )
    parser.add_argument(
        "--enable-scheduling",
        type=_parse_bool,
        default=False,
        help="Enable EST scheduled jobs; accepts true or false. Defaults to false.",
    )
    parser.add_argument(
        "--schedule-at",
        help=(
            "ISO-8601 timestamp interpreted as America/New_York time when scheduling is enabled; "
            "defaults to the current EST time."
        ),
    )
    return parser


def _non_negative(value: int, name: str) -> None:
    if value < 0:
        raise SystemExit(f"{name} must be >= 0")


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = build_parser()
    args = parser.parse_args(argv)
    _non_negative(args.producers, "--producers")
    _non_negative(args.consumers, "--consumers")

    queue = FifoJobQueue()
    schedule_store = ScheduleStore() if args.enable_scheduling else None
    schedule_at = None
    if args.enable_scheduling:
        try:
            schedule_at = (
                parse_est_timestamp(args.schedule_at) if args.schedule_at else current_est()
            )
        except ValueError as exc:
            parser.error(str(exc))
    producers = [
        Producer(
            producer_id=producer_id,
            queue=queue,
            messages=[f"producer-{producer_id} message-1"],
            schedule_store=schedule_store,
            schedule_at=schedule_at,
        )
        for producer_id in range(1, args.producers + 1)
    ]

    with ThreadPoolExecutor(max_workers=max(1, args.producers)) as executor:
        for _ in executor.map(lambda producer: producer.produce_all(), producers):
            pass

    if schedule_store is not None:
        Scheduler(store=schedule_store, queue=queue).allocate_due(now=current_est())

    consumers = [
        Consumer(consumer_id=consumer_id, queue=queue)
        for consumer_id in range(1, args.consumers + 1)
    ]
    processed = 0
    with ThreadPoolExecutor(max_workers=max(1, args.consumers)) as executor:
        for results in executor.map(lambda consumer: consumer.consume_available(), consumers):
            for result in results:
                print(result)
            processed += len(results)

    summary = f"processed={processed} remaining={len(queue)}"
    if schedule_store is not None:
        summary = f"{summary} scheduled_remaining={len(schedule_store)}"
    print(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
