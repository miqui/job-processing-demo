from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor

from job_processing_demo.queue import FifoJobQueue
from job_processing_demo.workers import Consumer, Producer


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
    producers = [
        Producer(
            producer_id=producer_id,
            queue=queue,
            messages=[f"producer-{producer_id} message-1"],
        )
        for producer_id in range(1, args.producers + 1)
    ]

    with ThreadPoolExecutor(max_workers=max(1, args.producers)) as executor:
        for _ in executor.map(lambda producer: producer.produce_all(), producers):
            pass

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

    print(f"processed={processed} remaining={len(queue)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
