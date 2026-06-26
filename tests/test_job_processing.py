import pytest

from job_processing_demo.jobs import Job, execute_job
from job_processing_demo.queue import FifoJobQueue
from job_processing_demo.workers import Consumer, Producer


def test_producer_generates_echo_job_and_places_it_in_fifo_queue() -> None:
    queue = FifoJobQueue()
    producer = Producer(producer_id=1, queue=queue, messages=["hello from producer"])

    produced = producer.produce_all()

    assert produced == [Job(type="echo", message="hello from producer")]
    assert len(queue) == 1
    assert queue.dequeue() == Job(type="echo", message="hello from producer")


def test_consumer_loads_consumes_and_executes_echo_job_by_type() -> None:
    queue = FifoJobQueue()
    queue.enqueue(Job(type="echo", message="hello consumer"))
    consumer = Consumer(consumer_id=1, queue=queue)

    results = consumer.consume_available()

    assert results == ["hello consumer"]
    assert len(queue) == 0


def test_queue_length_tracks_fifo_items() -> None:
    queue = FifoJobQueue()

    assert len(queue) == 0

    queue.enqueue(Job(type="echo", message="first"))
    queue.enqueue(Job(type="echo", message="second"))

    assert len(queue) == 2
    assert queue.dequeue().message == "first"
    assert len(queue) == 1
    assert queue.dequeue().message == "second"
    assert len(queue) == 0


def test_job_json_schema_has_exactly_type_and_message() -> None:
    job = Job(type="echo", message="hello json")

    assert job.to_json() == '{"type":"echo","message":"hello json"}'
    assert Job.from_json('{"type":"echo","message":"hello json"}') == job

    with pytest.raises(ValueError, match="exactly"):
        Job.from_json('{"type":"echo","message":"hello", "extra": "not allowed"}')


def test_unsupported_job_type_fails_and_can_be_logged_by_consumer() -> None:
    with pytest.raises(ValueError, match="Unsupported job type"):
        execute_job(Job(type="unknown", message="hello"))
