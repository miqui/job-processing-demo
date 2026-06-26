# Job Processing Demo

Local Python producer/consumer job processing demo built with Python 3.10+, `uv`, `pytest`, and `ruff`.

## Requirements implemented

- One CLI: `job-processing-demo`
- CLI params: `--producers` and `--consumers`
- Producers run in parallel with no hard-coded maximum, log activity, generate `echo` jobs, and enqueue them in FIFO order.
- Queue is in-memory FIFO, with no DLQ. Job failures are logged by consumers.
- Consumers run in parallel with no hard-coded maximum, log activity, load jobs from the queue, and execute supported jobs by type.
- Job JSON schema has exactly two attributes: `type: string` and `message: string`.
- Supported job type: `echo`.
- Message length is not limited by application logic.

## Usage

```bash
uv run job-processing-demo --producers 2 --consumers 2
```

## Development

```bash
uv run pytest
uv run ruff check .
```

## Design notes

Business logic is separated from the CLI:

- `jobs.py`: job schema, JSON serialization/deserialization, job execution
- `queue.py`: thread-safe in-memory FIFO queue
- `workers.py`: producer and consumer classes
- `cli.py`: argparse CLI and concurrent orchestration
