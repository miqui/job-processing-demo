# Job Processing Demo

Local Python producer/consumer job processing demo built with Python 3.10+, `uv`, `pytest`, and `ruff`.

## Requirements implemented

- One CLI: `job-processing-demo`
- CLI params: `--producers` and `--consumers`
- Optional schedule params: `--enable-scheduling true|false` and `--schedule-at`.
- Producers run in parallel with no hard-coded maximum, log activity, generate `echo` jobs, and enqueue them in FIFO order when scheduling is disabled.
- Scheduling stores jobs in a separate in-memory schedule store and moves due jobs into the FIFO queue for workers based on an America/New_York timestamp.
- Queue is in-memory FIFO, with no DLQ. Job failures are logged by consumers.
- Consumers run in parallel with no hard-coded maximum, log activity, load jobs from the queue, and execute supported jobs by type.
- Job JSON schema has exactly two attributes: `type: string` and `message: string`.
- Supported job type: `echo`.
- Message length is not limited by application logic.

## Usage

```bash
uv run job-processing-demo --producers 2 --consumers 2
```

Enable scheduling. Without `--schedule-at`, jobs are scheduled for the current `America/New_York`
time so the demo runs immediately:

```bash
uv run job-processing-demo --producers 2 --consumers 2 --enable-scheduling true
```

Schedule for a specific EST timestamp:

```bash
uv run job-processing-demo --producers 2 --consumers 2 --enable-scheduling true --schedule-at 2026-01-02T09:30:00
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
- `scheduler.py`: EST-only schedule store and due-job allocation into FIFO
- `workers.py`: producer and consumer classes
- `cli.py`: argparse CLI and concurrent orchestration
