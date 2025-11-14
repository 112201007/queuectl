# QueueCTL - Backend Developer Internship Assignment (Python)

## Overview
A simple CLI-based background job queue system implemented in **Python**, using **SQLite** for persistence.
Features:
- Enqueue jobs (commands)
- Run multiple worker threads
- Retry failed jobs with exponential backoff
- Dead Letter Queue (DLQ)
- Configurable `max_retries` and `backoff_base`
- Persistent storage (`queue.db`)
- CLI using `argparse`

## Setup
1. Ensure you have **Python 3.8+** installed.
2. Clone or extract this repository.
3. Run commands via `python queuectl.py ...`

No external packages required.

## Quick examples

Enqueue a job:
```
python queuectl.py enqueue '{"id":"job1","command":"echo Hello","max_retries":3}'
```

Start workers (runs in foreground; use Ctrl+C to stop gracefully):
```
python queuectl.py worker start --count 2
```

List pending jobs:
```
python queuectl.py list --state pending
```

Show status:
```
python queuectl.py status
```

DLQ list:
```
python queuectl.py dlq list
```

Retry DLQ job:
```
python queuectl.py dlq retry job1
```

Set config:
```
python queuectl.py config set backoff_base 2
```

## Architecture (short)
- `queue.db` (SQLite) stores `jobs`, `config`, and `control`.
- Workers atomically claim jobs using an `UPDATE ... WHERE id = (SELECT id ...)` pattern to avoid race conditions.
- Exponential backoff: `delay = backoff_base ** attempts` seconds. `next_attempt_at` tracks when job is eligible again.
- DLQ = jobs with `state='dead'`.

## Files
- `queuectl.py` - main CLI entrypoint and worker implementation
- `db.py` - database helper and schema migrations
- `test_script.sh` - basic test flow to demonstrate functionality

## Testing
Run:
```
bash test_script.sh
```
This script enqueues a few jobs (successful and failing) and runs a short worker session to demonstrate retrying and DLQ behavior.

## Assumptions & Trade-offs
- Workers run in foreground. To run them in background, use `nohup` or a process manager.
- No priority queues or user authentication.
- Simple atomic locking via SQLite UPDATE pattern; suitable for small scale and tests.