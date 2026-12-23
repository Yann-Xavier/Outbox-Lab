# Outbox Lab v1.2

[Português](README.md)

The receiver created a ticket, but the response never arrived. Sending the request again could create a second ticket. This Python and SQLite lab shows when to retry and when to leave the outcome open for investigation.

## Run the tests

Use Python 3.11 or later and a writable local directory. The lab only uses the standard library. Run `python -m unittest -v` from the project root.

`record()` saves the event and its delivery request in one transaction. IDs must be nonblank strings. Each call to `dispatch()` tries each eligible event once, based on the queue at the start of the batch. Independent events can arrive out of order. The worker raises the first delivery exception after processing the batch. Database errors stop the batch immediately.

## Retry rules

| Result of `send(event_id)` | Worker behavior |
| --- | --- |
| `True` or `None` | Marks the event as delivered. A function without an explicit return also confirms delivery. |
| `TransientError` | Schedules another attempt within the limit. Use this only when you know the request had no effect. |
| `PermanentError` | Records `permanent` and stops retrying the event. |
| Any other return value, including `False` | Records `invalid_ack`, stops retrying and reports a `ValueError`. |
| Timeout or other ordinary exception | Records `unknown`. Only schedules a retry if `idempotent=True` and attempts remain. |

The default `max_attempts=3` includes the first send. The interval starts at `base_delay=1` second and doubles up to `max_delay=60` seconds. The worker picks a delay between half the interval and the full interval, measured from the failure. Call `dispatch()` again to process due events. There is no background timer.

Set `idempotent=True` on every run only if the receiver prevents duplicate effects for the same ID. The flag does not provide that protection. The adapter must enforce its own timeout and raise an exception if it cannot confirm the outcome.

## Demo

Save this as `demo.py` in the project root and run `python demo.py`. A simulated clock and the maximum delay in each interval make the example repeatable.

```python
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from lab import TransientError, dispatch, initialize, record

def send(event):
    if event == "A":
        raise TransientError("busy")
    return True

with TemporaryDirectory() as folder:
    path = Path(folder) / "demo.sqlite"
    initialize(path)
    record(path, "A")
    record(path, "B")
    for now in (100, 101, 104, 112):
        try:
            dispatch(path, send, base_delay=4, clock=lambda: now, jitter=lambda: 1)
        except TransientError:
            pass
        with closing(sqlite3.connect(path)) as db:
            print(now, db.execute(
                "SELECT id, delivered, attempts, last_error, next_attempt_at "
                "FROM outbox ORDER BY id"
            ).fetchall())
```

B succeeds once at time 100. A fails at 100, 104 and 112. At 101 the retry is not due yet. After the third attempt, A remains undelivered with `delivered=0` and `next_attempt_at=NULL`. No further attempt is scheduled.

## Upgrade and limits

Stop old workers, back up the database and review pending v1.1 events before resuming delivery. Run `initialize(path)` before the first dispatch. The migration keeps existing rows and starts counters at zero because v1.1 did not track attempts. Old pending events are immediately eligible, even if an earlier acknowledgement was lost. Invalid legacy IDs are preserved and rejected.

The worker records each attempt before sending. If it stops mid-attempt, the outcome stays unknown with no scheduled retry. `last_error` stores a category without the exception message. `next_attempt_at` uses Unix seconds. After a batch, find unscheduled pending events with `SELECT id, attempts, last_error FROM outbox WHERE delivered = 0 AND next_attempt_at IS NULL`.

A sibling `.dispatch.sqlite` file prevents simultaneous dispatches at the same local path. Leave it in place while workers run. An overlapping call returns without sending. The receiver is simulated. The lab does not implement external reconciliation, human review or durable receiver-side deduplication.

[test_lab.py](test_lab.py) and [test_retries.py](test_retries.py) cover transactions, redelivery, cross-process locking, migration, interruption, real process crashes and retry timing. [Webhook Lab](https://github.com/Yann-Xavier/webhook-lab) explores duplicate events on the receiving side.

## Data and privacy

Use synthetic data only. The database stores each event ID, the attempt count, the last error category and the next due time, with no payload and no exception message. Tests create databases in temporary folders and remove them afterwards. Databases created outside the tests are not deleted automatically: to remove the data, stop the workers and delete the database and the `.dispatch.sqlite` file next to it. `*.sqlite` and `*.sqlite3` files are listed in `.gitignore`.
