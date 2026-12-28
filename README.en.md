# Outbox Lab v1.6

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

## Review after a lost acknowledgement

Save this example as `review.py` and run `python review.py`. The receiver saves the ticket before the timeout. The next run simulates service recovery.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from lab import confirm, dispatch, initialize, pending_review, receive, record

with TemporaryDirectory() as folder:
    src = Path(folder) / "sender.sqlite"
    dst = Path(folder) / "receiver.sqlite"
    initialize(src)
    record(src, "A")

    def lost_ack(key):
        receive(dst, key)
        raise TimeoutError()

    try:
        dispatch(src, lost_ack)
    except TimeoutError:
        pass
    calls = []
    dispatch(src, calls.append, idempotent=True)
    print(calls, pending_review(src))
    print(confirm(src, "A", dst), pending_review(src))
```

The first line shows `[] ['A']`. The worker made no calls and A still needs review. The second shows `True []`. The operator confirmed delivery by checking the ticket at the destination.

`pending_review()` lists unconfirmed deliveries with no scheduled retry, including interrupted attempts. During a batch or another review, both review functions raise `WorkerBusy`. Try again when the operation finishes. The lock covers the whole batch.

`confirm()` opens the destination read-only. It returns `False` if the ticket is missing or the delivery is outside review. An inaccessible database or missing table raises a SQLite error. None of these outcomes triggers a resend.

Use a trusted destination database per integration and never reuse event IDs. The operator selects the file. The lab does not authenticate the operator or verify that they selected the right destination. In `receive()`, the row in `tickets` is the ticket. Its primary key prevents duplicates even after reopening the file. This guarantee does not extend to external API calls.

Run `SELECT event_id, attempt, action, created_at FROM history ORDER BY rowid`. Each change and its history entry share a transaction. A crash during delivery can leave `sending` as the last entry. Use synthetic IDs and protect local files.

## Was the confirmation queued?

If `confirm()` raises `WorkerBusy`, the review request was rejected. Nothing was queued. A batch or another review may hold the lock. Check the sender before trying again.

```sh
python lab.py sender.sqlite
```

Replace `sender.sqlite` with the path to an initialized sender database. In Python, call `review_status(src)`. The command prints the same result as JSON.

| Field | How to interpret it |
| --- | --- |
| `busy` | Indicates whether the lock was busy at the time of the check. It does not identify the holder. |
| `pending_review` | Returns `null` while busy. When the lock is free, it lists IDs awaiting review. An empty list means there was nothing to review. |
| `last_progress` | The last send outcome committed by the sender, with ID, attempt, action and UTC timestamp. Returns `null` if no outcome exists yet. |

In the [two-process test](test_supervisor.py), A finishes and B stalls during the send. The snapshot shows `busy=true`, `pending_review=null` and A as the last progress. After the test kills the process, B appears in review. On restart, the worker sends only C.

If the lock is free and the ID is still listed, try `confirm(src, event_id, dst)` with the correct receiver. Another operation can acquire the lock between calls. If that happens, check again. The snapshot never authorizes a resend.

The last outcome may come from an earlier batch. Committed deliveries and failures count as progress. Starting a send, recording an event or confirming manually does not update this field.

The check opens the sender read-only and tries to reserve the sidecar lock only to establish the snapshot. The sidecar requires write access. This can create the lock file and cause a concurrent dispatch to skip a run. Check on demand. A later dispatch can process eligible events after a skipped run. Version 1.6 keeps the v1.5 schema.

## What if the worker stops halfway through a batch?

`dispatch()` has no deadline of its own. A stalled send holds the lock while the process stays alive. To limit the wait, run the batch with `supervise()`. The supervisor starts a separate process. If the deadline expires, it kills the child, waits for it to exit and raises `TimeoutError`.

Run `python -m unittest -v test_supervisor` from the project root. The tests simulate a crash and a stalled send after the receiver saves B but before the worker records the acknowledgment.

| Event | After interruption | On the next run |
| --- | --- | --- |
| A | Delivery confirmed | The worker skips A. |
| B | Outcome `unknown`, no scheduled retry | B stays under review. The operator confirms delivery by checking the receiver. |
| C | No attempts | The worker sends C. |

The stall test allows five seconds for the batch. Review raises `WorkerBusy` while the worker holds the lock. Once the process exits, review works again without deleting the lock file. If the interruption happens before the receiver saves B, missing evidence leaves the delivery open for review.

To run a supervised batch, save the example as `batch.py` and run `python batch.py`. It prints `[]` because the receiver acknowledges every delivery.

```python
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from lab import initialize, pending_review, receive, record, supervise

if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        src = Path(folder) / "sender.sqlite"
        dst = Path(folder) / "receiver.sqlite"
        initialize(src)
        for key in "ABC":
            record(src, key)
        supervise(src, partial(receive, dst), timeout=15)
        print(pending_review(src))
```

The deadline in seconds starts after `start()` and covers the entire batch, including child initialization. Use importable functions and arguments that work with `spawn` serialization. In-memory changes stay in the child. If another batch holds the lock, dispatch returns without sending.

A send failure reported by the child or an early exit raises `RuntimeError` in the supervisor. Check the database for pending work. The deadline cannot cancel a remote operation. Set timeouts in the adapter as well. Supervision covers only the direct child and depends on the supervisor staying alive and the operating system terminating the child.

## Slow batch or stalled send?

In the [supervisor tests](test_supervisor.py), eight half-second sends take at least four seconds. With `idle_timeout=3`, the batch finishes. With the same idle limit, if the second send stalls after saving the ticket, the supervisor stops the worker even while another thread emits heartbeats. B stays under review. Only C is sent on restart.

To try both limits together, replace the call above with `supervise(src, partial(receive, dst), timeout=15, idle_timeout=3)`.

- `timeout` caps the entire batch. `idle_timeout` measures time since startup or the last committed outcome. Whichever expires first stops the process.
- The supervisor uses a monotonic clock. Committing a delivery or failure resets the idle timer. Starting a send does not. The child still reports handled errors at the end of the batch.
- A single slow send can exceed the limit even when it is working. Allow enough time for child startup and the slowest expected attempt.

Supply at least one positive limit of up to 2,147,483 seconds. Versions 1.3 and 1.4 use the same database schema as 1.5.

## Upgrade and limits

Stop old workers, back up the database and review pending v1.1 events before resuming delivery. Run `initialize(path)` before the first dispatch. The migration keeps existing rows and starts counters at zero because v1.1 did not track attempts. Old pending events are immediately eligible, even if an earlier acknowledgement was lost. Invalid legacy IDs are preserved and rejected.

The worker records each attempt before sending. If it stops mid-attempt, the outcome stays unknown with no scheduled retry. `last_error` stores a category without the exception message. `next_attempt_at` uses Unix seconds. After a batch, find unscheduled pending events with `SELECT id, attempts, last_error FROM outbox WHERE delivered = 0 AND next_attempt_at IS NULL`.

To upgrade from v1.2, stop workers, back up the database and run `initialize(path)`. Existing attempts and deadlines survive the upgrade. History starts with v1.3. Keep the `.dispatch.sqlite` lock file in place during use. An overlapping dispatch returns without sending.

[test_review.py](test_review.py) covers review, concurrency, migration and redelivery. [test_lab.py](test_lab.py) and [test_retries.py](test_retries.py) cover transactions, redelivery, cross-process locking, migration, interruption, real process crashes and retry timing. [Webhook Lab](https://github.com/Yann-Xavier/webhook-lab) explores duplicate events on the receiving side.

## Data and privacy

Use synthetic data only. The sender database stores each event ID, the attempt count, the last error category, the next due time and, in `history`, every action with a timestamp, with no payload and no exception message. The receiver database used by `receive()` stores only IDs in `tickets`. History has no automatic retention and grows with every attempt. Tests create databases in temporary folders and remove them afterwards. To remove data created outside the tests, stop the workers and delete the sender database, the `.dispatch.sqlite` file next to it and the receiver database. `*.sqlite` and `*.sqlite3` files are listed in `.gitignore`.
