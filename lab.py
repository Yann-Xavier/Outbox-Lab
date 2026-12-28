import math
import multiprocessing
import random
import sqlite3
import struct
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path


class TransientError(Exception):
    """The receiver did not apply the effect and a retry is safe."""


class PermanentError(Exception):
    """The request must be corrected before another attempt."""


def initialize(path):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS history (
                event_id TEXT NOT NULL, attempt INTEGER NOT NULL, action TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox (
                id TEXT PRIMARY KEY NOT NULL, delivered INTEGER NOT NULL DEFAULT 0
            );
        """)
        db.execute("BEGIN IMMEDIATE")
        columns = {row[1] for row in db.execute("PRAGMA table_info(outbox)")}
        if "attempts" not in columns:
            db.execute("ALTER TABLE outbox ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0")
        if "last_error" not in columns:
            db.execute("ALTER TABLE outbox ADD COLUMN last_error TEXT")
        if "next_attempt_at" not in columns:
            db.execute("ALTER TABLE outbox ADD COLUMN next_attempt_at REAL DEFAULT 0")
            db.execute("UPDATE outbox SET next_attempt_at = NULL WHERE delivered = 1")


def _validate_id(event_id):
    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError("event_id must be a non-blank string")


def record(path, event_id):
    _validate_id(event_id)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO events VALUES (?)", (event_id,))
        db.execute("INSERT INTO outbox (id) VALUES (?)", (event_id,))
        _log(db, event_id, "recorded")


def _log(db, event_id, action):
    db.execute(
        """INSERT INTO history(event_id, attempt, action)
           SELECT id, attempts, ? FROM outbox WHERE id = ?""", (action, event_id)
    )


def receive(path, event_id):
    """The ticket itself is the durable effect. A duplicate also succeeds."""
    _validate_id(event_id)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS tickets (id TEXT PRIMARY KEY NOT NULL)")
        db.execute("INSERT INTO tickets VALUES (?) ON CONFLICT(id) DO NOTHING", (event_id,))
    return True


class WorkerBusy(Exception):
    """Retry the review once the active batch or review finishes."""


def _pending_ids(db):
    return [row[0] for row in db.execute(
        """SELECT id FROM outbox WHERE delivered = 0 AND next_attempt_at IS NULL
           ORDER BY rowid"""
    )]


def pending_review(path):
    with _exclusive(path), closing(sqlite3.connect(path)) as db:
        return _pending_ids(db)


def review_status(path):
    """Snapshot of review availability and the sender's last committed outcome."""
    uri = Path(path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        with _exclusive(path, skip_busy=True) as free:
            # Pin the SQLite snapshot before releasing the sidecar for dispatch.
            db.execute("BEGIN")
            db.execute("SELECT rowid FROM outbox LIMIT 1").fetchone()
        # A send in flight already looks like an unscheduled delivery.
        pending = _pending_ids(db) if free else None
        progress = db.execute(
            """SELECT event_id, attempt, action, created_at FROM history
               WHERE action = 'delivered' OR action GLOB 'retry_*' OR action GLOB 'review_*'
               ORDER BY rowid DESC LIMIT 1"""
        ).fetchone()
        return {"busy": not free, "pending_review": pending,
                "last_progress": dict(progress) if progress is not None else None}


def confirm(path, event_id, receiver):
    """Confirm a stopped delivery only after checking the operator-selected receiver."""
    _validate_id(event_id)
    with _exclusive(path), closing(sqlite3.connect(path)) as db, db:
        uri = Path(receiver).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as dest:
            if not dest.execute("SELECT 1 FROM tickets WHERE id = ?", (event_id,)).fetchone():
                return False
        changed = db.execute(
            """UPDATE outbox SET delivered = 1, last_error = NULL
               WHERE id = ? AND delivered = 0 AND next_attempt_at IS NULL""", (event_id,)
        )
        if changed.rowcount != 1:
            return False
        _log(db, event_id, "confirmed")
        return True


@dataclass(frozen=True)
class _Policy:
    max_attempts: int
    base_delay: float
    max_delay: float
    idempotent: bool

    def __post_init__(self):
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 2**63 - 1:
            raise ValueError("max_attempts must be a positive SQLite integer")
        if type(self.idempotent) is not bool:
            raise ValueError("idempotent must be a bool")
        for delay in (self.base_delay, self.max_delay):
            if type(delay) not in (int, float) or not math.isfinite(delay) or delay <= 0:
                raise ValueError("delays must be positive finite seconds")
        if self.base_delay > self.max_delay:
            raise ValueError("base_delay cannot exceed max_delay")

    def retry_at(self, kind, attempt, clock, jitter):
        if attempt >= self.max_attempts or kind in ("permanent", "invalid_ack"):
            return None
        if kind == "unknown" and not self.idempotent:
            return None
        delay = self.base_delay
        for _ in range(attempt - 1):
            if delay >= self.max_delay:
                break
            delay = min(self.max_delay, delay * 2)
        sample = jitter()
        if not 0 <= sample <= 1:
            raise ValueError("jitter must return a value between 0 and 1")
        return clock() + delay * (0.5 + 0.5 * sample)


def _run_batch(path, send, options, completed):
    try:
        dispatch(path, send, **options)
    except Exception:
        # Keep adapter errors (possibly sensitive) out of the child traceback.
        raise SystemExit(1) from None
    completed.value = True


def _monitor(child, reader, timeout, idle_timeout):
    start = time.monotonic()
    total = start + timeout if timeout is not None else math.inf
    idle = start + idle_timeout if idle_timeout is not None else math.inf
    while True:
        deadline = min(total, idle)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if idle_timeout is None:
            child.join(remaining)
            if child.exitcode is not None:
                return
            break
        if not reader.poll(remaining):
            break
        try:
            finished, = struct.unpack("d", reader.recv_bytes(8))
        except EOFError:
            child.join(max(0, deadline - time.monotonic()))
            if child.exitcode is not None:
                return
            break
        if finished >= deadline:
            break
        idle = finished + idle_timeout
    limit = "batch" if total <= idle else "idle"
    raise TimeoutError(f"{limit} deadline exceeded, check delivery state")


def supervise(path, send, *, timeout=None, idle_timeout=None, **options):
    """Limit total batch time and/or time between committed outcomes, in seconds."""
    if timeout is None and idle_timeout is None:
        raise ValueError("set timeout or idle_timeout")
    # Keep waits within a signed 32-bit millisecond interval.
    for value in (timeout, idle_timeout):
        if value is not None and (type(value) not in (int, float) or not 0 < value <= 2_147_483):
            raise ValueError("timeouts must be positive and at most 2147483 seconds")
    ctx = multiprocessing.get_context("spawn")
    # An adapter can exit with code zero before dispatch returns.
    completed = ctx.RawValue("b", False)
    reader, writer = ctx.Pipe(duplex=False)
    with reader, writer:
        options["_progress"] = writer if idle_timeout is not None else None
        child = ctx.Process(target=_run_batch, args=(path, send, options, completed))
        child.start()
        try:
            writer.close()
            _monitor(child, reader, timeout, idle_timeout)
            if child.exitcode != 0 or not completed.value:
                raise RuntimeError(f"worker stopped before completion (exit {child.exitcode})")
        finally:
            if child.is_alive():
                child.kill()
            child.join()
            child.close()


def dispatch(path, send, *, max_attempts=3, base_delay=1, max_delay=60,
             idempotent=False, clock=time.time, jitter=random.random, _progress=None):
    """Skip overlapping runs. Report the first send error after the batch."""
    policy = _Policy(max_attempts, base_delay, max_delay, idempotent)
    with _exclusive(path, skip_busy=True) as acquired:
        if acquired:
            _send_pending(path, send, policy, clock, jitter, _progress)


@contextmanager
def _exclusive(path, *, skip_busy=False):
    # Reserve a separate SQLite file so record() can still write during a send.
    lock_path = str(Path(path).resolve()) + ".dispatch.sqlite"
    with closing(sqlite3.connect(lock_path, timeout=0)) as lock:
        try:
            lock.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode == sqlite3.SQLITE_BUSY:
                if skip_busy:
                    yield False
                    return
                raise WorkerBusy(
                    "Review unavailable. Request not queued. Check review_status() "
                    "and retry once the lock is free."
                ) from error
            raise
        yield True


def _send_pending(path, send, policy, clock, jitter, progress):
    first_error = None
    with closing(sqlite3.connect(path)) as db:
        pending = db.execute(
            """SELECT id, attempts FROM outbox
               WHERE delivered = 0 AND next_attempt_at <= ? AND attempts < ?
                 AND (last_error IS NOT 'unknown' OR ?)
               ORDER BY rowid""",
            (clock(), policy.max_attempts, policy.idempotent),
        ).fetchall()
        for event_id, attempts in pending:
            try:
                _validate_id(event_id)
            except ValueError as error:
                if first_error is None:
                    first_error = error
                continue

            # A crash during send leaves an ambiguous outcome, never a fresh event.
            with db:
                db.execute(
                    """UPDATE outbox SET attempts = attempts + 1, last_error = 'unknown',
                       next_attempt_at = NULL WHERE id = ?""", (event_id,)
                )
                _log(db, event_id, "sending")
            kind = "unknown"
            try:
                result = send(event_id)
                if result is not None and result is not True:
                    kind = "invalid_ack"
                    raise ValueError("send must return None or True on success")
            except Exception as error:
                if isinstance(error, TransientError):
                    kind = "transient"
                elif isinstance(error, PermanentError):
                    kind = "permanent"
                due = policy.retry_at(kind, attempts + 1, clock, jitter)
                with db:
                    db.execute(
                        "UPDATE outbox SET last_error = ?, next_attempt_at = ? WHERE id = ?",
                        (kind, due, event_id),
                    )
                    prefix = "review_" if due is None else "retry_"
                    _log(db, event_id, prefix + kind)
                if first_error is None:
                    first_error = error
            else:
                with db:
                    db.execute(
                        "UPDATE outbox SET delivered = 1, last_error = NULL WHERE id = ?",
                        (event_id,),
                    )
                    _log(db, event_id, "delivered")
            # Only a committed outcome advances the watchdog.
            if progress is not None:
                progress.send_bytes(struct.pack("d", time.monotonic()))
    if first_error is not None:
        raise first_error


if __name__ == "__main__":
    import argparse
    import json

    parser = argparse.ArgumentParser(description="Inspect a local Outbox Lab sender.")
    parser.add_argument("sender", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(review_status(args.sender), indent=2))
    except sqlite3.Error:
        parser.error("Cannot read sender status. Check the path, schema and permissions.")
