import sqlite3
from contextlib import closing
from pathlib import Path


def initialize(path):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY NOT NULL);
            CREATE TABLE IF NOT EXISTS outbox (
                id TEXT PRIMARY KEY NOT NULL, delivered INTEGER NOT NULL DEFAULT 0
            );
        """)


def _validate_id(event_id):
    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError("event_id must be a non-blank string")


def record(path, event_id):
    _validate_id(event_id)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO events VALUES (?)", (event_id,))
        db.execute("INSERT INTO outbox (id) VALUES (?)", (event_id,))


def dispatch(path, send):
    """Skip overlapping runs. Report the first send error after the batch."""
    # Reserve a separate SQLite file so record() can still write during a send.
    lock_path = str(Path(path).resolve()) + ".dispatch.sqlite"
    with closing(sqlite3.connect(lock_path, timeout=0)) as lock:
        try:
            lock.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode == sqlite3.SQLITE_BUSY:
                return
            raise
        _send_pending(path, send)


def _send_pending(path, send):
    first_error = None
    with closing(sqlite3.connect(path)) as db:
        pending = db.execute(
            "SELECT id FROM outbox WHERE delivered = 0 ORDER BY rowid"
        ).fetchall()
        for (event_id,) in pending:
            try:
                # Older databases may already contain invalid identifiers.
                _validate_id(event_id)
                result = send(event_id)
                if result is not None and result is not True:
                    raise ValueError("send must return None or True on success")
            except Exception as error:
                if first_error is None:
                    first_error = error
                continue
            with db:
                db.execute("UPDATE outbox SET delivered = 1 WHERE id = ?", (event_id,))
    if first_error is not None:
        raise first_error
