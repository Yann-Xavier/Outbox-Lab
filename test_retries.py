import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import lab


class RetryTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "lab.sqlite"
        lab.initialize(self.path)
        lab.record(self.path, "A")
        self.now = 100
        self.calls = []

    def state(self):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(
                "SELECT delivered, attempts, last_error, next_attempt_at FROM outbox"
            ).fetchone()

    def run_batch(self, send, **options):
        lab.dispatch(self.path, send, clock=lambda: self.now, **options)

    def timeout(self, event):
        self.calls.append(event)
        raise TimeoutError("private payload")

    def test_timeout_without_idempotency_stops(self):
        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, self.timeout)
        lab.dispatch(self.path, self.calls.append)
        self.assertEqual(self.calls, ["A"])
        self.assertEqual(self.state(), (0, 1, "unknown", None))

    def test_permanent_failure_stops_even_with_idempotency(self):
        def reject(event):
            raise lab.PermanentError("private payload")

        with self.assertRaises(lab.PermanentError):
            self.run_batch(reject, idempotent=True)
        self.run_batch(self.calls.append, idempotent=True)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.state(), (0, 1, "permanent", None))

    def test_backoff_survives_restart_and_caps_delay(self):
        def busy(event):
            self.calls.append(event)
            raise lab.TransientError()

        for start, due in [(100, 104), (104, 112), (112, 122)]:
            self.now = start
            with self.assertRaises(lab.TransientError):
                self.run_batch(busy, max_attempts=4, base_delay=4, max_delay=10,
                               jitter=lambda: 1)
            self.assertEqual(self.state(), (0, len(self.calls), "transient", due))
            lab.initialize(self.path)
            self.now = due - 1
            self.run_batch(self.calls.append, max_attempts=4)
            self.assertEqual(self.state()[0], 0)
        self.now = 122
        self.run_batch(self.calls.append, max_attempts=4)
        self.assertEqual(self.state(), (1, 4, None, None))
        self.assertEqual(self.calls, ["A"] * 4)

    def test_unknown_result_requires_safe_retry_on_every_run(self):
        with self.assertRaises(TimeoutError):
            self.run_batch(self.timeout, idempotent=True, base_delay=8, jitter=lambda: 0)
        self.assertEqual(self.state(), (0, 1, "unknown", 104))
        self.now = 104
        self.run_batch(self.calls.append)
        self.assertEqual(self.calls, ["A"])
        self.run_batch(self.calls.append, idempotent=True)
        self.assertEqual(self.state(), (1, 2, None, None))

    def test_limit_includes_first_send(self):
        for tick in (100, 200):
            self.now = tick
            with self.assertRaises(TimeoutError):
                self.run_batch(self.timeout, max_attempts=2, idempotent=True)
        self.now = 999
        self.run_batch(self.calls.append, idempotent=True)
        self.assertEqual(self.calls, ["A", "A"])
        self.assertEqual(self.state(), (0, 2, "unknown", None))

    def test_interrupted_send_is_not_replayed_blindly(self):
        def interrupt(event):
            raise KeyboardInterrupt()

        with self.assertRaises(KeyboardInterrupt):
            lab.dispatch(self.path, interrupt)
        lab.dispatch(self.path, self.calls.append)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.state(), (0, 1, "unknown", None))

    def test_invalid_policy_never_calls_sender(self):
        for options in (dict(max_attempts=0), dict(base_delay=-1),
                        dict(max_delay=float("inf")), dict(idempotent="false"),
                        dict(base_delay=5, max_delay=4)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.run_batch(self.calls.append, **options)
        self.assertEqual(self.calls, [])

    def test_upgrade_preserves_delivered_and_pending(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                DROP TABLE outbox;
                CREATE TABLE outbox (id TEXT PRIMARY KEY NOT NULL,
                                     delivered INTEGER NOT NULL DEFAULT 0);
                INSERT INTO outbox VALUES ('A', 1), ('B', 0);
            """)
        lab.initialize(self.path)
        lab.initialize(self.path)
        lab.dispatch(self.path, self.calls.append)
        self.assertEqual(self.calls, ["B"])
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute(
                "SELECT id, delivered, attempts FROM outbox ORDER BY id"
            ).fetchall(), [("A", 1, 0), ("B", 1, 1)])
