import json
import sqlite3
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

import lab


class ReviewTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "sender.sqlite"
        self.dest = Path(tmp.name) / "receiver.sqlite"
        lab.initialize(self.path)
        lab.record(self.path, "A")

    def rows(self, sql, path=None):
        with closing(sqlite3.connect(path or self.path)) as db:
            return db.execute(sql).fetchall()

    def lost(self, key):
        lab.receive(self.dest, key)
        raise TimeoutError("private detail")

    def test_recovery_and_manual_confirmation(self):
        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, self.lost)
        lab.initialize(self.path)
        lab.dispatch(self.path, self.fail, idempotent=True)
        self.assertEqual(lab.pending_review(self.path), ["A"])
        self.assertTrue(lab.confirm(self.path, "A", self.dest))
        self.assertFalse(lab.confirm(self.path, "A", self.dest))
        lab.dispatch(self.path, self.fail)
        self.assertEqual(lab.pending_review(self.path), [])
        self.assertEqual(self.rows("SELECT delivered, attempts FROM outbox"), [(1, 1)])
        self.assertEqual(self.rows("SELECT action FROM history ORDER BY rowid"),
                         [("recorded",), ("sending",), ("review_unknown",), ("confirmed",)])

    def test_receiver_reopens_after_lost_ack(self):
        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, self.lost, idempotent=True, clock=lambda: 0)
        lab.dispatch(self.path, lambda key: lab.receive(self.dest, key),
                     idempotent=True, clock=lambda: 2)
        self.assertEqual(self.rows("SELECT id FROM tickets", self.dest), [("A",)])
        self.assertEqual(self.rows("SELECT delivered, attempts FROM outbox"), [(1, 2)])
        self.assertEqual(self.rows("SELECT action FROM history ORDER BY rowid"),
                         [("recorded",), ("sending",), ("retry_unknown",),
                          ("sending",), ("delivered",)])

    def test_missing_evidence_keeps_review_open(self):
        lab.receive(self.dest, "B")
        self.assertFalse(lab.confirm(self.path, "A", self.dest))

        def timeout(key):
            raise TimeoutError()

        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, timeout)
        self.assertFalse(lab.confirm(self.path, "A", self.dest))
        self.assertEqual(lab.pending_review(self.path), ["A"])
        lab.dispatch(self.path, self.fail)

    def test_manual_action_during_send(self):
        started, resume = Event(), Event()

        def send(key):
            lab.receive(self.dest, key)
            started.set()
            if not resume.wait(10):
                raise RuntimeError("test timed out")
            raise TimeoutError()

        with ThreadPoolExecutor(1) as pool:
            worker = pool.submit(lab.dispatch, self.path, send)
            try:
                self.assertTrue(started.wait(10))
                with self.assertRaisesRegex(lab.WorkerBusy, "not queued"):
                    lab.confirm(self.path, "A", self.dest)
                with self.assertRaises(lab.WorkerBusy):
                    lab.pending_review(self.path)
            finally:
                resume.set()
            with self.assertRaises(TimeoutError):
                worker.result()
        self.assertTrue(lab.confirm(self.path, "A", self.dest))
        lab.dispatch(self.path, self.fail)
        self.assertEqual(self.rows("SELECT count(*) FROM tickets", self.dest), [(1,)])

    def test_status_cli(self):
        command = [sys.executable, "-B", lab.__file__]
        result = subprocess.run([*command, str(self.path)], capture_output=True,
                                text=True, check=True, timeout=10)
        self.assertEqual(json.loads(result.stdout), lab.review_status(self.path))
        failure = subprocess.run([*command, str(self.dest)], capture_output=True,
                                 text=True, timeout=10)
        self.assertNotEqual(failure.returncode, 0)
        self.assertNotIn("Traceback", failure.stderr)
        self.assertFalse(self.dest.exists())

    def test_status_does_not_create_missing_sender(self):
        missing = self.path.with_name("missing.sqlite")
        with self.assertRaises(sqlite3.OperationalError):
            lab.review_status(missing)
        self.assertFalse(missing.exists())

    def test_status_during_another_review(self):
        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, self.lost)
        before = self.rows("SELECT * FROM history")
        with lab._exclusive(self.path):
            state = lab.review_status(self.path)
            self.assertTrue(state["busy"])
            self.assertIsNone(state["pending_review"])
            self.assertEqual(state["last_progress"]["action"], "review_unknown")
            with self.assertRaisesRegex(lab.WorkerBusy, "not queued"):
                lab.confirm(self.path, "A", self.dest)
        self.assertEqual(before, self.rows("SELECT * FROM history"))
        self.assertEqual(lab.review_status(self.path)["pending_review"], ["A"])
        self.assertTrue(lab.confirm(self.path, "A", self.dest))
        after = lab.review_status(self.path)
        self.assertEqual(after["pending_review"], [])
        self.assertEqual(after["last_progress"], state["last_progress"])

    def test_status_counts_retry_not_new_records_as_progress(self):
        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, self.lost, idempotent=True)
        lab.record(self.path, "B")
        state = lab.review_status(self.path)
        self.assertFalse(state["busy"])
        self.assertEqual(state["pending_review"], [])
        self.assertEqual(state["last_progress"]["action"], "retry_unknown")
        self.assertNotIn("private detail", str(state))

    def test_invalid_id(self):
        with self.assertRaises(ValueError):
            lab.receive(self.dest, "  ")
        with self.assertRaises(ValueError):
            lab.confirm(self.path, None, self.dest)

    def test_upgrade_stopped_event(self):
        old = self.path.with_name("old.sqlite")
        with closing(sqlite3.connect(old)) as db, db:
            db.executescript("""
                CREATE TABLE outbox (id TEXT PRIMARY KEY, delivered INTEGER,
                    attempts INTEGER, last_error TEXT, next_attempt_at REAL);
                INSERT INTO outbox VALUES ('A', 0, 3, 'unknown', NULL);
            """)
        lab.initialize(old)
        lab.dispatch(old, self.fail, idempotent=True)
        self.assertEqual(lab.pending_review(old), ["A"])
        self.assertEqual(self.rows("SELECT attempts, last_error FROM outbox", old),
                         [(3, "unknown")])

    def test_fresh_process_and_concurrent_duplicates(self):
        subprocess.run(
            [sys.executable, "-B", "-c",
             "import lab, sys; lab.receive(sys.argv[1], 'A')", str(self.dest)],
            cwd=Path(__file__).resolve().parent, check=True,
        )
        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(lambda key: lab.receive(self.dest, key), "AABB"))
        self.assertEqual(results, [True] * 4)
        self.assertEqual(self.rows("SELECT id FROM tickets ORDER BY id", self.dest),
                         [("A",), ("B",)])

    def test_history_failure_rolls_back_confirmation(self):
        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, self.lost)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TRIGGER reject_history BEFORE INSERT ON history
                          BEGIN SELECT RAISE(ABORT, 'test'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            lab.confirm(self.path, "A", self.dest)
        self.assertEqual(lab.pending_review(self.path), ["A"])

    def test_unavailable_receiver_does_not_create_evidence(self):
        with self.assertRaises(TimeoutError):
            lab.dispatch(self.path, self.lost)
        missing = self.dest.with_name("missing.sqlite")
        with self.assertRaises(sqlite3.OperationalError):
            lab.confirm(self.path, "A", missing)
        self.assertFalse(missing.exists())
        self.assertEqual(lab.pending_review(self.path), ["A"])
