import multiprocessing
import os
import sqlite3
import unittest
from contextlib import closing
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

import lab


def interrupted(dest, mode, key):
    lab.receive(dest, key)
    if key == "B":
        if mode == "crash":
            os._exit(17)
        if mode == "exit":
            os._exit(0)
        if mode == "error":
            raise TimeoutError("private detail")
        if not Event().wait(30):
            raise AssertionError("supervisor did not stop the worker")


def pause(pipe, key):
    pipe.send(key)
    Event().wait()


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.src = Path(tmp.name) / "sender.sqlite"
        self.dst = Path(tmp.name) / "receiver.sqlite"
        lab.initialize(self.src)
        for key in "ABC":
            lab.record(self.src, key)

    def test_live_worker_blocks_review_until_killed(self):
        ctx = multiprocessing.get_context("spawn")
        reader, writer = ctx.Pipe(duplex=False)
        with reader, writer:
            child = ctx.Process(target=lab.dispatch, args=(self.src, partial(pause, writer)))
            child.start()
            try:
                self.assertTrue(reader.poll(15))
                self.assertEqual(reader.recv(), "A")
                with self.assertRaises(lab.WorkerBusy):
                    lab.pending_review(self.src)
                with self.assertRaises(lab.WorkerBusy):
                    lab.confirm(self.src, "A", self.dst)
                lab.dispatch(self.src, self.fail)
                self.assertTrue(child.is_alive())
            finally:
                child.kill()
                child.join(10)
                child.close()
        self.assertEqual(lab.pending_review(self.src), ["A"])

    def check_recovery(self):
        with closing(sqlite3.connect(self.src)) as db:
            self.assertEqual(db.execute(
                "SELECT id, delivered, attempts, last_error, next_attempt_at "
                "FROM outbox ORDER BY id"
            ).fetchall(), [("A", 1, 1, None, None), ("B", 0, 1, "unknown", None),
                           ("C", 0, 0, None, 0)])
        self.assertEqual(lab.pending_review(self.src), ["B"])
        sent = []

        def resume(key):
            sent.append(key)
            return lab.receive(self.dst, key)

        lab.dispatch(self.src, resume, idempotent=True)
        self.assertEqual(sent, ["C"])
        self.assertTrue(lab.confirm(self.src, "B", self.dst))
        lab.dispatch(self.src, self.fail)
        with closing(sqlite3.connect(self.dst)) as db:
            self.assertEqual(db.execute("SELECT id FROM tickets ORDER BY id").fetchall(),
                             [("A",), ("B",), ("C",)])

    def test_crash_after_receiver_commit(self):
        with self.assertRaisesRegex(RuntimeError, "17"):
            lab.supervise(self.src, partial(interrupted, self.dst, "crash"), timeout=15)
        self.check_recovery()

    def test_early_exit_zero_is_not_success(self):
        with self.assertRaisesRegex(RuntimeError, "exit 0"):
            lab.supervise(self.src, partial(interrupted, self.dst, "exit"), timeout=15)
        self.check_recovery()

    def test_stalled_worker_is_stopped_before_review(self):
        with self.assertRaises(TimeoutError):
            lab.supervise(self.src, partial(interrupted, self.dst, "hang"), timeout=5)
        self.check_recovery()

    def test_success(self):
        lab.supervise(self.src, partial(lab.receive, self.dst), timeout=15)
        with closing(sqlite3.connect(self.dst)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM tickets").fetchone(), (3,))
        lab.dispatch(self.src, self.fail)

    def test_sender_error_is_not_a_supervisor_timeout(self):
        with self.assertRaises(RuntimeError) as caught:
            lab.supervise(self.src, partial(interrupted, self.dst, "error"), timeout=15)
        self.assertNotIn("private detail", str(caught.exception))
        self.assertEqual(lab.pending_review(self.src), ["B"])
        lab.dispatch(self.src, self.fail)

    def test_invalid_deadline(self):
        for value in (0, -1, True, "5", float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                lab.supervise(self.src, print, timeout=value)
        sent = []
        lab.dispatch(self.src, sent.append)
        self.assertEqual(sent, list("ABC"))
