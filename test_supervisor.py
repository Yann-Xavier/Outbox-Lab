import multiprocessing
import os
import sqlite3
import time
import unittest
from contextlib import closing
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread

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


def slow(dest, key):
    time.sleep(0.5)
    lab.receive(dest, key)


def slow_failure(key):
    time.sleep(0.5)
    raise lab.PermanentError("private detail")


def heartbeat(dest, key):
    if key == "B":
        def pulse():
            with open(str(dest) + ".pulse", "ab", buffering=0) as log:
                while True:
                    log.write(b".")
                    time.sleep(0.1)
        Thread(target=pulse, daemon=True).start()
    interrupted(dest, "hang", key)


def pause_after_first(pipe, key):
    if key == "B":
        pause(pipe, key)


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

    def test_status_before_during_and_after_crash(self):
        self.assertEqual(lab.review_status(self.src),
                         {"busy": False, "pending_review": [], "last_progress": None})
        ctx = multiprocessing.get_context("spawn")
        reader, writer = ctx.Pipe(duplex=False)
        with reader, writer:
            child = ctx.Process(target=lab.dispatch,
                                args=(self.src, partial(pause_after_first, writer)))
            child.start()
            try:
                self.assertTrue(reader.poll(15))
                self.assertEqual(reader.recv(), "B")
                state = lab.review_status(self.src)
                self.assertTrue(state["busy"])
                self.assertIsNone(state["pending_review"])
                progress = state["last_progress"]
                self.assertEqual(progress["event_id"], "A")
                self.assertEqual(progress["action"], "delivered")
                self.assertEqual(progress["attempt"], 1)
                self.assertTrue(progress["created_at"])
                with self.assertRaisesRegex(lab.WorkerBusy, "not queued"):
                    lab.confirm(self.src, "B", self.dst)
            finally:
                child.kill()
                child.join(10)
                child.close()
        self.assertEqual(lab.review_status(self.src),
                         {"busy": False, "pending_review": ["B"], "last_progress": progress})
        sent = []
        lab.dispatch(self.src, sent.append)
        self.assertEqual(sent, ["C"])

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

    def test_progress_keeps_long_batch_alive(self):
        for key in "DEFGH":
            lab.record(self.src, key)
        lab.supervise(self.src, partial(slow, self.dst), idle_timeout=3)
        with closing(sqlite3.connect(self.dst)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM tickets").fetchone(), (8,))
        lab.dispatch(self.src, self.fail)

    def test_heartbeat_does_not_hide_stalled_send(self):
        with self.assertRaisesRegex(TimeoutError, "idle"):
            lab.supervise(self.src, partial(heartbeat, self.dst), idle_timeout=3, timeout=12)
        self.assertGreater(Path(str(self.dst) + ".pulse").stat().st_size, 1)
        self.check_recovery()

    def test_progress_cannot_extend_total_limit(self):
        for key in "DEFGH":
            lab.record(self.src, key)
        with self.assertRaisesRegex(TimeoutError, "batch"):
            lab.supervise(self.src, partial(slow, self.dst), timeout=3, idle_timeout=5)

    def test_committed_failures_are_progress_but_not_success(self):
        for key in "DEFGH":
            lab.record(self.src, key)
        with self.assertRaisesRegex(RuntimeError, "exit 1"):
            lab.supervise(self.src, slow_failure, idle_timeout=3)
        self.assertEqual(lab.pending_review(self.src), list("ABCDEFGH"))

    def test_invalid_idle_limit(self):
        for value in (0, -1, True, "5", float("nan"), float("inf"), None, 10**400):
            with self.assertRaises(ValueError):
                lab.supervise(self.src, print, idle_timeout=value)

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
        for value in (0, -1, True, "5", float("nan"), float("inf"), 10**400):
            with self.assertRaises(ValueError):
                lab.supervise(self.src, print, timeout=value)
        sent = []
        lab.dispatch(self.src, sent.append)
        self.assertEqual(sent, list("ABC"))
