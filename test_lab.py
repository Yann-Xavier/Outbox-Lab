import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from lab import dispatch, initialize, pending_review, record

HERE = Path(__file__).resolve().parent


def run_and_crash(code, *args):
    """Run code in a new process that ends with os._exit, without cleanup."""
    script = f"import os, sys\nsys.path.insert(0, {str(HERE)!r})\n{code}\n"
    result = subprocess.run([sys.executable, "-B", "-c", script, *map(str, args)], timeout=15)
    if result.returncode != 17:
        raise AssertionError(f"expected deliberate exit 17, got {result.returncode}")


class OutboxTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "lab.sqlite"
        initialize(self.path)

    def outbox_row(self, event_id):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(
                "SELECT delivered, attempts, last_error, next_attempt_at "
                "FROM outbox WHERE id = ?", (event_id,)
            ).fetchone()

    def test_crash_helper_rejects_normal_return_and_unrelated_failure(self):
        for code in ("pass", "raise SystemExit(1)"):
            with self.subTest(code=code), self.assertRaises(AssertionError):
                run_and_crash(code)

    def test_recovers_pending_event_after_restart(self):
        # O processo grava o evento e morre antes de qualquer envio.
        run_and_crash(
            "from lab import record\nrecord(sys.argv[1], 'event-1')\nos._exit(17)", self.path
        )
        sent = []
        dispatch(self.path, sent.append)
        dispatch(self.path, sent.append)
        self.assertEqual(sent, ["event-1"])

    def test_process_crash_after_send_is_not_resent(self):
        # O processo envia e morre antes de registrar o resultado.
        record(self.path, "event-1")
        received = self.path.with_name("received.txt")
        run_and_crash(
            "from lab import dispatch\n"
            "def send(event_id):\n"
            "    with open(sys.argv[2], 'a') as received:\n"
            "        received.write(event_id + '\\n')\n"
            "    os._exit(17)\n"
            "dispatch(sys.argv[1], send)",
            self.path, received,
        )
        self.assertEqual(received.read_text().split(), ["event-1"])
        # Resultado desconhecido e sem agendamento: nem idempotent=True reenvia.
        self.assertEqual(self.outbox_row("event-1"), (0, 1, "unknown", None))
        sent = []
        dispatch(self.path, sent.append, idempotent=True)
        self.assertEqual(sent, [])
        self.assertEqual(pending_review(self.path), ["event-1"])

    def test_delivery_can_repeat_if_confirmation_is_lost(self):
        record(self.path, "event-1")
        attempts = []

        def receive(event_id):
            attempts.append(event_id)
            if len(attempts) == 1:
                raise TimeoutError("resposta perdida após o recebimento")

        with self.assertRaises(TimeoutError):
            dispatch(self.path, receive, idempotent=True, clock=lambda: 0)
        self.assertEqual(self.outbox_row("event-1")[:3], (0, 1, "unknown"))
        dispatch(self.path, receive, idempotent=True, clock=lambda: 2)
        # O outbox não deduplica: o receptor recebe o mesmo ID duas vezes.
        self.assertEqual(attempts, ["event-1", "event-1"])
        self.assertEqual(self.outbox_row("event-1"), (1, 2, None, None))

    def test_invalid_ids_leave_both_tables_empty(self):
        for invalid in (None, "", "   ", 42):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                record(self.path, invalid)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT * FROM events").fetchall(), [])
            self.assertEqual(db.execute("SELECT * FROM outbox").fetchall(), [])

    def test_invalid_acknowledgements_are_not_replayed(self):
        record(self.path, "A")
        with self.assertRaises(ValueError):
            dispatch(self.path, lambda _: False)
        record(self.path, "B")
        with self.assertRaises(ValueError):
            dispatch(self.path, lambda _: "ok")
        record(self.path, "C")
        confirmed = []

        def accept(event):
            confirmed.append(event)
            return True

        dispatch(self.path, accept)
        dispatch(self.path, accept)
        self.assertEqual(confirmed, ["C"])
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute(
                "SELECT id, delivered, last_error FROM outbox ORDER BY id"
            ).fetchall(), [("A", 0, "invalid_ack"), ("B", 0, "invalid_ack"), ("C", 1, None)])

    def test_persistent_timeout_does_not_starve_later_events(self):
        record(self.path, "A")
        record(self.path, "B")
        attempts = []

        def receive(event):
            attempts.append(event)
            if event == "A":
                raise TimeoutError("A unavailable")

        for tick in (0, 10, 20):
            with self.assertRaisesRegex(TimeoutError, "A unavailable"):
                dispatch(self.path, receive, idempotent=True, clock=lambda: tick)
        self.assertEqual(attempts.count("A"), 3)
        self.assertEqual(attempts.count("B"), 1)
        pending = []
        dispatch(self.path, pending.append)
        self.assertEqual(pending, [])
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute(
                "SELECT id FROM outbox WHERE delivered = 0"
            ).fetchall(), [("A",)])

    def test_overlapping_dispatch_cannot_send_the_same_event(self):
        record(self.path, "A")
        sent = []

        def receive(event):
            sent.append(event)
            dispatch(self.path, sent.append)

        dispatch(self.path, receive)
        self.assertEqual(sent, ["A"])

    def test_other_process_skips_dispatch_but_can_record(self):
        record(self.path, "A")
        child = """
import sys
from lab import dispatch, record
record(sys.argv[1], "B")
dispatch(sys.argv[1], print)
"""

        def receive(event):
            self.assertEqual(event, "A")
            result = subprocess.run(
                [sys.executable, "-B", "-c", child, str(self.path)],
                cwd=Path(__file__).parent, capture_output=True, timeout=15, check=True,
            )
            self.assertEqual(result.stdout, b"")

        dispatch(self.path, receive)
        sent = []
        dispatch(self.path, sent.append)
        self.assertEqual(sent, ["B"])

    def test_legacy_null_id_is_not_sent_or_deleted(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                DROP TABLE outbox;
                CREATE TABLE outbox (id TEXT PRIMARY KEY, delivered INTEGER DEFAULT 0);
                INSERT INTO outbox (id) VALUES (NULL);
            """)
        initialize(self.path)
        record(self.path, "B")
        sent = []
        with self.assertRaises(ValueError):
            dispatch(self.path, sent.append)
        self.assertEqual(sent, ["B"])
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute(
                "SELECT id FROM outbox WHERE delivered = 0"
            ).fetchall(), [(None,)])

    def test_event_rolls_back_if_outbox_write_fails(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TRIGGER reject_outbox BEFORE INSERT ON outbox "
                       "BEGIN SELECT RAISE(ABORT, 'falha injetada'); END;")
        with self.assertRaises(sqlite3.IntegrityError):
            record(self.path, "event-1")
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT id FROM events").fetchall(), [])


if __name__ == "__main__":
    unittest.main()
