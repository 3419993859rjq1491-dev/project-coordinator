"""Notification attempts and probes use a disposable inbox and no real host."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
from threading import Barrier
import unittest
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import inbox
import records
import wake


def uid():
    return str(uuid4())


class WakeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name) / "本地 测试"
        location = patch.object(records, "DIRECTORY", self.folder)
        location.start()
        self.addCleanup(location.stop)
        clock = patch.object(wake, "time")
        self.now = 1700000000
        clock.start().time.side_effect = lambda: self.now
        self.addCleanup(clock.stop)
        self.root, self.child, self.request, self.turn = [uid() for _ in range(4)]
        self.key = self.root, self.child, self.request

    def submit(self):
        return inbox.submit(self.root, self.child, self.turn, "仅限临时库", self.request)

    def status(self):
        return wake.views(self.root, self.child)[self.request]["state"]

    def test_read_does_not_create_or_migrate(self):
        with patch.object(wake.threads, "idle_status", return_value={"state": "busy"}) as read:
            self.assertEqual(self.cli(self.root, "idle"), {"state": "busy"})
            read.assert_called_once_with(self.root)
        self.assertIsNone(wake.probe(self.root))
        self.assertEqual(wake.views(self.root, self.child), {})
        self.assertFalse(self.folder.exists())
        original = self.submit()
        before = inbox._path().read_bytes()
        self.assertIsNone(wake.probe(self.root))
        self.assertEqual(wake.views(self.root, self.child), {})
        self.assertEqual(before, inbox._path().read_bytes())
        self.assertEqual(inbox.list_items(self.root), [original])

    def test_begin_validates_scope_and_pending_status(self):
        self.submit()
        for index in range(4):
            args = [*self.key, uid()]
            args[index] = "invalid"
            with self.subTest(index=index), self.assertRaises(ValueError):
                wake.begin(*args)
        with self.assertRaises(ValueError):
            wake.views(self.root, self.root)
        for key in [(uid(), self.child, self.request), (self.root, uid(), self.request),
                    (self.root, self.child, uid())]:
            with self.assertRaises(inbox.Conflict):
                wake.begin(*key, uid())
        with self.assertRaises(inbox.Conflict):
            wake.finish(*self.key, uid(), "sent")
        inbox.cancel(*self.key)
        with self.assertRaises(inbox.Conflict):
            wake.begin(*self.key, uid())

    def test_is_sending_only_reads_latest_queued_unexpired_attempt(self):
        first, second = uid(), uid()
        self.assertFalse(wake.is_sending(*self.key, first))
        self.assertFalse(self.folder.exists())
        self.submit()
        before = inbox._path().read_bytes()
        self.assertFalse(wake.is_sending(*self.key, first))
        self.assertEqual(before, inbox._path().read_bytes())
        wake.begin(*self.key, first)
        self.assertTrue(wake.is_sending(*self.key, first))
        for i in range(4):
            wrong = [*self.key, first]
            wrong[i] = uid()
            self.assertFalse(wake.is_sending(*wrong))
        self.assertFalse(wake.is_sending(self.root, self.root, self.request, first))
        self.assertFalse(wake.is_sending(*self.key, "bad"))
        wake.finish(*self.key, first, "failed")
        self.assertFalse(wake.is_sending(*self.key, first))
        wake.begin(*self.key, second)
        self.assertFalse(wake.is_sending(*self.key, first))
        self.now += 44
        self.assertTrue(wake.is_sending(*self.key, second))
        self.now += 1
        self.assertFalse(wake.is_sending(*self.key, second))
        third = uid()
        wake.begin(*self.key, third)
        self.assertTrue(wake.is_sending(*self.key, third))
        self.now -= 1  # Even a clock correction cannot resurrect the old attempt.
        self.assertFalse(wake.is_sending(*self.key, second))
        self.now += 1
        inbox.cancel(*self.key)
        self.assertFalse(wake.is_sending(*self.key, third))

    def test_concurrent_panels_send_at_most_once(self):
        self.submit()
        barrier = Barrier(2)

        def send(attempt):
            barrier.wait(timeout=5)
            try:
                wake.begin(*self.key, attempt)
                return attempt
            except inbox.Conflict:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            attempts = list(pool.map(send, [uid(), uid()]))
        self.assertEqual(attempts.count(None), 1)
        winner = next(a for a in attempts if a)
        item = inbox.claim(*self.key, actor=self.child)
        self.assertFalse(wake.is_sending(*self.key, winner))
        wake.finish(*self.key, winner, "sent")
        self.assertEqual(wake.views(self.root, self.child), {})
        self.assertEqual(inbox.list_items(self.root), [item])
        with self.assertRaises(inbox.Conflict):
            wake.begin(*self.key, uid())
        inbox.finish(*self.key, "done", "已处理", actor=self.child)
        self.assertEqual(wake.views(self.root, self.child), {})

    def test_timeouts_late_ack_and_replay(self):
        original = self.submit()
        first, second = uid(), uid()
        self.assertEqual(wake.begin(*self.key, first), {"state": "sending", "updated": self.now})
        self.now += 44
        with self.assertRaises(inbox.Conflict):
            wake.begin(*self.key, second)
        self.now += 1
        before = inbox._path().read_bytes()
        self.assertEqual(self.status(), "stale")
        self.assertEqual(before, inbox._path().read_bytes())
        wake.begin(*self.key, second)
        with self.assertRaises(inbox.Conflict):
            wake.finish(*self.key, first, "sent")
        self.assertEqual(self.status(), "sending")
        with self.assertRaises(ValueError):
            wake.finish(*self.key, second, "done")
        self.assertEqual(wake.finish(*self.key, second, "sent"), {"state": "sent", "updated": self.now})
        self.now += 89
        self.assertEqual(self.status(), "sent")
        with self.assertRaises(inbox.Conflict):
            wake.begin(*self.key, uid())
        self.now += 1
        self.assertEqual(self.status(), "stale")
        for replay in (first, second):
            with self.assertRaises(inbox.Conflict):
                wake.begin(*self.key, replay)
        wake.begin(*self.key, uid())
        self.assertEqual(self.status(), "sending")
        self.assertEqual(inbox.list_items(self.root), [original])

    def test_failure_can_retry_immediately_without_duplicate_inbox_entry(self):
        original = self.submit()
        a, b = uid(), uid()
        wake.begin(*self.key, a)
        wake.finish(*self.key, a, "failed")
        self.assertEqual(self.status(), "failed")
        with self.assertRaises(inbox.Conflict):
            wake.finish(*self.key, a, "sent")
        with self.assertRaises(inbox.Conflict):
            wake.begin(*self.key, a)
        wake.begin(*self.key, b)
        self.assertEqual(self.status(), "sending")
        self.assertEqual(inbox.list_items(self.root), [original])
        self.assertEqual(wake.views(uid(), self.child), {})
        self.assertEqual(wake.views(self.root, uid()), {})

    def test_probe_is_scoped_one_time_and_distinct_from_requests(self):
        original = self.submit()
        earlier, current, other = uid(), uid(), uid()
        wake.start_probe(self.root, earlier)
        with self.assertRaises(inbox.Conflict):
            wake.start_probe(self.root, current)
        wake.confirm(self.root, earlier)
        row = wake.start_probe(self.root, current)
        self.assertEqual(row, wake.probe(self.root))
        self.assertEqual(row["state"], "pending")
        self.assertIsNone(wake.probe(other))
        with self.assertRaises(inbox.Conflict):
            wake.confirm(other, current)
        with self.assertRaises(inbox.Conflict):
            wake.confirm(self.root, earlier)
        with self.assertRaises(inbox.Conflict):
            wake.start_probe(self.root, earlier)
        self.now += 599
        confirmed = wake.confirm(self.root, current)
        self.assertEqual(confirmed["state"], "confirmed")
        self.assertEqual(confirmed["confirmed"], self.now)
        self.now += 42
        self.assertEqual(wake.confirm(self.root, current), confirmed)
        self.assertEqual(inbox.list_items(self.root), [original])
        self.assertEqual(wake.views(self.root, self.child), {})

    def test_concurrent_immediate_and_idle_probes_share_one_pending_slot(self):
        barrier = Barrier(2)

        def start(idle):
            barrier.wait(timeout=5)
            try:
                return wake.start_probe(self.root, uid(), idle_turn=idle)
            except inbox.Conflict:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(start, [None, self.turn]))
        self.assertEqual(results.count(None), 1)
        pending = next(row for row in results if row)
        for idle in (None, self.turn):
            with self.assertRaises(inbox.Conflict):
                wake.start_probe(self.root, uid(), idle_turn=idle)
        self.assertEqual(wake.probe(self.root), pending)
        self.assertEqual(wake.start_probe(self.child, uid())["state"], "pending")

    def test_cancel_only_current_pending_idle_probe_and_keep_id_reserved(self):
        immediate, probe = uid(), uid()
        wake.start_probe(self.root, immediate)
        with self.assertRaises(inbox.Conflict):
            wake.cancel_probe(self.root, immediate)
        wake.confirm(self.root, immediate)
        started = wake.start_probe(self.root, probe, idle_turn=self.turn)
        for args in [(self.child, probe), (self.root, uid()), (self.root, immediate)]:
            with self.assertRaises(inbox.Conflict):
                wake.cancel_probe(*args)
        self.assertEqual(wake.probe(self.root), started)
        cancelled = wake.cancel_probe(self.root, probe)
        self.assertEqual(cancelled, dict(started, state="cancelled"))
        with self.assertRaises(inbox.Conflict):
            wake.cancel_probe(self.root, probe)
        with self.assertRaises(inbox.Conflict):
            wake.confirm(self.root, probe)
        with self.assertRaises(inbox.Conflict):
            wake.start_probe(self.root, probe, idle_turn=self.turn)
        self.now += 600
        self.assertEqual(wake.probe(self.root), cancelled)
        later = uid()
        wake.start_probe(self.root, later, idle_turn=self.turn)
        self.now += 600
        with self.assertRaises(inbox.Conflict):
            wake.cancel_probe(self.root, later)
        self.assertEqual(wake.probe(self.root)["state"], "expired")

    def test_late_confirmation_cannot_override_cancellation_or_next_probe(self):
        for replace in (False, True):
            probe = uid()
            wake.start_probe(self.root, probe, idle_turn=self.turn)

            def race(*_):
                wake.cancel_probe(self.root, probe)
                if replace:
                    wake.start_probe(self.root, uid())
                return True

            with patch.object(wake.threads, "probe_started_turn", side_effect=race):
                with self.assertRaises(inbox.Conflict):
                    wake.confirm(self.root, probe)
            current = wake.probe(self.root)
            self.assertEqual(current["state"], "pending" if replace else "cancelled")
            self.assertIsNone(current["confirmed"])

    def test_legacy_idle_probe_remains_readable_and_cancellable(self):
        probe = uid()
        with inbox._write(create=True) as db:
            db.execute("""CREATE TABLE idle_probes (
                root TEXT NOT NULL, id TEXT NOT NULL, prior TEXT NOT NULL,
                observed INTEGER, PRIMARY KEY(root, id))""")
        started = wake.start_probe(self.root, probe, idle_turn=self.turn)
        before = inbox._path().read_bytes()
        self.assertEqual(wake.probe(self.root), started)
        self.assertEqual(before, inbox._path().read_bytes())
        self.assertEqual(wake.cancel_probe(self.root, probe)["state"], "cancelled")
        later = uid()
        wake.start_probe(self.root, later, idle_turn=self.turn)
        with patch.object(wake.threads, "probe_started_turn", return_value=True):
            confirmed = wake.confirm(self.root, later)
        with self.assertRaises(inbox.Conflict):
            wake.cancel_probe(self.root, later)
        self.assertEqual(wake.probe(self.root), confirmed)
        self.assertTrue(confirmed["newTurn"])

    def cli(self, actor, *args):
        out = StringIO()
        with patch.dict(os.environ, CODEX_THREAD_ID=actor), redirect_stderr(StringIO()), redirect_stdout(out):
            wake.main(args)
        return json.loads(out.getvalue())

    def test_idle_probe_only_asserts_startup_for_matching_initial_message(self):
        for condition in (True, False, RuntimeError("offline")):
            previous, probe = uid(), uid()
            wake.start_probe(self.root, probe, idle_turn=previous)
            with self.assertRaises(inbox.Conflict):
                wake.start_probe(self.root, uid(), idle_turn=previous)
            with patch.object(wake.threads, "probe_started_turn", side_effect=[condition]) as check:
                result = self.cli(self.root, "confirm", probe)
                self.assertEqual(result, self.cli(self.root, "confirm", probe))
                check.assert_called_once_with(self.root, previous, probe)
            self.assertEqual(result["state"], "confirmed")
            self.assertIs(result["newTurn"], condition is True)
            self.assertEqual(self.cli(self.root, "status"), result)
            self.assertIsNone(wake.probe(self.child))

    def test_probe_expiry_and_cli_identity(self):
        first, second = uid(), uid()
        wake.start_probe(self.root, first)
        self.now += 600
        self.assertEqual(self.cli(self.root, "status")["state"], "expired")
        with self.assertRaises(SystemExit):
            self.cli(self.root, "confirm", first)
        wake.start_probe(self.root, second)
        with self.assertRaises(SystemExit):
            self.cli(self.child, "confirm", second)
        with self.assertRaises(SystemExit):
            self.cli(self.child, "--root", self.root, "confirm", second)
        self.assertEqual(self.cli(self.root, "confirm", second)["state"], "confirmed")
        self.assertEqual(inbox.list_items(self.root), [])


if __name__ == "__main__":
    unittest.main()
