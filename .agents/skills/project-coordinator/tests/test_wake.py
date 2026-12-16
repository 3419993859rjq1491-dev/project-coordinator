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

    def test_recovery_status_does_not_create_files_or_leak_between_children(self):
        digest = "a" * 64
        self.assertIsNone(self.cli(self.root, "recovery-status"))
        self.assertEqual(wake.recovery_views(self.root, {}), ({}, None))
        self.assertFalse(self.folder.exists())
        first = wake.begin_recovery(*self.key, digest)
        other = uid()
        last = wake.begin_recovery(self.root, other, uid(), digest)
        before = inbox._path().read_bytes()
        self.assertEqual(self.cli(self.root, "recovery-status"), last)
        self.assertEqual(self.cli(self.root, "recovery-status", self.child), first)
        self.assertEqual(wake.recovery_views(self.root, {self.child: digest}), ({self.child: first}, last))
        self.assertEqual(wake.recovery_views(self.root, {self.child: "b" * 64}), ({}, last))
        self.assertIsNone(wake.recovery_status(uid(), self.child))
        self.assertEqual(inbox.list_items(self.root), [])
        self.assertIsNone(wake.probe(self.root))
        self.assertEqual(inbox._path().read_bytes(), before)
        for key in ((self.root, other, self.request), (uid(), self.child, self.request)):
            with self.assertRaises(inbox.Conflict):
                wake.confirm_recovery(*key)

    def test_recovery_history_read_only_before_first_notice(self):
        self.assertEqual(self.cli(self.root, "recovery-history"), [])
        self.assertFalse(self.folder.exists())
        for invalid in (self.root, "bad"):
            with self.assertRaises(SystemExit):
                self.cli(self.root, "recovery-history", invalid)
        self.submit()
        before = inbox._path().read_bytes()
        self.assertEqual(self.cli(self.root, "recovery-history", self.child), [])
        self.assertEqual(inbox._path().read_bytes(), before)

    def test_recovery_history_filters_before_limiting_same_second_attempts(self):
        other, foreign = uid(), uid()
        notices = [uid() for _ in range(24)]
        for i, notice in enumerate(notices):
            wake.begin_recovery(self.root, self.child, notice, f"{i:064x}")
        latest = wake.begin_recovery(self.root, other, uid(), "f" * 64)
        wake.begin_recovery(foreign, self.child, uid(), "f" * 64)
        before = inbox._path().read_bytes()
        rows = self.cli(self.root, "recovery-history")
        newest = notices[::-1]
        self.assertEqual([r["id"] for r in rows], [latest["id"], *newest[:19]])
        self.assertEqual([r["id"] for r in self.cli(self.root, "recovery-history", self.child)],
                         newest[:20])
        self.assertEqual(self.cli(self.root, "recovery-history", uid()), [])
        for row in rows:
            self.assertEqual(set(row), {"threadId", "id", "created", "state", "confirmed"})
        self.assertEqual(inbox._path().read_bytes(), before)

    def test_recovery_history_includes_expiry_and_idle_evidence_without_rechecking(self):
        keys = [(self.root, self.child, uid()) for _ in range(3)]
        wake.begin_recovery(*keys[0], "1" * 64, self.turn)
        with patch.object(wake.threads, "recovery_turn_evidence", return_value=None):
            confirmed = wake.confirm_recovery(*keys[0])
        wake.begin_recovery(*keys[1], "2" * 64)
        wake.finish_recovery(*keys[1], "cancelled")
        wake.begin_recovery(*keys[2], "2" * 64)
        wake.finish_recovery(*keys[2], "accepted")
        before = inbox._path().read_bytes()
        self.now += 600
        with patch.object(wake.threads, "_server", side_effect=AssertionError):
            rows = self.cli(self.root, "recovery-history")
        self.assertEqual([r["state"] for r in rows], ["expired", "cancelled", "confirmed"])
        self.assertEqual(rows[-1], {k: v for k, v in confirmed.items() if k != "digest"})
        self.assertEqual(inbox._path().read_bytes(), before)

    def test_recovery_views_share_one_expiry_cutoff(self):
        digest = "a" * 64
        saved = wake.begin_recovery(*self.key, digest)
        wake.time.time.side_effect = [self.now + 599, self.now + 600]
        active, latest, rows = wake.recovery_views(self.root, {self.child: digest}, include_history=True)
        self.assertEqual(active[self.child], saved)
        self.assertEqual(latest, saved)
        self.assertEqual(rows[0]["state"], "sending")
        self.assertEqual(wake.recovery_history(self.root)[0]["state"], "expired")

    def test_recovery_concurrent_reservation_one_winner_and_no_automatic_retry(self):
        digest = "1" * 64
        barrier = Barrier(5)
        def reserve(i):
            barrier.wait(timeout=5)
            try:
                return wake.begin_recovery(self.root, self.child, uid(), digest, self.turn if i % 2 else None)
            except inbox.Conflict:
                return None
        with ThreadPoolExecutor(5) as pool:
            [winner] = [r for r in pool.map(reserve, range(5)) if r]
        key = self.root, self.child, winner["id"]
        self.assertEqual(winner["state"], "sending")
        self.assertEqual(wake.finish_recovery(*key, "unknown")["state"], "unknown")
        with self.assertRaises(inbox.Conflict):
            wake.finish_recovery(*key, "cancelled")
        self.now += 599
        with self.assertRaises(inbox.Conflict):
            wake.begin_recovery(*self.key, digest)
        self.now += 1
        self.assertEqual(wake.recovery_status(self.root)["state"], "expired")
        with self.assertRaises(inbox.Conflict):
            wake.confirm_recovery(*key)
        with self.assertRaises(inbox.Conflict):
            wake.begin_recovery(*key, digest)
        retry = wake.begin_recovery(*self.key, digest)
        with self.assertRaises(inbox.Conflict):
            wake.finish_recovery(*key, "accepted")
        self.assertEqual(wake.recovery_status(self.root), retry)

    def test_recovery_confirm_is_idempotent_and_late_host_reply_does_not_downgrade(self):
        proof = dict(turnId=uid(), previousCompletedAt=123, startedAt=123)
        for i, condition in enumerate((proof, None, RuntimeError("secret"))):
            key = self.root, self.child, uid()
            wake.begin_recovery(*key, str(i) * 64, self.turn)
            if i:
                wake.finish_recovery(*key, "accepted")
            with patch.object(wake.threads, "recovery_turn_evidence", side_effect=[condition]) as read:
                result = self.cli(self.root, "confirm-recovery", *key[1:])
                self.assertEqual(result, wake.confirm_recovery(*key))
                read.assert_called_once_with(self.root, self.turn, *key[1:])
            self.assertEqual(result["state"], "confirmed")
            self.assertIs(result["newTurn"], condition is proof)
            if condition is proof:
                self.assertEqual(result["turnEvidence"], proof)
            else:
                self.assertNotIn("turnEvidence", result)
            self.assertEqual(result.get("turnIssue"), (None, "no_match", "read_error")[i])
            self.assertEqual(wake.finish_recovery(*key, "unknown"), result)
            self.assertNotIn(b"secret", inbox._path().read_bytes())
        self.now += 700
        self.assertEqual(wake.recovery_status(self.root), result)
        with self.assertRaises(inbox.Conflict):
            wake.begin_recovery(*self.key, "2" * 64)
        wake.begin_recovery(*self.key, "3" * 64)
        with patch.object(wake.threads, "_server", side_effect=AssertionError):
            immediate = wake.confirm_recovery(*self.key)
            self.assertNotIn("newTurn", immediate)
            self.assertNotIn("turnEvidence", immediate)
            self.assertEqual(self.cli(self.root, "recovery-history")[-1]["turnEvidence"], proof)

    def test_old_recovery_receipt_is_read_only_and_never_backfilled(self):
        with inbox._write(create=True) as db:
            db.execute("""CREATE TABLE recovery_notices (
                root TEXT NOT NULL, threadId TEXT NOT NULL, id TEXT NOT NULL, digest TEXT NOT NULL,
                created INTEGER NOT NULL, state TEXT NOT NULL, idleTurn TEXT, confirmed INTEGER,
                observed INTEGER, issue TEXT, PRIMARY KEY(root, id))""")
            db.execute("""INSERT INTO recovery_notices VALUES(?,?,?,?,?,'confirmed',?,?,1,NULL)""",
                       (*self.key, "a"*64, self.now, self.turn, self.now))
        before = inbox._path().read_bytes()
        with patch.object(wake.threads, "_server", side_effect=AssertionError):
            old = self.cli(self.root, "recovery-status")
            self.assertIs(old["newTurn"], True)
            self.assertNotIn("turnEvidence", old)
            self.assertEqual(wake.confirm_recovery(*self.key), old)
            self.assertNotIn("turnEvidence", self.cli(self.root, "recovery-history")[0])
        self.assertEqual(inbox._path().read_bytes(), before)
        fresh = self.root, uid(), uid()
        wake.begin_recovery(*fresh, "b"*64, self.turn)
        proof = dict(turnId=uid(), previousCompletedAt=100, startedAt=101)
        with patch.object(wake.threads, "recovery_turn_evidence", return_value=proof):
            self.assertEqual(wake.confirm_recovery(*fresh)["turnEvidence"], proof)
        self.assertEqual(wake.recovery_status(self.root, self.child), old)
        self.assertEqual(self.cli(self.root, "recovery-history", fresh[1])[0]["turnEvidence"], proof)
        self.assertNotIn("turnEvidence", self.cli(self.root, "recovery-history", self.child)[0])

    def test_recovery_confirm_race_writes_one_consistent_turn_proof(self):
        wake.begin_recovery(*self.key, "d"*64, self.turn)
        barrier = Barrier(4)
        proofs = [dict(turnId=uid(), previousCompletedAt=100+i, startedAt=101+i) for i in range(4)]
        def observe(*args):
            return proofs[barrier.wait(timeout=5)]
        with patch.object(wake.threads, "recovery_turn_evidence", side_effect=observe):
            with ThreadPoolExecutor(4) as pool:
                results = list(pool.map(lambda _: wake.confirm_recovery(*self.key), proofs))
        saved = wake.recovery_status(self.root)
        self.assertEqual(results, [saved]*4)
        self.assertIn(saved["turnEvidence"], proofs)
        self.assertEqual(wake.recovery_history(self.root)[0]["turnEvidence"], saved["turnEvidence"])

    def test_invalid_or_incomplete_turn_metadata_is_never_persisted_as_proof(self):
        proof = dict(turnId=uid(), previousCompletedAt=100, startedAt=101)
        for i, bad in enumerate((dict(proof, turnId="session:secret"), dict(proof, turnId=self.turn),
                                 dict(proof, startedAt=99), dict(proof, startedAt=2**65),
                                 dict(proof, previousCompletedAt=True), dict(turnId=uid()))):
            key = self.root, self.child, uid()
            wake.begin_recovery(*key, str(i)*64, self.turn)
            with patch.object(wake.threads, "recovery_turn_evidence", return_value=bad):
                saved = wake.confirm_recovery(*key)
            self.assertEqual(saved["state"], "confirmed")
            self.assertIs(saved["newTurn"], False)
            self.assertNotIn("turnEvidence", saved)
        self.assertNotIn(b"session:secret", inbox._path().read_bytes())

    def test_recovery_cancel_and_replacement_during_native_read(self):
        digest = "a" * 64
        wake.begin_recovery(*self.key, digest, self.turn)
        def replace(*args):
            self.assertEqual(wake.finish_recovery(*self.key, "cancelled")["state"], "cancelled")
            wake.begin_recovery(self.root, self.child, uid(), digest)
            return dict(turnId=uid(), previousCompletedAt=100, startedAt=101)
        with patch.object(wake.threads, "recovery_turn_evidence", side_effect=replace):
            with self.assertRaises(inbox.Conflict):
                wake.confirm_recovery(*self.key)
        self.assertEqual(wake.recovery_status(self.root)["state"], "sending")
        self.assertTrue(all("turnEvidence" not in item for item in wake.recovery_history(self.root)))

    def test_idle_probe_only_asserts_startup_for_matching_initial_message(self):
        for condition, issue in ((True, None), (False, "no_match"), (RuntimeError("offline"), "read_error")):
            previous, probe = uid(), uid()
            pending = wake.start_probe(self.root, probe, idle_turn=previous)
            self.assertNotIn("turnIssue", pending)
            with self.assertRaises(inbox.Conflict):
                wake.start_probe(self.root, uid(), idle_turn=previous)
            with patch.object(wake.threads, "probe_started_turn", side_effect=[condition]) as check:
                result = self.cli(self.root, "confirm", probe)
                self.assertEqual(result, self.cli(self.root, "confirm", probe))
                check.assert_called_once_with(self.root, previous, probe)
            self.assertEqual(result["state"], "confirmed")
            self.assertIs(result["newTurn"], condition is True)
            if issue:
                self.assertEqual(result["turnIssue"], issue)
            else:
                self.assertNotIn("turnIssue", result)
            self.assertEqual(self.cli(self.root, "status"), result)
            self.assertNotIn(b"offline", inbox._path().read_bytes())
            self.assertIsNone(wake.probe(self.child))

    def test_legacy_confirmation_has_no_inferred_reason_or_recheck(self):
        old = uid()
        with inbox._write(create=True) as db:
            db.execute("""CREATE TABLE idle_probes (
                root TEXT NOT NULL, id TEXT NOT NULL, prior TEXT NOT NULL,
                observed INTEGER, PRIMARY KEY(root, id))""")
        wake.start_probe(self.root, old, idle_turn=self.turn)
        with inbox._write() as db:
            db.execute("UPDATE wake_probes SET confirmed=?", (self.now,))
            db.execute("UPDATE idle_probes SET observed=0")
        before = inbox._path().read_bytes()
        with patch.object(wake.threads, "probe_started_turn", side_effect=AssertionError):
            legacy = self.cli(self.root, "status")
            self.assertEqual(self.cli(self.root, "confirm", old), legacy)
        self.assertEqual(before, inbox._path().read_bytes())
        self.assertFalse(legacy["newTurn"])
        self.assertNotIn("turnIssue", legacy)
        # A new confirmation migrates the shared table without rewriting this receipt.
        current = uid()
        wake.start_probe(self.child, current, idle_turn=uid())
        with patch.object(wake.threads, "probe_started_turn", side_effect=OSError("offline")):
            self.assertEqual(wake.confirm(self.child, current)["turnIssue"], "read_error")
        self.assertEqual(self.cli(self.root, "status"), legacy)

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
        immediate = self.cli(self.root, "confirm", second)
        self.assertEqual(immediate["state"], "confirmed")
        self.assertNotIn("turnIssue", immediate)
        self.assertEqual(inbox.list_items(self.root), [])

    def test_wait_is_passive_exclusive_and_gives_delivery_its_own_window(self):
        probe = uid()
        waiting = wake.wait_probe(self.root, probe)
        self.assertEqual(waiting, dict(id=probe, created=self.now, confirmed=None, state="waiting"))
        before = inbox._path().read_bytes()
        with patch.object(wake.threads, "_server", side_effect=AssertionError):
            self.assertEqual(self.cli(self.root, "status"), waiting)
            self.assertIsNone(wake.probe(self.child))
        self.assertEqual(before, inbox._path().read_bytes())
        for action in (lambda: wake.wait_probe(self.root, uid()),
                       lambda: wake.start_probe(self.root, probe),
                       lambda: wake.start_probe(self.root, uid(), idle_turn=self.turn),
                       lambda: wake.start_probe(self.root, uid(), idle_turn=self.turn, waiting=True),
                       lambda: wake.start_probe(self.child, probe, idle_turn=self.turn, waiting=True),
                       lambda: wake.cancel_probe(self.root, probe),
                       lambda: wake.delivery(self.root, probe, "accepted"),
                       lambda: wake.confirm(self.root, probe)):
            with self.assertRaises(inbox.Conflict):
                action()
        with self.assertRaises(ValueError):
            wake.start_probe(self.root, probe, waiting=True)
        self.now += 599
        self.assertEqual(wake.probe(self.root), waiting)
        pending = wake.start_probe(self.root, probe, idle_turn=self.turn, waiting=True)
        self.assertEqual(pending, dict(id=probe, created=self.now, confirmed=None, state="pending",
                                       idleTurn=self.turn, newTurn=False))
        with self.assertRaises(inbox.Conflict):
            wake.end_wait(self.root, probe, "cancelled")
        with self.assertRaises(inbox.Conflict):
            wake.wait_probe(self.root, uid())
        self.now += 599
        self.assertEqual(wake.probe(self.root), pending)
        self.now += 1
        self.assertEqual(wake.probe(self.root)["state"], "expired")
        with self.assertRaises(inbox.Conflict):
            wake.delivery(self.root, probe, "unknown")

    def test_wait_endings_and_expiry_never_reactivate_a_saved_id(self):
        for state in ("unavailable", "cancelled", "wait_expired"):
            probe = uid()
            wake.wait_probe(self.root, probe)
            with self.assertRaises(ValueError):
                wake.end_wait(self.root, probe, "pending")
            with self.assertRaises(inbox.Conflict):
                wake.end_wait(self.root, uid(), "cancelled")
            if state == "wait_expired":
                self.now += 600
            else:
                self.assertEqual(wake.end_wait(self.root, probe, state)["state"], state)
            self.assertEqual(self.cli(self.root, "status")["state"], state)
            with self.assertRaises(inbox.Conflict):
                wake.end_wait(self.root, probe, "cancelled")
            with self.assertRaises(inbox.Conflict):
                wake.confirm(self.root, probe)
            with self.assertRaises(inbox.Conflict):
                wake.start_probe(self.root, probe, idle_turn=self.turn, waiting=True)
            with self.assertRaises(inbox.Conflict):
                wake.wait_probe(self.root, probe)
            with self.assertRaises(inbox.Conflict):
                wake.start_probe(self.root, probe)

    def test_delivery_records_one_host_outcome_never_a_confirmation(self):
        for outcome in ("accepted", "unknown"):
            probe = uid()
            pending = wake.start_probe(self.root, probe, idle_turn=self.turn)
            with self.assertRaises(ValueError):
                wake.delivery(self.root, probe, "confirmed")
            with self.assertRaises(inbox.Conflict):
                wake.delivery(self.child, probe, outcome)
            saved = wake.delivery(self.root, probe, outcome)
            self.assertEqual(saved, dict(pending, delivery=outcome))
            self.assertEqual(wake.delivery(self.root, probe, outcome), saved)
            other = "unknown" if outcome == "accepted" else "accepted"
            with self.assertRaises(inbox.Conflict):
                wake.delivery(self.root, probe, other)
            with self.assertRaises(inbox.Conflict):
                wake.cancel_probe(self.root, probe)
            with patch.object(wake.threads, "probe_started_turn", return_value=True):
                confirmed = wake.confirm(self.root, probe)
            self.assertTrue(confirmed["newTurn"])
            self.assertEqual(confirmed["delivery"], outcome)
            self.assertEqual(wake.delivery(self.root, probe, other), confirmed)
            self.assertEqual(self.cli(self.root, "status"), confirmed)
        immediate = uid()
        wake.start_probe(self.root, immediate)
        for old in (probe, immediate):
            with self.assertRaises(inbox.Conflict):
                wake.delivery(self.root, old, "unknown")

    def test_wait_and_promotion_work_with_unmigrated_probe_tables(self):
        with inbox._write(create=True) as db:
            db.execute("""CREATE TABLE wake_probes (
                root TEXT NOT NULL, id TEXT NOT NULL, created INTEGER NOT NULL,
                confirmed INTEGER, PRIMARY KEY(root, id))""")
            db.execute("""CREATE TABLE idle_probes (
                root TEXT NOT NULL, id TEXT NOT NULL, prior TEXT NOT NULL,
                observed INTEGER, PRIMARY KEY(root, id))""")
        old = uid()
        wake.start_probe(self.root, old)
        wake.confirm(self.root, old)
        probe = uid()
        wake.wait_probe(self.root, probe)
        wake.start_probe(self.root, probe, idle_turn=self.turn, waiting=True)
        with patch.object(wake.threads, "probe_started_turn", return_value=False):
            confirmed = wake.confirm(self.root, probe)
        self.assertEqual(confirmed["turnIssue"], "no_match")
        self.assertEqual(wake.delivery(self.root, probe, "unknown"), confirmed)
        self.assertNotIn("delivery", confirmed)
        new = uid()
        wake.start_probe(self.root, new, idle_turn=self.turn)
        self.assertEqual(wake.delivery(self.root, new, "accepted")["delivery"], "accepted")

    def test_wait_promotion_and_cancellation_are_mutually_exclusive(self):
        probe = uid()
        wake.wait_probe(self.root, probe)
        barrier = Barrier(2)

        def finish_wait(promote):
            barrier.wait(timeout=5)
            try:
                if promote:
                    return wake.start_probe(self.root, probe, idle_turn=self.turn, waiting=True)
                return wake.end_wait(self.root, probe, "cancelled")
            except inbox.Conflict:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(finish_wait, [True, False]))
        self.assertEqual(results.count(None), 1)
        self.assertEqual(next(r for r in results if r), wake.probe(self.root))


if __name__ == "__main__":
    unittest.main()
