"""Recovery reads only scoped snapshots, never resumes or reassigns agents."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import inbox
import records
import recovery


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.root, self.owner, self.reviewer, self.other, self.turn, self.key = (
            str(uuid4()) for _ in range(6))
        self.worker = dict(id=self.owner, parent=self.root, status="done", canReply=True,
                           lastTurnId=self.turn, updated=1)
        self.judge = dict(self.worker, id=self.reviewer, lastTurnId=str(uuid4()))
        self.request = dict(id=self.key, state="received", threadId=self.owner,
                            turnId=str(uuid4()), claimant=self.owner, text="私有内容")
        self.task = dict(key="export", state="working", owner=self.owner,
                         members=[self.owner], reviewer=self.reviewer)

    def plan(self, threads=None, requests=None, tasks=(), git=None):
        return recovery.plan(self.root, [self.worker, self.judge] if threads is None else threads,
                             [self.request] if requests is None else requests, tasks, git or {})

    def test_latest_confirmed_turn_preserves_original_claim(self):
        before = deepcopy(self.request)
        for status in ("done", "blocked"):
            with self.subTest(status=status):
                [item] = self.plan(threads=[dict(self.worker, status=status)])
                self.assertEqual(item["action"], "resume")
                self.assertEqual(item["threadId"], self.owner)
                self.assertEqual(item["turnId"], self.turn)
                self.assertEqual(item["source"], "inbox")
                self.assertEqual(item["key"], self.key)
                self.assertNotIn("私有内容", str(item))
        self.assertEqual(self.request, before)

    def test_no_interruptions_or_age_based_restarts(self):
        for timestamp in (1, 10**12):
            active = dict(self.worker, status="running", updated=timestamp)
            self.assertEqual(self.plan(threads=[active], tasks=[self.task]), [])
        for change in [dict(status="paused"), dict(status="unknown"), dict(canReply=False),
                       dict(lastTurnId=None), dict(lastTurnId=""), dict(savedOnly=True)]:
            with self.subTest(change=change):
                [item] = self.plan(threads=[dict(self.worker, **change)])
                self.assertEqual(item["action"], "hold")
        stale = self.plan(threads=[self.worker, dict(self.worker, status="running")])
        self.assertEqual(stale[0]["action"], "hold")

    def test_pause_overrides_blocked_or_coordinator_owned_receipt(self):
        for change in (dict(state="blocked"), dict(claimant=self.root)):
            [item] = self.plan(threads=[dict(self.worker, status="paused")],
                               requests=[dict(self.request, **change)])
            self.assertEqual(item["action"], "hold")
            self.assertIn("已暂停", item["reason"])

    def test_ignore_closed_or_queued_items_and_check_claimant(self):
        self.assertEqual(self.plan(requests=[dict(self.request, state=s)
                                            for s in ("queued", "done", "cancelled")],
                                   tasks=[dict(self.task, state=s)
                                          for s in ("queued", "accepted")]), [])
        for item in [dict(self.request, state="blocked"), dict(self.request, claimant=self.root),
                     dict(self.request, claimant=self.other), dict(self.request, claimant=None)]:
            with self.subTest(item=item):
                self.assertEqual(self.plan(requests=[item])[0]["action"], "review")
        [item] = self.plan(tasks=[dict(self.task, state="accepted")])
        self.assertIn("只补回执", item["reason"])

    def test_missing_or_foreign_threads_are_not_resumable(self):
        self.assertEqual(self.plan(requests=[dict(self.request, root=self.other)],
                                   tasks=[dict(self.task, root=self.other)]), [])
        for rows in ([], [dict(self.worker, parent=self.other)],
                     [dict(self.worker, parent=self.reviewer), dict(self.judge, parent=self.owner)]):
            [item] = self.plan(threads=rows)
            self.assertEqual(item["action"], "hold")
            self.assertIsNone(item["turnId"])
        nested = self.plan(threads=[dict(self.worker, parent=self.reviewer), self.judge])
        self.assertEqual(nested[0]["action"], "resume")

    def test_assignment_and_independent_review(self):
        for state, target in [("working", self.worker), ("changes", self.worker), ("review", self.judge)]:
            [item] = self.plan(requests=[], tasks=[dict(self.task, state=state)])
            self.assertEqual((item["source"], item["key"], item["action"]), ("team", "export", "resume"))
            self.assertEqual((item["threadId"], item["turnId"]), (target["id"], target["lastTurnId"]))
        for change in [dict(owner=None), dict(reviewer=self.owner), dict(members=[self.other])]:
            with self.subTest(change=change):
                [item] = self.plan(requests=[], tasks=[dict(self.task, **change)])
                self.assertEqual(item["action"], "review")

    def test_abnormal_worktree_blocks_executor_and_reviewer(self):
        for state in ("ready", "dirty", "missing", "mismatch", "unknown", None):
            git = {self.owner: dict(status=state)}
            items = self.plan(tasks=[dict(self.task, state="review")], git=git)
            expected = "resume" if state in ("ready", "dirty") else "hold"
            self.assertEqual([i["action"] for i in items], [expected, expected])

    def test_concurrent_readers_do_not_claim_reassign_or_write(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)):
            key = self.root, self.owner, self.key
            inbox.submit(self.root, self.owner, self.turn, "测试", self.key)
            inbox.claim(*key, actor=self.owner)
            path = Path(folder) / "inbox.sqlite3"
            before = path.read_bytes()

            def read(_):
                return self.plan(requests=inbox.list_items(self.root, include_claimant=True))

            with ThreadPoolExecutor(4) as pool:
                suggestions = list(pool.map(read, range(8)))
            self.assertTrue(all(items == suggestions[0] for items in suggestions))
            self.assertEqual(suggestions[0][0]["action"], "resume")
            self.assertEqual(path.read_bytes(), before)
            with self.assertRaises(inbox.Conflict):
                inbox.claim(*key, actor=self.root)
            inbox.finish(*key, "done", "补回执", actor=self.owner)
            self.assertEqual(read(None), [])

    def test_cli_uses_scoped_read_only_sources_and_reports_failure(self):
        out, err = StringIO(), StringIO()
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)), \
                patch.dict(os.environ, CODEX_THREAD_ID=self.root), \
                patch.object(recovery, "read_threads", return_value=[self.worker]) as native, \
                redirect_stdout(out), redirect_stderr(err):
            recovery.main([])
            self.assertEqual(json.loads(out.getvalue()), [])
            native.assert_called_once_with(self.root)
            self.assertEqual(list(Path(folder).iterdir()), [])
            native.side_effect = RuntimeError("连接中断")
            with self.assertRaises(SystemExit):
                recovery.main([])
            self.assertIn("连接中断", err.getvalue())


if __name__ == "__main__":
    unittest.main()
