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
import patrol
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

    def test_current_matches_patrol_without_exposing_dispatch_details(self):
        team = dict(self.task, round=1, result="私有内容")
        rows = [self.worker, self.judge]
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)):
            for tasks, requests, threads, expected in (
                ([team], [self.request], rows, ["resume", "wait"]),
                ([dict(team, state="changes", round=2)], [], rows, ["review"]),
                ([dict(team, state="review")], [],
                 [dict(self.worker, status="paused"), self.judge], ["hold"]),
                ([dict(team, state="review")], [], rows, ["resume"]),
            ):
                with self.subTest(expected=expected):
                    args = (self.root, threads, requests, tasks, {})
                    items = recovery.current(*args)
                    self.assertEqual([i["action"] for i in items], expected)
                    self.assertEqual(items[0]["round"], tasks[0]["round"])
                    self.assertEqual(items[0]["state"], tasks[0]["state"])
                    self.assertNotIn("私有内容", str(items))
                    self.assertEqual(items, [{k: v for k, v in i.items() if k != "token"}
                                             for i in patrol.plan(*args, {})["items"]
                                             if i["source"] != "thread"])
            self.assertEqual(list(Path(folder).iterdir()), [])

    def test_current_has_no_new_claims_running_members_or_unassigned_threads(self):
        rows = [dict(self.worker, status="running"), dict(self.judge, status="blocked")]
        requests = [self.request, dict(self.request, state="queued", id=str(uuid4())),
                    dict(self.request, state="blocked", id=str(uuid4()))]
        tasks = [dict(self.task, state="changes", round=2),
                 dict(self.task, state="queued", key="fresh", owner=None, round=0)]
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)):
            self.assertEqual(recovery.current(self.root, rows, requests, tasks, {}), [])

    def test_current_and_cli_respect_dispatch_across_turns_and_release(self):
        out = StringIO()
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)), \
                patch.dict(os.environ, CODEX_THREAD_ID=self.root), \
                patch.object(recovery, "read_threads", return_value=[self.worker]), \
                patch.object(patrol, "read_threads", return_value=[self.worker]):
            key = self.root, self.owner, self.key
            inbox.submit(self.root, self.owner, self.turn, "私有内容", self.key)
            inbox.claim(*key, actor=self.owner)
            args = (self.root, [self.worker], inbox.list_items(self.root, include_claimant=True), [], {})
            [entry] = patrol.inspect(self.root)["items"]
            handle = patrol.inspect(self.root, reserve=entry["token"])["reserved"]["reservation"]
            before = {p: p.read_bytes() for p in Path(folder).iterdir()}
            for turn in (self.turn, str(uuid4())):
                self.worker["lastTurnId"] = turn
                [item] = recovery.current(*args)
                self.assertEqual((item["action"], item["state"], item["turnId"]), ("review", "received", turn))
                self.assertEqual(set(item), {"source", "threadId", "turnId", "key", "action", "state", "reason"})
                self.assertNotIn(handle, str(item))
                self.assertNotIn("私有内容", str(item))
            with redirect_stdout(out):
                recovery.main([])
            self.assertEqual(json.loads(out.getvalue()), [item])
            self.assertEqual(before, {p: p.read_bytes() for p in Path(folder).iterdir()})
            patrol.inspect(self.root, release=handle)
            self.assertEqual(recovery.current(*args)[0]["action"], "resume")

    def test_queued_reservation_for_same_member_blocks_resume_until_transition(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)), \
                patch.object(patrol, "read_threads", return_value=[self.worker]):
            inbox.submit(self.root, self.owner, self.turn, "私有内容", self.key)
            [entry] = patrol.inspect(self.root)["items"]
            patrol.inspect(self.root, reserve=entry["token"])
            rows = [self.worker, self.judge]

            def current(task):
                requests = inbox.list_items(self.root, include_claimant=True)
                return recovery.current(self.root, rows, requests, [task], {})

            with self.assertRaises(KeyError):
                current(self.task)  # Never guess a missing round for a live task.
            job = dict(self.task, round=0)
            [waiting] = current(job)
            self.assertEqual((waiting["source"], waiting["action"]), ("team", "wait"))
            inbox.cancel(self.root, self.owner, self.key)
            self.assertEqual(current(job)[0]["action"], "resume")

    def test_cli_excludes_a_receipt_closed_during_native_read(self):
        out = StringIO()
        key = self.root, self.owner, self.key

        def scan(root):
            inbox.finish(*key, "done", "补回执", actor=self.owner)
            return [self.worker]

        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)), \
                patch.dict(os.environ, CODEX_THREAD_ID=self.root), \
                patch.object(recovery, "read_threads", side_effect=scan), redirect_stdout(out):
            inbox.submit(self.root, self.owner, self.turn, "私有内容", self.key)
            inbox.claim(*key, actor=self.owner)
            recovery.main([])
            self.assertEqual(json.loads(out.getvalue()), [])

    def test_cli_does_not_treat_an_unreadable_ledger_as_an_empty_ledger(self):
        err, out = StringIO(), StringIO()
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)), \
                patch.dict(os.environ, CODEX_THREAD_ID=self.root), \
                patch.object(recovery, "read_threads", return_value=[self.worker]), \
                redirect_stdout(out), redirect_stderr(err):
            inbox.submit(self.root, self.owner, self.turn, "私有内容", self.key)
            inbox.claim(self.root, self.owner, self.key, actor=self.owner)
            (Path(folder) / "patrol.sqlite3").write_bytes(b"not a database")
            with self.assertRaises(SystemExit) as error:
                recovery.main([])
            self.assertNotEqual(error.exception.code, 0)
            self.assertIn("无法确认恢复状态", err.getvalue())
            self.assertEqual(out.getvalue(), "")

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
