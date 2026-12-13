"""Single-pass checks use synthetic threads and private, disposable databases."""

from contextlib import redirect_stdout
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
import wake


class PatrolTests(unittest.TestCase):
    def setUp(self):
        self.root, self.a, self.b, self.judge, self.key, self.turn = (str(uuid4()) for _ in range(6))
        self.threads = [dict(id=tid, parent=self.root, status="done", lastTurnId=self.turn,
                             canReply=True, messages=["private"])
                        for tid in (self.a, self.b, self.judge)]
        self.req = dict(id=self.key, state="queued", threadId=self.a, turnId=self.turn, text="private")
        self.task = dict(key="new", state="queued", reviewer=self.judge, members=[self.a],
                         owner=None, title="private", result="private", feedback="private", round=0)

    def plan(self, tasks=(), requests=(), git=None, notices=None, **options):
        result = patrol.plan(self.root, self.threads, requests, tasks, git or {}, notices or {}, **options)
        self.assertNotIn("private", json.dumps(result))
        dispatched = [i["threadId"] for i in result["items"] if i["action"] in ("resume", "claim")]
        self.assertEqual(len(dispatched), len(set(dispatched)))
        return result

    def test_new_claims_respect_roles_dependencies_and_busy_workers(self):
        many = dict(self.task, key="many", members=[self.a, self.b])
        dependent = dict(self.task, key="next", after="new")
        items = self.plan([many, self.task, dependent])["items"]
        self.assertEqual({i["key"]: i["threadId"] for i in items if i["action"] == "claim"},
                         {"many": self.b, "new": self.a})
        self.assertEqual(next(i for i in items if i["key"] == "next")["action"], "wait")
        self.threads[0]["status"] = "running"
        items = self.plan([many, self.task])["items"]
        self.assertEqual([i["threadId"] for i in items if i["action"] == "claim"], [self.b])
        self.threads[0]["status"] = "done"
        [item] = self.plan([dict(self.task, state="accepted"), dependent])["items"]
        self.assertEqual((item["key"], item["action"], item["threadId"]), ("next", "claim", self.a))
        self.assertEqual(self.plan([dependent])["items"][0]["action"], "review")
        self.assertEqual(self.plan([dict(self.task, reviewer=self.a)])["items"][0]["action"], "review")

    def test_existing_work_precedes_new_claims_and_uses_original_roles(self):
        for state, expected in (("working", self.a), ("changes", self.a), ("review", self.judge)):
            task = dict(self.task, state=state, round=1, owner=self.a)
            [item] = self.plan([task])["items"]
            self.assertEqual((item["action"], item["threadId"]), ("resume", expected))
        for state in ("received", "blocked"):
            req = dict(self.req, state=state, claimant=self.a)
            old, new = self.plan([self.task], [req])["items"]
            self.assertEqual(old["action"], "resume" if state == "received" else "review")
            self.assertEqual(new["action"], "wait")
        earlier = dict(self.task, key="old", state="working", owner=self.a)
        items = self.plan([self.task, earlier], [self.req])["items"]
        self.assertEqual([(i["key"], i["action"]) for i in items],
                         [("old", "resume"), (self.key, "wait"), ("new", "wait")])

    def test_matching_counts_only_available_candidates(self):
        c = str(uuid4())
        self.threads.append(dict(self.threads[0], id=c))
        jobs = [dict(self.task, key="ab", members=[self.a, self.b]),
                dict(self.task, key="ac", members=[self.a, c])]
        for options in ({"pause": [c]}, {"git": {c: {"status": "missing"}}}):
            with self.subTest(options=options):
                items = self.plan(jobs, **options)["items"]
                self.assertEqual({i["key"]: i["threadId"] for i in items if i["action"] == "claim"},
                                 {"ab": self.b, "ac": self.a})

    def test_matching_can_move_fresh_claims_but_never_existing_work(self):
        c = str(uuid4())
        self.threads.append(dict(self.threads[0], id=c))
        jobs = [dict(self.task, key="ab", members=[self.a, self.b]),
                dict(self.task, key="ac", members=[self.a, c]),
                dict(self.task, key="ac2", members=[self.a, c])]
        items = self.plan(jobs)["items"]
        claims = {i["key"]: i["threadId"] for i in items if i["action"] == "claim"}
        self.assertEqual(claims["ab"], self.b)
        self.assertEqual({claims["ac"], claims["ac2"]}, {self.a, c})
        active = dict(self.task, key="old", owner=self.a, state="working")
        items = self.plan([active, *jobs])["items"]
        self.assertEqual(items[0]["action"], "resume")
        self.assertEqual(items[0]["threadId"], self.a)
        self.assertEqual({i["threadId"] for i in items if i["action"] == "claim"}, {self.b, c})

    def test_two_failed_reviews_require_coordinator(self):
        task = dict(self.task, state="changes", owner=self.a)
        for count in (2, 3):
            [item] = self.plan([dict(task, round=count)])["items"]
            self.assertEqual(item["action"], "review")
        [item] = self.plan([dict(task, round=2)], pause=[self.a])["items"]
        self.assertEqual(item["action"], "hold")

    def test_queued_notification_status_and_changed_turn(self):
        for notice, action in ((None, "claim"), ("sending", "wait"), ("sent", "wait"),
                               ("failed", "claim"), ("stale", "claim")):
            notices = {} if notice is None else {self.a: {self.key: {"state": notice}}}
            [item] = self.plan(requests=[self.req], notices=notices)["items"]
            self.assertEqual((item["action"], item["notice"]), (action, notice))
        [item] = self.plan(requests=[dict(self.req, turnId="previous")])["items"]
        self.assertEqual(item["action"], "review")

    def test_unknown_paused_failed_and_bad_snapshots_never_get_new_work(self):
        for status in ("paused", "running", "blocked", "unknown"):
            self.threads[0]["status"] = status
            result = self.plan([self.task], [self.req])
            self.assertFalse(result["complete"])
            self.assertFalse(any(i["action"] in ("claim", "resume") for i in result["items"]))
        self.threads[0]["status"] = "done"
        for options in (dict(pause=[self.a]), dict(paused=True), dict(git={self.a: {"status": "missing"}})):
            result = self.plan([self.task], [self.req], **options)
            self.assertTrue(all(i["action"] == "hold" for i in result["items"]))
        self.assertFalse(self.plan(paused=True)["complete"])
        self.assertEqual(self.plan(git={self.a: {"status": "unknown"}})["items"][0]["action"], "hold")

    def test_done_and_foreign_items_are_ignored(self):
        other = str(uuid4())
        done = self.plan([dict(self.task, state="accepted"), dict(self.task, root=other)],
                         [dict(self.req, state="cancelled"), dict(self.req, root=other)])
        self.assertEqual(done, {"complete": True, "items": []})
        self.threads[0]["parent"] = other
        self.assertEqual(self.plan(requests=[self.req])["items"][0]["action"], "hold")

    def test_cli_reads_real_notification_record_without_writing_or_sending(self):
        out = StringIO()
        with tempfile.TemporaryDirectory() as folder, patch.object(records, "DIRECTORY", Path(folder)), \
                patch.dict(os.environ, CODEX_THREAD_ID=self.root), \
                patch.object(patrol, "read_threads", return_value=self.threads), \
                patch("subprocess.Popen", side_effect=AssertionError("unexpected process")), redirect_stdout(out):
            inbox.submit(self.root, self.a, self.turn, "private", self.key)
            attempt = str(uuid4())
            wake.begin(self.root, self.a, self.key, attempt)
            wake.finish(self.root, self.a, self.key, attempt, "failed")
            before = {p.name: p.read_bytes() for p in Path(folder).iterdir()}
            patrol.main([])
            self.assertEqual(before, {p.name: p.read_bytes() for p in Path(folder).iterdir()})
            self.assertNotIn("private", out.getvalue())
            [item] = json.loads(out.getvalue())["items"]
            self.assertEqual((item["action"], item["notice"]), ("claim", "failed"))

    def test_cli_errors_do_not_look_like_completion_or_expose_diagnostics(self):
        out = StringIO()
        with patch.dict(os.environ, CODEX_THREAD_ID=self.root), redirect_stdout(out), \
                patch.object(inbox, "list_items", side_effect=RuntimeError("private")), \
                self.assertRaises(SystemExit) as error:
            patrol.main([])
        self.assertEqual(error.exception.code, 1)
        self.assertEqual(json.loads(out.getvalue()), {"complete": False, "items": [], "error": "RuntimeError"})


if __name__ == "__main__":
    unittest.main()
