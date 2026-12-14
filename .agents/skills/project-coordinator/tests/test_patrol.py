"""Single-pass checks use synthetic threads and private, disposable databases."""

from concurrent.futures import ThreadPoolExecutor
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
import team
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


class ReservationTests(unittest.TestCase):
    def setUp(self):
        self.root, self.a, self.b, self.judge, self.turn, self.req = (str(uuid4()) for _ in range(6))
        self.threads = [dict(id=tid, parent=self.root, status="done", lastTurnId=self.turn,
                             canReply=True, messages=["private"])
                        for tid in (self.a, self.b, self.judge)]
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        for mocked in (patch.object(records, "DIRECTORY", self.folder),
                       patch.dict(os.environ, CODEX_THREAD_ID=self.root),
                       patch.object(patrol, "read_threads", return_value=self.threads),
                       patch.object(team, "read_threads", return_value=self.threads),
                       patch("subprocess.Popen", side_effect=AssertionError("unexpected process"))):
            mocked.start()
            self.addCleanup(mocked.stop)

    def items(self, **kwargs):
        result = patrol.inspect(self.root, **kwargs)
        self.assertNotIn("private", str(result))
        return result["items"]

    def cli(self, *args, conflict=False):
        out = StringIO()
        with redirect_stdout(out):
            if conflict:
                with self.assertRaises(SystemExit) as e:
                    patrol.main(args)
                self.assertEqual(e.exception.code, 1)
            else:
                patrol.main(args)
        result = json.loads(out.getvalue())
        self.assertNotIn("private", str(result))
        if conflict:
            self.assertEqual(result, {"complete": False, "items": [], "error": "ReservationConflict"})
        return result

    def test_parallel_reserves_exclude_other_candidates_and_busy_recipient(self):
        team.add(self.root, self.root, "one", "private", [self.a, self.b], self.judge)
        [item] = self.items()

        def attempt(_):
            try:
                return patrol.inspect(self.root, reserve=item["token"])["reserved"]
            except patrol.ReservationConflict:
                return None

        with ThreadPoolExecutor(4) as pool:
            winners = [winner for winner in pool.map(attempt, range(8)) if winner]
        self.assertEqual(len(winners), 1)
        self.assertEqual(winners[0]["threadId"], self.a)
        self.assertEqual(team.list_items(self.root, self.root)[0]["state"], "queued")
        team.add(self.root, self.root, "two", "private", [self.a, self.b], self.judge)
        before = {p.name: p.read_bytes() for p in self.folder.iterdir()}
        first, second = self.items()
        self.assertEqual(before, {p.name: p.read_bytes() for p in self.folder.iterdir()})
        self.assertNotIn(b"private", before["patrol.sqlite3"])
        self.assertEqual((first["action"], first["threadId"]), ("review", self.a))
        self.assertEqual((second["action"], second["threadId"]), ("claim", self.b))
        self.threads[0].update(status="running", canReply=False)
        self.assertEqual(self.items()[0]["action"], "wait")
        self.threads[0].update(status="done", canReply=True, lastTurnId=str(uuid4()))
        stalled = self.items()[0]
        self.assertEqual(stalled["action"], "review")
        self.assertEqual(stalled["reservation"], winners[0]["reservation"])
        self.assertEqual(self.items(pause=[self.a])[0]["action"], "hold")

    def test_stale_turn_notification_pause_and_withdrawal_rechecked(self):
        inbox.submit(self.root, self.a, self.turn, "private", self.req)
        token = self.cli()["items"][0]["token"]
        self.cli("--reserve", token, "--paused", conflict=True)
        self.cli("--reserve", token, "--pause", self.b, conflict=True)
        self.threads[0]["lastTurnId"] = str(uuid4())
        self.cli("--reserve", token, conflict=True)
        self.threads[0]["lastTurnId"] = self.turn
        attempt = str(uuid4())
        wake.begin(self.root, self.a, self.req, attempt)
        self.cli("--reserve", token, conflict=True)
        wake.finish(self.root, self.a, self.req, attempt, "sent")
        self.assertEqual(self.items()[0]["action"], "wait")
        self.cli("--reserve", token, conflict=True)
        inbox.cancel(self.root, self.a, self.req)
        self.cli("--reserve", token, conflict=True)
        self.assertEqual(self.cli(), {"complete": True, "items": []})

    def test_cli_release_and_roots_do_not_replay_or_cross_child_boundaries(self):
        for child in (self.a, self.b):
            inbox.submit(self.root, child, self.turn, "private", self.req)
        one, two = self.items()
        old = one["token"]
        handle = self.cli("--reserve", old)["reserved"]["reservation"]
        self.cli("--reserve", old, conflict=True)
        self.assertEqual(self.items()[1]["token"], two["token"])
        other = str(uuid4())
        with patch.dict(os.environ, CODEX_THREAD_ID=other):
            self.cli("--release", handle, conflict=True)
            inbox.submit(other, self.a, self.turn, "private", self.req)
            with patch.object(patrol, "read_threads", return_value=[dict(self.threads[0], parent=other)]):
                self.assertEqual(self.cli()["items"][0]["action"], "claim")
                self.cli("--reserve", old, conflict=True)
        self.assertEqual(self.cli("--release", handle), {"released": handle})
        self.cli("--reserve", old, conflict=True)
        new = self.items()[0]["token"]
        self.assertNotEqual(new, old)
        self.cli("--reserve", new)
        self.cli("--release", handle, conflict=True)
        inbox.claim(self.root, self.a, self.req, actor=self.a)
        self.assertEqual(self.items()[0]["action"], "resume")

    def test_progress_unlocks_only_original_roles_and_respects_review_limit(self):
        team.add(self.root, self.root, "job", "private", [self.a], self.judge)
        team.transition(self.root, self.a, "job", "claim")
        [working] = self.items()
        self.cli("--reserve", working["token"])
        self.threads[0]["lastTurnId"] = str(uuid4())
        self.assertEqual(self.items()[0]["action"], "review")
        team.transition(self.root, self.a, "job", "submit", "private")
        [first] = self.items()
        self.assertEqual(first["threadId"], self.judge)
        self.cli("--reserve", first["token"], "--pause", self.a, conflict=True)
        self.cli("--reserve", first["token"])
        self.threads[2]["lastTurnId"] = str(uuid4())
        self.assertEqual(self.items()[0]["action"], "review")
        team.transition(self.root, self.judge, "job", "changes", "private")
        [rework] = self.items()
        self.assertEqual(rework["threadId"], self.a)
        self.cli("--reserve", rework["token"])
        team.transition(self.root, self.a, "job", "submit", "private")
        [second] = self.items()
        self.assertEqual((second["round"], second["threadId"]), (2, self.judge))
        self.cli("--reserve", first["token"], conflict=True)
        self.cli("--reserve", second["token"])
        team.transition(self.root, self.judge, "job", "changes", "private")
        [stopped] = self.items()
        self.assertEqual(stopped["action"], "review")
        self.assertNotIn("token", stopped)


if __name__ == "__main__":
    unittest.main()
