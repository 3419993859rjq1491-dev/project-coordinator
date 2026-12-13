"""Exercise the team CLI and competing actors without touching real threads."""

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
import records
import team


class TeamTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name) / "测试 任务池"
        self.root, self.a, self.b, self.reviewer, self.outsider, self.other = (
            str(uuid4()) for _ in range(6))
        self.children = {self.root: [self.a, self.b, self.reviewer],
                         self.other: [self.outsider, str(uuid4())]}
        for mocked in (patch.object(records, "DIRECTORY", self.folder),
                       patch.object(team, "read_threads", side_effect=lambda root: [
                           {"id": i} for i in self.children[root]])):
            mocked.start()
            self.addCleanup(mocked.stop)

    def add(self, key="export", after=None):
        return team.add(self.root, self.root, key, " 导出 ", [self.a, self.b], self.reviewer, after)

    def cli(self, actor, *args):
        out = StringIO()
        with patch.dict(os.environ, CODEX_THREAD_ID=actor), redirect_stdout(out), redirect_stderr(StringIO()):
            team.main(args)
        return json.loads(out.getvalue())

    def test_lazy_read_and_panel_fallback(self):
        self.assertEqual(team.views(self.root), [])
        self.assertEqual(self.cli(self.root, "list"), [])
        self.assertFalse(self.folder.exists())
        self.folder.mkdir()
        (self.folder / "team.sqlite3").write_bytes(b"corrupt local metadata")
        self.assertEqual(team.views(self.root), [])

    def test_only_root_can_assign_distinct_native_children(self):
        args = ["--root", self.root, "add", "one", "--title", "任务",
                "--member", self.a, "--reviewer", self.reviewer]
        with self.assertRaises(SystemExit):
            self.cli(self.b, *args)
        for members, reviewer in [([], self.reviewer), ([self.a], self.a), ([self.root], self.b),
                                  ([self.a], self.outsider), ([self.outsider], self.b)]:
            with self.subTest(members=members, reviewer=reviewer), self.assertRaises(ValueError):
                team.add(self.root, self.root, "one", "任务", members, reviewer)
        self.assertFalse(self.folder.exists())
        added = self.cli(self.root, *args, "--member", self.b)
        self.assertEqual(added, dict(key="one", title="任务", state="queued", owner=None,
                                     members=[self.a, self.b], reviewer=self.reviewer, after=None,
                                     result="", feedback="", round=0))
        with self.assertRaises(team.Conflict):
            self.add("one")
        self.assertEqual(team.views(self.root), [added])

    def test_two_workers_race_and_only_winner_can_submit(self):
        self.add()
        start = Barrier(2)

        def attempt(actor):
            start.wait(timeout=5)
            try:
                return team.transition(self.root, actor, "export", "claim")["owner"]
            except team.Conflict:
                return None

        with ThreadPoolExecutor(2) as pool:
            attempts = list(pool.map(attempt, [self.a, self.b]))
        self.assertEqual(attempts.count(None), 1)
        owner = next(i for i in attempts if i)
        other = self.b if owner == self.a else self.a
        self.assertEqual(team.views(self.root)[0]["owner"], owner)
        for actor in (other, self.root, self.reviewer, self.outsider):
            with self.subTest(actor=actor), self.assertRaises(team.Conflict):
                team.transition(self.root, actor, "export", "submit", "抢交")
        submitted = team.transition(self.root, owner, "export", "submit", "完成")
        self.assertEqual(submitted["state"], "review")
        self.assertEqual(submitted["round"], 1)

    def test_cli_return_rework_accept_and_dependency(self):
        first = self.add("first")
        second = self.add("next", after="first")
        scope = ("--root", self.root)
        for actor in (self.a, self.b, self.reviewer):
            self.assertEqual(self.cli(actor, *scope, "list"), [first, second])
        self.assertEqual(self.cli(self.a, *scope, "claim", "first")["state"], "working")
        self.cli(self.a, *scope, "submit", "first", "--note", "初版")
        for actor in (self.root, self.a, self.b):
            with self.subTest(actor=actor), self.assertRaises(SystemExit):
                self.cli(actor, *scope, "review", "first", "--accept", "--note", "越权验收")
        rejected = self.cli(self.reviewer, *scope, "review", "first", "--changes", "--note", "补空集")
        self.assertEqual((rejected["state"], rejected["owner"]), ("changes", self.a))
        for args in (("submit", "first", "--note", "代交"), ("claim", "first"), ("claim", "next")):
            with self.subTest(args=args), self.assertRaises(SystemExit):
                self.cli(self.b, *scope, *args)
        revision = self.cli(self.a, *scope, "submit", "first", "--note", "补上测试")
        self.assertEqual((revision["round"], revision["feedback"]), (2, "补空集"))
        with self.assertRaises(SystemExit):
            self.cli(self.b, *scope, "claim", "next")
        accepted = self.cli(self.reviewer, *scope, "review", "first", "--accept", "--note", "复验通过")
        self.assertEqual((accepted["state"], accepted["result"], accepted["feedback"]),
                         ("accepted", "补上测试", "复验通过"))
        self.assertEqual(self.cli(self.b, *scope, "claim", "next")["owner"], self.b)
        with self.assertRaises(SystemExit):
            self.cli(self.a, *scope, "submit", "first", "--note", "改写已验收结果")

    def test_project_and_predecessor_isolation(self):
        local = self.add()
        with self.assertRaises(team.Conflict):
            team.list_items(self.root, self.outsider)
        with self.assertRaises(team.Conflict):
            team.transition(self.root, self.outsider, "export", "claim")
        other_args = (self.other, self.other, "export", "另一项目",
                      [self.outsider], self.children[self.other][1])
        with self.assertRaises(team.Conflict):
            team.add(*other_args, after="export")
        other = team.add(*other_args)
        self.assertEqual(team.views(self.root), [local])
        self.assertEqual(team.views(self.other), [other])
        with self.assertRaises(team.Conflict):
            team.list_items(self.other, self.a)

    def test_invalid_inputs_and_duplicate_transitions_do_not_change_state(self):
        for key in ("", "../a", "x" * 65):
            with self.assertRaises(ValueError):
                self.add(key)
        self.add()
        claimed = team.transition(self.root, self.a, "export", "claim")
        for note in (" ", "\0", "a" * 8001):
            with self.assertRaises(ValueError):
                team.transition(self.root, self.a, "export", "submit", note)
        with self.assertRaises(team.Conflict):
            team.transition(self.root, self.a, "export", "claim")
        self.assertEqual(team.views(self.root), [claimed])
        result = team.transition(self.root, self.a, "export", "submit", "初版")
        with self.assertRaises(team.Conflict):
            team.transition(self.root, self.a, "export", "submit", "重复")
        self.assertEqual(team.views(self.root), [result])


if __name__ == "__main__":
    unittest.main()
